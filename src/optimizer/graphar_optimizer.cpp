#include "optimizer/graphar_optimizer.hpp"

#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/execution/column_binding_resolver.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/joinside.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "optimizer/node2string.hpp"
#include "utils/benchmark.hpp"
#include "utils/global_log_manager.hpp"
#include "functions/table/read_base.hpp"
#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"

namespace duckdb {

void show_info_col(info_col_set& info) {
    std::string result = "info: size=" + std::to_string(info.size()) + " ";
    for (const auto& table : info) {
        result += to_string(table.first) + "=[";
        for (const auto& col : table.second) {
             result += to_string(col.first) + "=" + col.second + ",";
        }
        result += ']\n';
    }
    DUCKDB_GRAPHAR_LOG_WARN(result);
}

struct OptimizeResult {
    bool optimized = false;
    vector<idx_t> new_indexes;
};

static std::string map2str(replace_col_map& col_map) {
    std::string ss;
    for (auto& [key, value] : col_map) {
        ss += key + ":" + value.ToString() + ",";
    }
    return ss;
}

static bool IsGraphArScan(const LogicalOperator& op) {
    if (op.type != LogicalOperatorType::LOGICAL_GET) {
        return false;
    }
    const auto& get = op.Cast<LogicalGet>();
    return get.function.GetName() == "read_edges" || get.function.GetName() == "read_vertices";
}

static pair<ColumnBinding, ColumnBinding> GetReplaceBinding(const JoinCondition& condition, const idx_t vertex_table) {
    if (condition.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
        condition.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
        throw InternalException("invalid join condition types");
    }
    auto& left = condition.GetLHS().Cast<BoundColumnRefExpression>();
    auto& right = condition.GetRHS().Cast<BoundColumnRefExpression>();
    if (left.Binding().table_index.index == vertex_table) {
        return {left.Binding(), right.Binding()};
    } else if (right.Binding().table_index.index == vertex_table) {
        return {right.Binding(), left.Binding()};
    } else {
        throw InternalException("invalid join condition table indexes");
    }
}

static void replaceColumnsInOperator(unique_ptr<LogicalOperator>& op, replace_col_map& replace_columns) {
    // DUCKDB_GRAPHAR_LOG_TRACE("replaceColumnsInOperator");
    switch (op->type) {
        case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
            auto& join = op->Cast<LogicalComparisonJoin>();
            for (auto& condition : join.conditions) {
                if (condition.GetLHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
                    auto& col = condition.GetLHS().Cast<BoundColumnRefExpression>();

                    auto it = replace_columns.find(col.Binding().ToString());
                    while (it != replace_columns.end()) {
                        col.BindingMutable() = it->second;
                        it = replace_columns.find(col.Binding().ToString());
                    }
                }
                if (condition.GetRHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
                    auto& col = condition.GetRHS().Cast<BoundColumnRefExpression>();
                    auto it = replace_columns.find(col.Binding().ToString());
                    while (it != replace_columns.end()) {
                        col.BindingMutable() = it->second;
                        it = replace_columns.find(col.Binding().ToString());
                    }
                }
            }
            break;
        }
        default: {
            const size_t exp_size = op->expressions.size();
            for (size_t i = 0; i < exp_size; ++i) {
                auto& exp = op->expressions[i];
                if (exp == nullptr) {
                    DUCKDB_GRAPHAR_LOG_WARN("replace exp = nullptr");
                    continue;
                }
                switch (exp->GetExpressionType()) {
                    case (ExpressionType::BOUND_COLUMN_REF):
                        auto& col = exp->Cast<BoundColumnRefExpression>();
                        auto it = replace_columns.find(col.Binding().ToString());
                        while (it != replace_columns.end()) {
                            col.BindingMutable() = it->second;
                            it = replace_columns.find(col.Binding().ToString());
                        }
                        break;
                }
            }
        }
    }
    // DUCKDB_GRAPHAR_LOG_TRACE("success replaceColumnsInOperator");
}

static void useColumnsInOperator(const LogicalOperator& op, using_col_set& used_columns) {
    // DUCKDB_GRAPHAR_LOG_TRACE("useColumnsInOperator");
    switch (op.type) {
        case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
            // DUCKDB_GRAPHAR_LOG_TRACE("LOGICAL_COMPARISON_JOIN");
            const auto& join = op.Cast<LogicalComparisonJoin>();
            // DUCKDB_GRAPHAR_LOG_TRACE("Cast");
            for (const auto& condition : join.conditions) {
                if (condition.GetLHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
                    const auto& col = condition.GetLHS().Cast<BoundColumnRefExpression>();

                    used_columns[col.Binding().table_index.index].emplace(col.Binding().column_index.GetIndex());
                }
                if (condition.GetRHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
                    const auto& col = condition.GetRHS().Cast<BoundColumnRefExpression>();

                    used_columns[col.Binding().table_index.index].emplace(col.Binding().column_index.GetIndex());
                }
            }
            break;
        }
        default: {
            // DUCKDB_GRAPHAR_LOG_TRACE("LO default");
            const size_t exp_size = op.expressions.size();
            // DUCKDB_GRAPHAR_LOG_TRACE("exp_size " + std::to_string(exp_size));
            for (size_t i = 0; i < exp_size; ++i) {
                // DUCKDB_GRAPHAR_LOG_TRACE("exp_i " + std::to_string(i) + " exp_size " +
                // std::to_string(op.expressions.size()));
                auto& exp = op.expressions[i];
                // DUCKDB_GRAPHAR_LOG_TRACE("use exp " + std::to_string(exp != nullptr) + " " +
                //  std::to_string(op.expressions.size()));
                if (exp == nullptr) {
                    DUCKDB_GRAPHAR_LOG_WARN("use exp = nullptr");
                    continue;
                }
                switch (exp->GetExpressionType()) {
                    case (ExpressionType::BOUND_COLUMN_REF):
                        // DUCKDB_GRAPHAR_LOG_TRACE("E BOUND_COLUMN_REF");
                        const auto& col = exp->Cast<BoundColumnRefExpression>();

                        used_columns[col.Binding().table_index.index].emplace(col.Binding().column_index.GetIndex());
                        break;
                }
            }
        }
    }
    // DUCKDB_GRAPHAR_LOG_TRACE("success useColumnsInOperator");
}

static bool checkVertexTable(const LogicalOperator& op, columns_info& _columns_info) {
    const auto& get = op.Cast<LogicalGet>();
    if (get.function.GetName() != "read_vertices") {
        return false;
    }
    const auto t_idx = get.table_index.index;

    auto it = _columns_info.using_col.find(t_idx);
    if (it == _columns_info.using_col.end()) {
        return false;  // impossible
    }
    if (it->second.size() > 1) {
        return false;
    }
    if (it->second.size() && get.names[*(it->second.begin())].GetIdentifierName() != "_graphArVertexIndex") {
        return false;
    }
    return true;
}

static void PreParseColumnInfo(LogicalOperator& op, columns_info& _columns_info) {
    if (op.type == LogicalOperatorType::LOGICAL_GET) {
        const auto& get = op.Cast<LogicalGet>();
        const auto t_idx = get.table_index.index;
        const auto& cid = get.GetColumnIds(); 
        if (get.function.GetName() == "read_vertices") {
            // DUCKDB_GRAPHAR_LOG_WARN(GetInfoLogical(op));
            auto vertex_info = *std::get_if<std::shared_ptr<graphar::VertexInfo>>(&get.bind_data->Cast<ReadBindData>().GetTypeInfo());

            for (size_t i = 0; i < cid.size(); ++i) {
                if (cid[i].HasPrimaryIndex() && get.names[cid[i].GetPrimaryIndex()].GetIdentifierName() == "_graphArVertexIndex") {
                    _columns_info.info_col[t_idx][i] = vertex_info->GetType();
                }
            }
        } else if (get.function.GetName() == "read_edges") {
            // DUCKDB_GRAPHAR_LOG_WARN(GetInfoLogical(op));
            auto edge_info = *std::get_if<std::shared_ptr<graphar::EdgeInfo>>(&get.bind_data->Cast<ReadBindData>().GetTypeInfo());
            for (size_t i = 0; i < cid.size(); ++i) {
                if (cid[i].HasPrimaryIndex() && get.names[cid[i].GetPrimaryIndex()].GetIdentifierName() == "_graphArSrcIndex") {
                    _columns_info.info_col[t_idx][i] = edge_info->GetSrcType();
                } else if (cid[i].HasPrimaryIndex() && get.names[cid[i].GetPrimaryIndex()].GetIdentifierName() == "_graphArDstIndex") {
                    _columns_info.info_col[t_idx][i] = edge_info->GetDstType();
                }
            }
        }
    }
}

static OptimizeResult TryOptimizeVertexEdgeJoin(unique_ptr<LogicalOperator>& op, columns_info& _columns_info) {
    OptimizeResult result;

    if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        return result;
    }

    // DUCKDB_GRAPHAR_LOG_DEBUG(GetInfoLogical(*op));

    auto& join = op->Cast<LogicalComparisonJoin>();
    if (join.children.size() != 2) {
        return result;
    }
    if (join.conditions.size() != 1) {
        return result;
    }

    if (join.conditions[0].GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
        return result;
    }

    auto& left = join.children[0];
    auto& right = join.children[1];

    const auto left_name = GetGraphArFunctionName(*left);
    const auto right_name = GetGraphArFunctionName(*right);

    if (left_name != "read_vertices" && right_name != "read_vertices") {
        DUCKDB_GRAPHAR_LOG_DEBUG("unchanged join\n" + join.ToString());
        return result;
    }

    if (left_name == right_name) {
        DUCKDB_GRAPHAR_LOG_DEBUG("Found Join with 2 GraphAr Scans with equal scans");
        return result;
    }

    bool left_vertex = (left_name == "read_vertices");

    if (left_vertex) {
        if (!checkVertexTable(*left, _columns_info)) {
            DUCKDB_GRAPHAR_LOG_DEBUG("left vertex table cannot be used");
            return result;
        }
    } else {
        if (!checkVertexTable(*right, _columns_info)) {
            DUCKDB_GRAPHAR_LOG_DEBUG("right vertex table cannot be used");
            return result;
        }
    }

    if (join.join_type != JoinType::INNER && !(left_vertex && join.join_type == JoinType::RIGHT) &&
        !(!left_vertex && join.join_type == JoinType::LEFT)) {
        return result;
    }

    DUCKDB_GRAPHAR_LOG_DEBUG("ln: " + left_name + " rn: " + right_name);
    idx_t vertex_table;
    // ?
    if (left_vertex) {
        auto vertex_binds = left->GetColumnBindings();
        if (vertex_binds.size() != 1) {
            return result;
        }
        vertex_table = vertex_binds[0].table_index.index;
    } else {
        auto vertex_binds = right->GetColumnBindings();
        if (vertex_binds.size() != 1) {
            return result;
        }
        vertex_table = vertex_binds[0].table_index.index;
    }

    auto replace = GetReplaceBinding(join.conditions[0], vertex_table);
    // show_info_col(_columns_info.info_col);
    if (left_vertex) {
        auto it_v = _columns_info.info_col[replace.second.table_index.index].find(replace.second.column_index.GetIndex());
        auto it_e = _columns_info.info_col[replace.first.table_index.index].find(replace.first.column_index.GetIndex()); 
        auto it_v_null = (it_v == _columns_info.info_col[replace.second.table_index.index].end());
        auto it_e_null = (it_e == _columns_info.info_col[replace.first.table_index.index].end());
        DUCKDB_GRAPHAR_LOG_DEBUG("RE is right: " + replace.first.ToString() + " it_v_null" + std::to_string(it_v_null) + " " + replace.second.ToString() + " it_e_null " + std::to_string(it_e_null)); 
        if (!it_v_null && !it_e_null) {
            DUCKDB_GRAPHAR_LOG_DEBUG("RE is right: left " + it_v->second + " right " + it_e->second);
        }
        if (it_v == _columns_info.info_col[replace.second.table_index.index].end() || it_e == _columns_info.info_col[replace.first.table_index.index].end() || it_v->second != it_e->second) {
            DUCKDB_GRAPHAR_LOG_DEBUG("RE is right: skipped");
            return result;
        }
    } else {
        auto it_v = _columns_info.info_col[replace.first.table_index.index].find(replace.first.column_index.GetIndex());
        auto it_e = _columns_info.info_col[replace.second.table_index.index].find(replace.second.column_index.GetIndex());
        auto it_v_null = (it_v == _columns_info.info_col[replace.first.table_index.index].end());
        auto it_e_null = (it_e == _columns_info.info_col[replace.second.table_index.index].end());
        DUCKDB_GRAPHAR_LOG_DEBUG("RE is left: " + replace.first.ToString() + " it_v_null" + std::to_string(it_v_null) + " " + replace.second.ToString() + " it_e_null " + std::to_string(it_e_null)); 
        if (!it_v_null && !it_e_null) {
            DUCKDB_GRAPHAR_LOG_DEBUG("RE is left: left " + it_v->second + " right " + it_e->second);
        }
        if (it_v == _columns_info.info_col[replace.first.table_index.index].end() || it_e == _columns_info.info_col[replace.second.table_index.index].end() || it_v->second != it_e->second) {
            DUCKDB_GRAPHAR_LOG_DEBUG("RE is left: skipped"); 
            return result;
        }
    }

    result.optimized = true;
    replace.first.column_index;
    _columns_info.replace_col[replace.first.ToString()] = replace.second;

    if (left_vertex) {
        const auto left_binding = left->GetColumnBindings()[0];
        result.new_indexes.push_back(_columns_info.replace_col[left_binding.ToString()].column_index);
        if (join.right_projection_map.empty()) {
            auto right_bindings_size = right->GetColumnBindings().size();
            for (idx_t i = 0; i < right_bindings_size; ++i) {
                result.new_indexes.push_back(i);
            }
        } else {
            for (const auto value : join.right_projection_map) {
                result.new_indexes.push_back(value);
            }
        }
        op = std::move(right);
    } else {
        if (join.left_projection_map.empty()) {
            auto left_bindings_size = left->GetColumnBindings().size();
            for (idx_t i = 0; i < left_bindings_size; ++i) {
                result.new_indexes.push_back(i);
            }
        } else {
            for (const auto value : join.left_projection_map) {
                result.new_indexes.push_back(value);
            }
        }
        const auto right_binding = right->GetColumnBindings()[0];
        result.new_indexes.push_back(_columns_info.replace_col[right_binding.ToString()].column_index);
        op = std::move(left);
    }
    op->ResolveOperatorTypes();

    return result;
}

static OptimizeResult OptimizeJoins(unique_ptr<LogicalOperator>& op, columns_info& _columns_info, int& i, int depth = 1) {
    OptimizeResult result;
    int cur_i = i;

    if (op == nullptr) {
        DUCKDB_GRAPHAR_LOG_WARN("op = nullptr: i=" + std::to_string(i) + " depth=" + std::to_string(depth));
        return result;
    }

    // DUCKDB_GRAPHAR_LOG_DEBUG("open: " + node_str(op, cur_i, depth) + "\n" + op->ToString());
    // DUCKDB_GRAPHAR_LOG_DEBUG(GetInfoLogical(*op));

    useColumnsInOperator(*op, _columns_info.using_col);
    // DUCKDB_GRAPHAR_LOG_DEBUG("After use columns in operator");

    bool is_join = op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN;

    for (int child_i = 0; child_i < op->children.size(); ++child_i) {
        ++i;
        if (op->children[child_i]) {
            // DUCKDB_GRAPHAR_LOG_DEBUG(node_str(op, cur_i, depth) + " go to child child_i=" + std::to_string(child_i) +
            //  " " + node_str(op->children[child_i], i, depth + 1));
            auto child_result = OptimizeJoins(op->children[child_i], _columns_info, i, depth + 1);
            result.optimized = result.optimized || child_result.optimized;

            if (is_join && !child_result.new_indexes.empty()) {
                auto& join = op->Cast<LogicalComparisonJoin>();
                if (child_i == 0) {
                    if (join.left_projection_map.empty()) {
                        for (auto& index : child_result.new_indexes) {
                            join.left_projection_map.push_back(ProjectionIndex(index));
                        }
                    } else {
                        for (auto& index : join.left_projection_map) {
                            index = ProjectionIndex(child_result.new_indexes[index]);
                        }
                    }
                } else {
                    if (join.right_projection_map.empty()) {
                        for (auto& index : child_result.new_indexes) {
                            join.right_projection_map.push_back(ProjectionIndex(index));
                        }
                    } else {
                        for (auto& index : join.right_projection_map) {
                            index = ProjectionIndex(child_result.new_indexes[index]);
                        }
                    }
                }
            }
            // } else {
            //     DUCKDB_GRAPHAR_LOG_DEBUG("child is nullptr " + node_str(op, cur_i, depth));
        }
    }
    if (result.optimized) {
        DUCKDB_GRAPHAR_LOG_DEBUG("child was optimized " + node_str(op, cur_i, depth) + ";\n" + op->ToString());
        DUCKDB_GRAPHAR_LOG_DEBUG("LO:\n" + GetInfoLogicalOperator(*op) + '\n');
        if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            auto& join = op->Cast<LogicalComparisonJoin>();
            DUCKDB_GRAPHAR_LOG_DEBUG("LJ:\n" + GetInfoLogicalJoin(join));
            DUCKDB_GRAPHAR_LOG_DEBUG("CJ:\n" + GetInfoComparisonJoin(join));
        }
        if (op->type == LogicalOperatorType::LOGICAL_GET) {
            auto& get = op->Cast<LogicalGet>();
            DUCKDB_GRAPHAR_LOG_DEBUG("LG:\n" + GetInfoLogicalGet(get));
        }
    }
    PreParseColumnInfo(*op, _columns_info);
    auto cur_result = TryOptimizeVertexEdgeJoin(op, _columns_info);
    DUCKDB_GRAPHAR_LOG_DEBUG("child was optimized: " + std::to_string(result.optimized) +
                             " cur optimized: " + std::to_string(cur_result.optimized));
    
    if (cur_result.optimized || result.optimized) {
        result.optimized = true;
        result.new_indexes = cur_result.new_indexes;
        DUCKDB_GRAPHAR_LOG_DEBUG("resolve " + node_str(op, cur_i, depth));
        DUCKDB_GRAPHAR_LOG_DEBUG(GetInfoLogical(*op));

        replaceColumnsInOperator(op, _columns_info.replace_col);
    }
    // if (cur_result.optimized) {
    //     DUCKDB_GRAPHAR_LOG_DEBUG("optimized " + node_str(op, cur_i, depth) + "curr;\n" + op->ToString());
    // }
    return result;
}

static void GetOperatorTree(LogicalOperator& op, std::string& result) {
    if (!op.GetName().empty()) {
        result += op.GetName();
    }
    result += "{children:";
    result += std::to_string(op.children.size());
    result += ",expressions:";
    result += std::to_string(op.expressions.size());
    result += ",types:";
    result += std::to_string(op.types.size());
    result += "}(";
    bool first = true;
    for (auto& child : op.children) {
        if (!first) {
            result += ", ";
        }
        first = false;
        if (child) {
            GetOperatorTree(*child, result);
        } else {
            result += "NULL_CHILD";
        }
    }
    result += ")";
}

static bool HasGraphArScan(LogicalOperator& op) {
    // DUCKDB_GRAPHAR_LOG_TRACE("HasGraphArScan " + op.GetName());
    if (op.type == LogicalOperatorType::LOGICAL_GET) {
        auto& get = op.Cast<LogicalGet>();
        return get.function.GetName() == "read_edges" || get.function.GetName() == "read_vertices";
    }
    for (auto& child : op.children) {
        if (HasGraphArScan(*child)) {
            return true;
        }
    }
    return false;
}

static void LoggingWalk(LogicalOperator& op, size_t& lo_i) {
    DUCKDB_GRAPHAR_LOG_WARN("LO #" + std::to_string(lo_i) + ":\n" + GetInfoLogical(op) + '\n');
    // if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    //     auto& join = op.Cast<LogicalComparisonJoin>();
    //     DUCKDB_GRAPHAR_LOG_DEBUG("LJ:\n" + GetInfoLogicalJoin(join));
    //     DUCKDB_GRAPHAR_LOG_DEBUG("CJ:\n" + GetInfoComparisonJoin(join));
    // }
    // if (op.type == LogicalOperatorType::LOGICAL_GET) {
    //     auto& get = op.Cast<LogicalGet>();
    //     DUCKDB_GRAPHAR_LOG_DEBUG("LG:\n" + GetInfoLogicalGet(get));
    // }
    for (auto& child : op.children) {
        if (child) {
            LoggingWalk(*child, ++lo_i);
        }
    }
}

static void LoggingWalk(LogicalOperator& op) {
    size_t lo_i = 0;
    LoggingWalk(op, lo_i);
}

static void GraphArPreOptimize(OptimizerExtensionInput& input, unique_ptr<LogicalOperator>& plan) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArPreOptimize");
}

static void GraphArOptimize(OptimizerExtensionInput& input, unique_ptr<LogicalOperator>& plan) {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArOptimize");

    // После оптимизации ужеA

    if (plan == nullptr) {
        DUCKDB_GRAPHAR_LOG_WARN("plan = nullptr");
        return;
    }

    const bool hasGraphArScan = HasGraphArScan(*plan);

    // DUCKDB_GRAPHAR_LOG_DEBUG("after depth: " + std::to_string(GetOperatorTree(*plan)))
    // std::string tree;
    // GetOperatorTree(*plan, tree);
    // DUCKDB_GRAPHAR_LOG_WARN("after operators: " + tree);
    // DUCKDB_GRAPHAR_LOG_WARN(plan->ToString());

    // LoggingWalk(*plan);

    bool use_optimize = GraphArSettings::use_optimize(input.context);

    if (hasGraphArScan && use_optimize) {
        plan->ResolveOperatorTypes();
        int i = 0;
        columns_info _columns_info;

        if (OptimizeJoins(plan, _columns_info, i).optimized) {
            // DUCKDB_GRAPHAR_LOG_DEBUG("GraphAr Join optimization applied");
            plan->ResolveOperatorTypes();
            // DUCKDB_GRAPHAR_LOG_DEBUG("Final plan:\n" + plan->ToString());
            // LoggingWalk(*plan);
            // DUCKDB_GRAPHAR_LOG_DEBUG("ReplacedMap:\n" + map2str(replace_columns));
        }
        // DUCKDB_GRAPHAR_LOG_WARN("OPTIMIZED");
        // std::string tree;
        // GetOperatorTree(*plan, tree);
        // DUCKDB_GRAPHAR_LOG_WARN("FINAL PLAN\n" + tree);
        // DUCKDB_GRAPHAR_LOG_WARN(plan->ToString());
        // LoggingWalk(*plan);
    }
}

GraphArOptimizerExtension::GraphArOptimizerExtension() {
    DUCKDB_GRAPHAR_LOG_TRACE("GraphArOptimizerExtension");

    optimize_function = GraphArOptimize;
    pre_optimize_function = GraphArPreOptimize;
}

}  // namespace duckdb
