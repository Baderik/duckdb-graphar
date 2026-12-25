#include "optimizer/graphar_optimizer.hpp"

#include "functions/table/read_edges.hpp"
#include "functions/table/read_vertices.hpp"
#include "utils/benchmark.hpp"

#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>

namespace duckdb {

// Removes joins between a vertex scan and the edge endpoint that references it:
//
//     edges JOIN vertices ON edges._graphArSrcIndex = vertices._graphArVertexIndex
//
// Every endpoint of a GraphAr edge exists in the vertex table of its type and vertex indices are unique, so such a
// join keeps every row of the edge side exactly once. It can be dropped when nothing but the index is read from the
// vertex table: the endpoint column stands in for the index in the operators above.

namespace {

struct RedundantJoin {
    idx_t vertex_child;
    ColumnBinding vertex_binding;
};

optional_ptr<const ReadBindData> GetScanBindData(const LogicalGet& get, table_function_t scan) {
    if (get.function.function != scan || !get.bind_data) {
        return nullptr;
    }
    return &get.bind_data->Cast<ReadBindData>();
}

string GetColumnName(const LogicalGet& get, const ColumnBinding& binding) {
    return get.GetColumnName(get.GetColumnIndex(binding)).GetIdentifierName();
}

// A vertex scan that returns every vertex of its type and nothing but its index
optional_ptr<const ReadBindData> AsWholeVertexIndexScan(LogicalOperator& op) {
    if (op.type != LogicalOperatorType::LOGICAL_GET) {
        return nullptr;
    }
    auto& get = op.Cast<LogicalGet>();
    auto bind_data = GetScanBindData(get, ReadVertices::ExecuteScan);
    if (!bind_data || get.table_filters.HasFilters() || get.extra_info.sample_options) {
        return nullptr;
    }
    const auto bindings = get.GetColumnBindings();
    if (bindings.size() != 1 || GetColumnName(get, bindings[0]) != "_graphArVertexIndex") {
        return nullptr;
    }
    return bind_data;
}

// Finds the scan that produces `binding`. Only operators that neither add rows with NULLs nor create new values may
// lie between the join and that scan.
optional_ptr<const LogicalGet> FindSourceScan(const LogicalOperator& op, const ColumnBinding& binding) {
    if (op.type == LogicalOperatorType::LOGICAL_GET) {
        const auto& get = op.Cast<LogicalGet>();
        return get.table_index == binding.table_index ? &get : nullptr;
    }
    const bool is_inner_join = op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
                               op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER;
    if (!is_inner_join && op.type != LogicalOperatorType::LOGICAL_FILTER) {
        return nullptr;
    }
    for (const auto& child : op.children) {
        if (auto get = FindSourceScan(*child, binding)) {
            return get;
        }
    }
    return nullptr;
}

// Whether `binding` is an edge endpoint that references the vertex table of `vertex`
bool IsEndpointOf(const LogicalOperator& op, const ColumnBinding& binding, const ReadBindData& vertex) {
    const auto get = FindSourceScan(op, binding);
    if (!get) {
        return false;
    }
    const auto edge = GetScanBindData(*get, ReadEdges::ExecuteScan);
    if (!edge || edge->GetGraphInfo()->GetPrefix() != vertex.GetGraphInfo()->GetPrefix()) {
        return false;
    }
    const auto& edge_info = *std::get<std::shared_ptr<graphar::EdgeInfo>>(edge->GetTypeInfo());
    const auto& vertex_type = std::get<std::shared_ptr<graphar::VertexInfo>>(vertex.GetTypeInfo())->GetType();
    const auto name = GetColumnName(*get, binding);
    return (name == "_graphArSrcIndex" && edge_info.GetSrcType() == vertex_type) ||
           (name == "_graphArDstIndex" && edge_info.GetDstType() == vertex_type);
}

optional<RedundantJoin> FindRedundantJoin(LogicalOperator& op) {
    if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        return {};
    }
    auto& join = op.Cast<LogicalComparisonJoin>();
    if (join.join_type != JoinType::INNER || join.conditions.size() != 1) {
        return {};
    }
    auto& condition = join.conditions[0];
    if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
        condition.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
        condition.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
        return {};
    }
    const ColumnBinding sides[] = {condition.GetLHS().Cast<BoundColumnRefExpression>().Binding(),
                                   condition.GetRHS().Cast<BoundColumnRefExpression>().Binding()};
    for (idx_t vertex_child = 0; vertex_child < 2; vertex_child++) {
        const auto vertex = AsWholeVertexIndexScan(*op.children[vertex_child]);
        if (vertex && IsEndpointOf(*op.children[1 - vertex_child], sides[1 - vertex_child], *vertex)) {
            return RedundantJoin{vertex_child, sides[vertex_child]};
        }
    }
    return {};
}

// Replaces the join with a projection that has the same output layout, so that projection maps and positional
// references above stay valid.
void RemoveJoin(Binder& binder, unique_ptr<LogicalOperator>& root, unique_ptr<LogicalOperator>& op,
                const RedundantJoin& redundant) {
    op->ResolveOperatorTypes();
    auto& join = op->Cast<LogicalComparisonJoin>();
    // Read the endpoint binding only now: removing a join below may have replaced it
    auto& condition = join.conditions[0];
    ColumnBinding endpoint = condition.GetLHS().Cast<BoundColumnRefExpression>().Binding();
    if (endpoint == redundant.vertex_binding) {
        endpoint = condition.GetRHS().Cast<BoundColumnRefExpression>().Binding();
    }

    const auto old_bindings = op->GetColumnBindings();
    const auto table_index = binder.GenerateTableIndex();
    vector<unique_ptr<Expression>> expressions;
    vector<ColumnBinding> new_bindings;
    for (idx_t i = 0; i < old_bindings.size(); i++) {
        const auto source = old_bindings[i] == redundant.vertex_binding ? endpoint : old_bindings[i];
        expressions.push_back(make_uniq<BoundColumnRefExpression>(op->types[i], source));
        new_bindings.emplace_back(table_index, ProjectionIndex(i));
    }

    auto projection = make_uniq<LogicalProjection>(table_index, std::move(expressions));
    if (op->has_estimated_cardinality) {
        projection->SetEstimatedCardinality(op->estimated_cardinality);
    }
    projection->children.push_back(std::move(op->children[1 - redundant.vertex_child]));
    op = std::move(projection);

    ColumnBindingReplacer replacer;
    replacer.AddReplacements(old_bindings, new_bindings);
    replacer.stop_operator = op.get();
    replacer.VisitOperator(*root);
}

bool RemoveRedundantJoins(Binder& binder, unique_ptr<LogicalOperator>& root, unique_ptr<LogicalOperator>& op) {
    // Decide before descending: the removals below put projections between this join and the edge scan
    const auto redundant = FindRedundantJoin(*op);
    bool changed = false;
    for (auto& child : op->children) {
        changed = RemoveRedundantJoins(binder, root, child) || changed;
    }
    if (redundant) {
        RemoveJoin(binder, root, op, *redundant);
        changed = true;
    }
    return changed;
}

void GraphArOptimize(OptimizerExtensionInput& input, unique_ptr<LogicalOperator>& plan) {
    if (!GraphArSettings::use_optimize(input.context)) {
        return;
    }
    if (RemoveRedundantJoins(input.optimizer.binder, plan, plan)) {
        plan->ResolveOperatorTypes();
    }
}

}  // namespace

GraphArOptimizerExtension::GraphArOptimizerExtension() { optimize_function = GraphArOptimize; }

}  // namespace duckdb
