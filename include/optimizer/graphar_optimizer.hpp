#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

namespace duckdb {

using replace_col_map = unordered_map<string, ColumnBinding>;
using using_col_set = unordered_map<idx_t, unordered_set<idx_t>>;
using info_col_set = unordered_map<idx_t, unordered_map<idx_t, string>>;

struct columns_info {
    replace_col_map replace_col;
    using_col_set using_col;
    info_col_set info_col;
};

class GraphArOptimizerExtension : public OptimizerExtension {
public:
    GraphArOptimizerExtension();
};

}  // namespace duckdb