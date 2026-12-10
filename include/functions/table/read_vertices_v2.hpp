//===----------------------------------------------------------------------===//
// read_vertices_v2 — GraphAr vertex scan on DuckDB's multi-file machinery.
//
// Layout: one composite file per vertex chunk; its groups are the vertex
// property groups ({vertex_prefix}{pg_prefix}chunk{i}). _graphArVertexIndex
// is computed (chunk_idx * chunk_size + row), not read.
// The scan itself lives in graphar_multi_file.hpp.
//===----------------------------------------------------------------------===//

#pragma once

#include "functions/table/graphar_multi_file.hpp"

namespace duckdb {

class ReadVerticesV2 {
public:
    static constexpr const char* FUNCTION_NAME = "read_vertices_v2";

    //! graph yaml + `type` -> composite-file layout
    static shared_ptr<GraphArLayout> Load(GraphArScanState& state);
    static unique_ptr<MultiFileReader> CreateReader(const BoundTableFunction& table);
    static void Register(ExtensionLoader& loader);
};

}  // namespace duckdb
