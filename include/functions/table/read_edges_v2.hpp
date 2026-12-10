//===----------------------------------------------------------------------===//
// read_edges_v2 — GraphAr edge scan on DuckDB's multi-file machinery.
//
// Layout: one composite file per (vertex chunk i, edge chunk j) of an
// adjacency list. Group 0 is the adj list itself
//   {edge_prefix}{adj_prefix}adj_list/part{i}/chunk{j}
// (_graphArSrcIndex, _graphArDstIndex); groups 1.. are the edge property
// groups {edge_prefix}{adj_prefix}{pg_prefix}part{i}/chunk{j}. Rows per file
// come from the edge_count{i} counters - which is also why the files are not
// all listed up front: every counter is a request pair on object storage, so
// the vertex parts are listed as a scan reaches them, a window of
// graphar_edge_part_window parts at a time.
//
// The scan reads the first adjacency list the edge yaml has, source-aligned
// first (like read_edges). A filter on _graphArSrcIndex or _graphArDstIndex
// narrows the listing to the chunks holding the edges of those vertices,
// through the list aligned by that side; for an ordered list the offset file
// of the vertex part says which chunks those are.
// The scan itself lives in graphar_multi_file.hpp.
//===----------------------------------------------------------------------===//

#pragma once

#include "functions/table/graphar_multi_file.hpp"

namespace duckdb {

class ReadEdgesV2 {
public:
    static constexpr const char* FUNCTION_NAME = "read_edges_v2";

    //! graph yaml + src/type/dst -> composite-file layout
    static shared_ptr<GraphArLayout> Load(GraphArScanState& state);
    static unique_ptr<MultiFileReader> CreateReader(const BoundTableFunction& table);
    static void Register(ExtensionLoader& loader);
};

}  // namespace duckdb
