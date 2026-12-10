#include "functions/table/read_edges_v2.hpp"

#include "duckdb/common/exception.hpp"

#include "utils/func.hpp"


namespace duckdb {

using namespace graphar_yaml;

namespace {

const GraphArFunctionSpec EDGES_SPEC {ReadEdgesV2::FUNCTION_NAME, {"src", "type", "dst"}, ReadEdgesV2::Load};

struct AdjListEntry {
    bool ordered = false;
    string aligned_by; // "src" | "dst"
    string prefix;
    string file_type;

    //! GraphAr's AdjListType name, also its default prefix
    string TypeName() const {
        return string(ordered ? "ordered" : "unordered") + "_by_" + (aligned_by == "src" ? "source" : "dest");
    }
};

//! items of the top-level "adj_lists:" block. Item openers ("- aligned_by: ..")
//! sit at item indent; their remaining keys one level deeper
vector<AdjListEntry> ParseAdjLists(const vector<YLine> &lines) {
    vector<AdjListEntry> result;
    const auto block = FindKey(lines, "adj_lists");
    if (!block.IsValid() || lines[block.GetIndex()].indent != 0) {
        return result;
    }
    int item_indent = -1;
    for (idx_t i = block.GetIndex() + 1; i < lines.size() && lines[i].indent > 0; i++) {
        const auto &l = lines[i];
        if (item_indent < 0) {
            item_indent = l.indent;
        }
        if (l.indent == item_indent) {
            result.emplace_back();
        }
        if (result.empty()) {
            continue;
        }
        auto &cur = result.back();
        if (l.key == "ordered") {
            cur.ordered = StringUtil::CIEquals(l.val, "true");
        } else if (l.key == "aligned_by") {
            cur.aligned_by = l.val;
        } else if (l.key == "prefix") {
            cur.prefix = l.val;
        } else if (l.key == "file_type") {
            cur.file_type = l.val;
        }
    }
    return result;
}

idx_t ParseSize(const vector<YLine> &lines, const char *key, const string &path) {
    const auto val = TopLevelValue(lines, key);
    if (val.empty()) {
        throw IOException("edge info missing %s: %s", key, path);
    }
    const auto size = std::stoull(val);
    if (size == 0) {
        throw IOException("edge info has %s 0: %s", key, path);
    }
    return size;
}

} // namespace

shared_ptr<GraphArLayout> ReadEdgesV2::Load(GraphArScanState &state) {
    const auto &src_type = state.GetOption("src");
    const auto &edge_type = state.GetOption("type");
    const auto &dst_type = state.GetOption("dst");
    auto &fs = FileSystem::GetFileSystem(*state.context);

    // ---- graph.yaml: find the edge yaml for the requested triple ----------
    const auto graph_lines = ParseLines(ReadTextFile(fs, state.gar_path, "graph info"));
    const auto graph_dir = DirName(state.gar_path);

    string edge_yaml_path;
    vector<YLine> elines;
    string probe_error;
    for (const auto &entry : TopLevelList(graph_lines, "edges")) {
        const auto candidate = JoinPath(graph_dir, entry);
        // try-read, not FileExists: one request per candidate instead of a
        // HEAD + GET pair, and the failure text is kept for the final error
        string text;
        if (!TryReadTextFile(fs, candidate, text, &probe_error)) {
            continue;
        }
        auto lines = ParseLines(text);
        bool match;
        const auto yaml_src = TopLevelValue(lines, "src_type");
        if (!yaml_src.empty()) {
            match = yaml_src == src_type && TopLevelValue(lines, "edge_type") == edge_type &&
                    TopLevelValue(lines, "dst_type") == dst_type;
        } else {
            // GraphAr's file naming convention: src_edge_dst.edge.yaml
            match = entry == src_type + "_" + edge_type + "_" + dst_type + ".edge.yaml";
        }
        if (match) {
            edge_yaml_path = candidate;
            elines = std::move(lines);
            break;
        }
    }
    if (edge_yaml_path.empty()) {
        if (probe_error.empty()) {
            throw BinderException("No edges %s-[%s]->%s in graph '%s'", src_type, edge_type, dst_type,
                                  state.gar_path);
        }
        throw IOException("Failed to read the edge info files of graph '%s' (last probe: %s)", state.gar_path,
                          probe_error);
    }

    // ---- edge.yaml ----------------------------------------------------------
    const auto edge_prefix = TopLevelValue(elines, "prefix");
    if (edge_prefix.empty()) {
        throw IOException("edge info missing prefix: %s", edge_yaml_path);
    }
    const auto chunk_size = ParseSize(elines, "chunk_size", edge_yaml_path);

    // ---- property groups ------------------------------------------------------
    vector<GarPropertyGroup> groups;
    const auto pg_line = FindKey(elines, "property_groups");
    if (pg_line.IsValid() && elines[pg_line.GetIndex()].indent == 0) {
        groups = ParsePropertyGroups(elines, pg_line.GetIndex());
    }
    for (const auto &g : groups) {
        if (g.file_type != "parquet") {
            throw NotImplementedException("%s supports parquet property groups only (group '%s' is %s)",
                                          FUNCTION_NAME, g.prefix, g.file_type);
        }
        if (g.prefix.empty()) {
            throw IOException("edge property group without prefix: %s", edge_yaml_path);
        }
    }

    // ---- adjacency lists: same preference as read_edges (source-aligned first).
    // Every parquet list is kept: a filter on the destination side is served
    // from the list aligned by it
    // ------------------------------------------------------------------------
    const auto adj_lists = ParseAdjLists(elines);
    if (adj_lists.empty()) {
        throw IOException("edge info has no adjacency list: %s", edge_yaml_path);
    }
    vector<GraphArEdgeLocation> locations;
    for (const auto *preferred : {"ordered_by_source", "unordered_by_source", "ordered_by_dest", "unordered_by_dest"}) {
        for (const auto &a : adj_lists) {
            if (a.TypeName() != preferred) {
                continue;
            }
            if (a.file_type != "parquet") {
                if (locations.empty()) {
                    throw NotImplementedException("%s supports parquet adjacency lists only (%s is %s)", FUNCTION_NAME,
                                                  a.TypeName(), a.file_type);
                }
                continue;
            }
            GraphArEdgeLocation location;
            location.adj_dir =
                JoinPath(JoinPath(graph_dir, edge_prefix), a.prefix.empty() ? a.TypeName() + "/" : a.prefix);
            location.group_dirs.push_back(JoinPath(location.adj_dir, "adj_list"));
            for (const auto &g : groups) {
                location.group_dirs.push_back(JoinPath(location.adj_dir, g.prefix));
            }
            location.chunk_size = chunk_size;
            location.vertex_chunk_size =
                ParseSize(elines, a.aligned_by == "src" ? "src_chunk_size" : "dst_chunk_size", edge_yaml_path);
            location.aligned_by_dst = a.aligned_by != "src";
            location.ordered = a.ordered;
            locations.push_back(std::move(location));
        }
    }

    // ---- layout ---------------------------------------------------------------
    auto layout = make_shared_ptr<GraphArLayout>();
    layout->group_count = 1 + groups.size();
    layout->columns.push_back({"_graphArSrcIndex", LogicalType::BIGINT, 0});
    layout->columns.push_back({"_graphArDstIndex", LogicalType::BIGINT, 0});
    for (idx_t g = 0; g < groups.size(); g++) {
        for (const auto &prop : groups[g].props) {
            layout->columns.push_back({prop.name, GraphArFunctions::graphArT2duckT(prop.type_name), g + 1});
        }
    }

    // the chunk files of a vertex part are listed from its edge_count counter
    // when a scan gets there, not all of them up front
    layout->edge_lists = std::move(locations);
    layout->parts = make_uniq<GraphArEdgeParts>(*state.context, *layout, layout->edge_lists.front(),
                                                GraphArEdgeParts::ConfiguredWindow(*state.context));
    // no part is listed here: the optimizer's request for the row count and the
    // scan's first window both list what they need (GraphArFileList::GetCardinality)
    return layout;
}

unique_ptr<MultiFileReader> ReadEdgesV2::CreateReader(const BoundTableFunction &) {
    return make_uniq<GraphArMultiFileReader>(EDGES_SPEC);
}

void ReadEdgesV2::Register(ExtensionLoader &loader) {
    RegisterGraphArScan(loader, EDGES_SPEC, CreateReader);
}

} // namespace duckdb
