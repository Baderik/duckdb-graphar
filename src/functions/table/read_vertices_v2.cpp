#include "functions/table/read_vertices_v2.hpp"

#include "duckdb/common/exception.hpp"

#include "utils/func.hpp"

namespace duckdb {

using namespace graphar_yaml;

namespace {

const GraphArFunctionSpec VERTICES_SPEC {ReadVerticesV2::FUNCTION_NAME, {"type"}, ReadVerticesV2::Load};

} // namespace

shared_ptr<GraphArLayout> ReadVerticesV2::Load(GraphArScanState &state) {
    const auto &vertex_type = state.GetOption("type");
    auto &fs = FileSystem::GetFileSystem(*state.context);

    // ---- graph.yaml: find the vertex yaml for the requested type ----------
    const auto graph_lines = ParseLines(ReadTextFile(fs, state.gar_path, "graph info"));
    const auto graph_dir = DirName(state.gar_path);

    string vertex_yaml_path;
    vector<YLine> vlines;
    string probe_error;
    for (const auto &entry : TopLevelList(graph_lines, "vertices")) {
        const auto candidate = JoinPath(graph_dir, entry);
        // try-read, not FileExists: one request per candidate instead of a
        // HEAD + GET pair, and the failure text is kept for the final error
        string text;
        if (!TryReadTextFile(fs, candidate, text, &probe_error)) {
            continue;
        }
        auto lines = ParseLines(text);
        // type matching: `type` key if present, otherwise derived from the
        // filename ("Person.vertex.yaml" -> "Person"), like graphar does
        string yaml_type = TopLevelValue(lines, "type");
        if (yaml_type.empty()) {
            yaml_type = entry;
            const string suffix = ".vertex.yaml";
            if (StringUtil::EndsWith(yaml_type, suffix)) {
                yaml_type = yaml_type.substr(0, yaml_type.size() - suffix.size());
            }
        }
        if (yaml_type == vertex_type) {
            vertex_yaml_path = candidate;
            vlines = std::move(lines);
            break;
        }
    }
    if (vertex_yaml_path.empty()) {
        if (probe_error.empty()) {
            throw BinderException("No vertices of type '%s' in graph '%s'", vertex_type, state.gar_path);
        }
        throw IOException("Failed to read the vertex info files of graph '%s' (last probe: %s)", state.gar_path,
                          probe_error);
    }

    // ---- vertex.yaml: chunk_size, prefix, property groups -----------------
    const auto chunk_size_str = TopLevelValue(vlines, "chunk_size");
    const auto vertex_prefix = TopLevelValue(vlines, "prefix");
    if (chunk_size_str.empty() || vertex_prefix.empty()) {
        throw IOException("vertex info missing chunk_size/prefix: %s", vertex_yaml_path);
    }
    const idx_t chunk_size = std::stoull(chunk_size_str);
    if (chunk_size == 0) {
        throw IOException("vertex info has chunk_size 0: %s", vertex_yaml_path);
    }
    const auto pg_line = FindKey(vlines, "property_groups");
    if (!pg_line.IsValid()) {
        throw IOException("vertex info has no property_groups: %s", vertex_yaml_path);
    }
    const auto groups = ParsePropertyGroups(vlines, pg_line.GetIndex());
    if (groups.empty()) {
        throw BinderException("Vertex type '%s' has no property groups", vertex_type);
    }
    for (const auto &g : groups) {
        if (!g.file_type.empty() && g.file_type != "parquet") {
            throw NotImplementedException("%s supports parquet property groups only (group '%s' is %s)",
                                          FUNCTION_NAME, g.prefix, g.file_type);
        }
    }

    const auto vertex_dir = JoinPath(graph_dir, vertex_prefix);
    auto layout = make_shared_ptr<GraphArLayout>();
    layout->SetRowCount(ReadCountFile(fs, JoinPath(vertex_dir, "vertex_count"), "vertex count file"), true);
    layout->group_count = groups.size();
    layout->vertex_chunk_size = chunk_size;

    // flattened schema: computed index column first (same order as
    // read_vertices), then property groups in YAML order
    layout->columns.push_back({"_graphArVertexIndex", LogicalType::BIGINT, DConstants::INVALID_INDEX});
    for (idx_t g = 0; g < groups.size(); g++) {
        for (const auto &prop : groups[g].props) {
            layout->columns.push_back({prop.name, GraphArFunctions::graphArT2duckT(prop.type_name), g});
        }
    }

    const auto chunk_count = (layout->total_rows + chunk_size - 1) / chunk_size;
    for (idx_t i = 0; i < chunk_count; i++) {
        GraphArLayout::File file;
        file.group_paths.reserve(groups.size());
        for (const auto &g : groups) {
            file.group_paths.push_back(JoinPath(JoinPath(vertex_dir, g.prefix), "chunk" + std::to_string(i)));
        }
        file.rows = MinValue<idx_t>(chunk_size, layout->total_rows - i * chunk_size);
        file.index_base = i * chunk_size;
        layout->AddFile(std::move(file));
    }
    return layout;
}

unique_ptr<MultiFileReader> ReadVerticesV2::CreateReader(const BoundTableFunction &) {
    return make_uniq<GraphArMultiFileReader>(VERTICES_SPEC);
}

void ReadVerticesV2::Register(ExtensionLoader &loader) {
    RegisterGraphArScan(loader, VERTICES_SPEC, CreateReader);
}

} // namespace duckdb
