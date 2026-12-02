#include "functions/table/read_vertices_v2.hpp"

#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include "utils/func.hpp"

#include <algorithm>
#include <cstring>
#include <fstream>
#include <numeric>

namespace duckdb {

namespace {

//-------------------------------------------------------------------
// Minimal YAML parser for GraphAr info files (subset: nested maps,
// lists of scalars and maps; no anchors/multi-line strings).
//-------------------------------------------------------------------

struct YLine {
    int indent = 0;
    string key;
    string val; // empty when the line opens a nested block
};

vector<YLine> ParseYamlLines(const string &text) {
    vector<YLine> out;
    for (const auto &raw : StringUtil::Split(text, "\n")) {
        if (StringUtil::StartsWith(raw, "#")) {
            continue;
        }
        auto line = StringUtil::Replace(raw, "\r", "");
        idx_t indent = 0;
        while (indent < line.size() && line[indent] == ' ') {
            indent++;
        }
        auto content = line.substr(indent);
        if (content.empty()) {
            continue;
        }
        const auto eq = content.find(':');
        if (eq == string::npos) {
            // list scalar without a colon ("- Person.vertex.yaml")
            if (StringUtil::StartsWith(content, "- ")) {
                content = content.substr(2);
            }
            StringUtil::Trim(content);
            out.push_back({static_cast<int>(indent), string(), content});
            continue;
        }
        auto key = content.substr(0, eq);
        auto val_src = eq + 1 < content.size() ? content.substr(eq + 1) : string();
        StringUtil::Trim(val_src);
        auto val = val_src;
        if (StringUtil::StartsWith(key, "- ")) {
            // list item opener: the item's first key follows the dash
            key = key.substr(2);
        }
        StringUtil::Trim(key);
        out.push_back({static_cast<int>(indent), key, val});
    }
    return out;
}

optional_idx FindKey(const vector<YLine> &lines, const string &key, size_t from = 0) {
    for (size_t i = from; i < lines.size(); i++) {
        if (lines[i].key == key) {
            return static_cast<idx_t>(i);
        }
    }
    return optional_idx();
}

// All property groups of a vertex yaml: lines within "property_groups:" block
vector<ReadVerticesV2::GarPropertyGroup> ParsePropertyGroups(const vector<YLine> &lines, idx_t pg_line) {
    vector<ReadVerticesV2::GarPropertyGroup> result;
    const int pg_indent = lines[pg_line].indent;
    const int item_indent = pg_indent + 2; // "- file_type" items
    ReadVerticesV2::GarPropertyGroup current;
    bool have_group = false;
    bool in_props = false;
    int props_indent = 0;
    ReadVerticesV2::GarProperty cur_prop;
    bool have_prop = false;

    auto flush_prop = [&]() {
        if (have_prop && !cur_prop.name.empty()) {
            current.props.push_back(cur_prop);
        }
        cur_prop = ReadVerticesV2::GarProperty();
        have_prop = false;
    };
    auto flush_group = [&]() {
        flush_prop();
        if (have_group) {
            result.push_back(current);
        }
        current = ReadVerticesV2::GarPropertyGroup();
        have_group = false;
    };

    for (size_t i = pg_line + 1; i < lines.size(); i++) {
        const auto &l = lines[i];
        if (l.indent <= pg_indent) {
            break; // end of the property_groups block
        }
        if (l.indent == item_indent && l.key == "file_type") {
            // new group begins
            flush_group();
            in_props = false;
            have_group = true;
            continue;
        }
        if (l.indent == item_indent + 2 && l.key == "prefix") {
            current.prefix = l.val;
            continue;
        }
        if (l.indent == item_indent + 2 && l.key == "properties") {
            in_props = true;
            props_indent = l.indent;
            continue;
        }
        if (in_props && l.indent > props_indent) {
            if (l.key == "data_type") {
                flush_prop();
                cur_prop.type_name = l.val;
                have_prop = true;
            } else if (l.key == "name") {
                cur_prop.name = l.val;
                have_prop = true;
            }
        }
    }
    flush_group();
    return result;
}

string SqlQuoteIdentifier(const string &name) {
    string escaped = StringUtil::Replace(name, "\"", "\"\"");
    return "\"" + escaped + "\"";
}

} // namespace

//-------------------------------------------------------------------
// GraphArVertexScanInfo
//-------------------------------------------------------------------

shared_ptr<ReadVerticesV2::GraphArVertexScanInfo> ReadVerticesV2::GraphArVertexScanInfo::Load(
    const GraphArScanState &state) {
    // ---- graph.yaml: find the vertex yaml for the requested type ----------
    std::ifstream graph_in(state.gar_path);
    if (!graph_in) {
        throw IOException("Failed to open graph info: %s", state.gar_path);
    }
    const string graph_text((std::istreambuf_iterator<char>(graph_in)), std::istreambuf_iterator<char>());
    const auto graph_lines = ParseYamlLines(graph_text);

    // graph dir = directory of the graph.yaml
    string graph_dir = state.gar_path;
    const auto slash = graph_dir.find_last_of('/');
    graph_dir = slash == string::npos ? "" : graph_dir.substr(0, slash);

    const auto vertices_line = FindKey(graph_lines, "vertices");
    if (!vertices_line.IsValid()) {
        throw IOException("graph info has no vertices section: %s", state.gar_path);
    }
    string vertex_yaml_path;
    for (size_t i = vertices_line.GetIndex() + 1; i < graph_lines.size(); i++) {
        const auto &l = graph_lines[i];
        if (l.indent <= graph_lines[vertices_line.GetIndex()].indent) {
            break;
        }
        if (l.val.empty()) {
            continue;
        }
        // candidate vertex yaml filename (list scalar)
        const auto candidate = graph_dir.empty() ? l.val : graph_dir + "/" + l.val;
        std::ifstream vin(candidate);
        if (!vin) {
            continue;
        }
        const string vtext((std::istreambuf_iterator<char>(vin)), std::istreambuf_iterator<char>());
        const auto vlines = ParseYamlLines(vtext);
        // type matching: vertex_type key if present, otherwise derived from
        // the filename ("Person.vertex.yaml" -> "Person"), like graphar does
        string file_type = l.val;
        const auto suffix = string(".vertex.yaml");
        if (file_type.size() > suffix.size() &&
            file_type.substr(file_type.size() - suffix.size()) == suffix) {
            file_type = file_type.substr(0, file_type.size() - suffix.size());
        }
        string yaml_type = file_type;
        const auto vt = FindKey(vlines, "vertex_type");
        if (vt.IsValid() && !vlines[vt.GetIndex()].val.empty()) {
            yaml_type = vlines[vt.GetIndex()].val;
        }
        if (yaml_type == state.vertex_type) {
            vertex_yaml_path = candidate;
            break;
        }
    }
    if (vertex_yaml_path.empty()) {
        throw BinderException("No vertices of type '%s' in graph '%s'", state.vertex_type, state.gar_path);
    }

    // ---- vertex.yaml: chunk_size, prefix, property groups -----------------
    std::ifstream vin(vertex_yaml_path);
    const string vtext((std::istreambuf_iterator<char>(vin)), std::istreambuf_iterator<char>());
    const auto vlines = ParseYamlLines(vtext);

    auto result = make_shared_ptr<GraphArVertexScanInfo>();
    result->graph_dir = graph_dir;
    result->vertex_type = state.vertex_type;

    const auto cs = FindKey(vlines, "chunk_size");
    const auto pfx = FindKey(vlines, "prefix");
    if (!cs.IsValid() || !pfx.IsValid()) {
        throw IOException("vertex info missing chunk_size/prefix: %s", vertex_yaml_path);
    }
    result->chunk_size = std::stoull(vlines[cs.GetIndex()].val);
    result->vertex_prefix = vlines[pfx.GetIndex()].val;
    if (!result->vertex_prefix.empty() && result->vertex_prefix.back() != '/') {
        result->vertex_prefix += '/';
    }

    const auto pg_line = FindKey(vlines, "property_groups");
    if (!pg_line.IsValid()) {
        throw IOException("vertex info has no property_groups: %s", vertex_yaml_path);
    }
    result->groups = ParsePropertyGroups(vlines, pg_line.GetIndex());
    if (result->groups.empty()) {
        throw BinderException("Vertex type '%s' has no property groups", state.vertex_type);
    }

    // ---- vertex count from the GraphAr counter file ------------------------
    const auto count_path = graph_dir.empty() ? result->vertex_prefix + "vertex_count"
                                              : graph_dir + "/" + result->vertex_prefix + "vertex_count";
    std::ifstream count_in(count_path);
    if (!count_in) {
        throw IOException("Failed to open vertex count file: %s", count_path);
    }
    string count_text((std::istreambuf_iterator<char>(count_in)), std::istreambuf_iterator<char>());
    if (count_text.size() == sizeof(int64_t)) {
        // GraphAr writes the counter as a raw little-endian int64
        int64_t raw = 0;
        std::memcpy(&raw, count_text.data(), sizeof(int64_t));
        result->vertex_count = static_cast<idx_t>(raw);
    } else {
        StringUtil::Trim(count_text);
        result->vertex_count = std::stoull(count_text);
    }

    return result;
}

string ReadVerticesV2::GraphArVertexScanInfo::GetChunkPath(idx_t group_idx, idx_t chunk_idx) const {
    const auto &g = groups[group_idx];
    string rel = vertex_prefix + g.prefix;
    if (!rel.empty() && rel.back() != '/') {
        rel += '/';
    }
    rel += "chunk" + std::to_string(chunk_idx);
    return graph_dir.empty() ? rel : graph_dir + "/" + rel;
}

//-------------------------------------------------------------------
// GraphArScanState — lazy resolution
//-------------------------------------------------------------------

shared_ptr<ReadVerticesV2::GraphArVertexScanInfo> ReadVerticesV2::GraphArScanState::EnsureResolved() {
    if (!resolved) {
        if (vertex_type.empty()) {
            throw BinderException("%s requires the 'type' named parameter", FUNCTION_NAME);
        }
        resolved = GraphArVertexScanInfo::Load(*this);
    }
    return resolved;
}

//-------------------------------------------------------------------
// GraphArVerticesFileList
//-------------------------------------------------------------------

ReadVerticesV2::GraphArVerticesFileList::GraphArVerticesFileList(shared_ptr<GraphArScanState> state_p)
    : state(std::move(state_p)) {
}

vector<OpenFileInfo> ReadVerticesV2::GraphArVerticesFileList::GetAllFiles() const {
    auto &info = *state->EnsureResolved();
    const auto chunk_count = (info.vertex_count + info.chunk_size - 1) / info.chunk_size;
    vector<OpenFileInfo> files;
    files.reserve(chunk_count);
    for (idx_t i = 0; i < chunk_count; i++) {
        files.push_back(OpenFileInfo(info.GetChunkPath(0, i)));
    }
    return files;
}

FileExpandResult ReadVerticesV2::GraphArVerticesFileList::GetExpandResult() const {
    auto &info = *state->EnsureResolved();
    const auto chunk_count = (info.vertex_count + info.chunk_size - 1) / info.chunk_size;
    return chunk_count > 1 ? FileExpandResult::MULTIPLE_FILES : FileExpandResult::SINGLE_FILE;
}

idx_t ReadVerticesV2::GraphArVerticesFileList::GetTotalFileCount() const {
    auto &info = *state->EnsureResolved();
    return (info.vertex_count + info.chunk_size - 1) / info.chunk_size;
}

unique_ptr<NodeStatistics> ReadVerticesV2::GraphArVerticesFileList::GetCardinality(ClientContext &) const {
    auto &info = *state->EnsureResolved();
    return make_uniq<NodeStatistics>(info.vertex_count, info.vertex_count);
}

unique_ptr<MultiFileList> ReadVerticesV2::GraphArVerticesFileList::Copy() const {
    return make_uniq<GraphArVerticesFileList>(state);
}

bool ReadVerticesV2::GraphArVerticesFileList::FileIsAvailable(idx_t) const {
    return true; // everything resolved upfront
}

OpenFileInfo ReadVerticesV2::GraphArVerticesFileList::GetFile(idx_t i) const {
    auto &info = *state->EnsureResolved();
    const auto chunk_count = (info.vertex_count + info.chunk_size - 1) / info.chunk_size;
    return i < chunk_count ? OpenFileInfo(info.GetChunkPath(0, i)) : OpenFileInfo();
}

//-------------------------------------------------------------------
// GraphArVerticesMultiFileReader
//-------------------------------------------------------------------

shared_ptr<MultiFileList> ReadVerticesV2::GraphArVerticesMultiFileReader::CreateFileList(
    ClientContext &context, const vector<string> &paths, const FileGlobInput &) {
    if (paths.size() != 1) {
        throw BinderException("%s takes a single path to a .gar file", FUNCTION_NAME);
    }
    if (!state) {
        state = make_shared_ptr<GraphArScanState>();
        state->gar_path = paths[0];
    }
    return make_shared_ptr<GraphArVerticesFileList>(state);
}

bool ReadVerticesV2::GraphArVerticesMultiFileReader::ParseOption(const Identifier &key, const Value &val,
                                                                 MultiFileOptions &, ClientContext &) {
    if (key == "type") {
        state->vertex_type = StringValue::Get(val);
        return true;
    }
    return false; // fall through to parquet's own options
}

bool ReadVerticesV2::GraphArVerticesMultiFileReader::Bind(MultiFileOptions &, MultiFileList &files,
                                                          vector<LogicalType> &return_types, vector<Identifier> &names,
                                                          MultiFileReaderBindData &bind_data) {
    auto info = files.Cast<GraphArVerticesFileList>().state->EnsureResolved();

    // scenario B: union of ALL property groups; _graphArVertexIndex lives
    // physically in group 0's files but is not declared in the YAML — expose
    // it as the row id column. Column order here MUST match the composite
    // reader's flattened `columns` (groups in order, index column last).
    vector<string> prop_names;
    for (const auto &pg : info->groups) {
        for (const auto &prop : pg.props) {
            prop_names.push_back(prop.name);
            return_types.push_back(GraphArFunctions::graphArT2duckT(prop.type_name));
        }
    }
    prop_names.push_back("_graphArVertexIndex");
    return_types.push_back(LogicalType::BIGINT);
    names = StringsToIdentifiers(prop_names);
    bind_data.mapping = MultiFileColumnMappingMode::BY_NAME;
    return true;
}

void ReadVerticesV2::GraphArVerticesMultiFileReader::BindOptions(MultiFileOptions &options, MultiFileList &,
                                                                 vector<LogicalType> &, vector<Identifier> &,
                                                                 MultiFileReaderBindData &) {
    options.auto_detect_hive_partitioning = false;
    options.hive_partitioning = false;
    options.union_by_name = false;
}

ReaderInitializeType ReadVerticesV2::GraphArVerticesMultiFileReader::InitializeReader(
    MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
    const vector<MultiFileColumnDefinition> &global_columns, const vector<ColumnIndex> &global_column_ids,
    optional_ptr<TableFilterSet> table_filters, ClientContext &context, MultiFileGlobalState &gstate) {
    MultiFileReader::FinalizeBind(reader_data, bind_data.file_options, bind_data.reader_bind, global_columns,
                                  global_column_ids, context, gstate.multi_file_reader_state.get());
    return MultiFileReader::CreateMapping(context, reader_data, global_columns, global_column_ids, table_filters,
                                          gstate.file_list, bind_data.reader_bind, bind_data.virtual_columns);
}

shared_ptr<BaseFileReader> ReadVerticesV2::GraphArVerticesMultiFileReader::CreateReader(
    ClientContext &, GlobalTableFunctionState &, const OpenFileInfo &file, idx_t file_idx,
    const MultiFileBindData &) {
    return make_shared_ptr<GraphArVertexFileReader>(file, file_idx, state->EnsureResolved());
}

shared_ptr<BaseFileReader> ReadVerticesV2::GraphArVerticesMultiFileReader::CreateReader(
    ClientContext &, const OpenFileInfo &file, BaseFileReaderOptions &, const MultiFileOptions &,
    MultiFileReaderInterface &) {
    return make_shared_ptr<GraphArVertexFileReader>(file, DConstants::INVALID_INDEX, state->EnsureResolved());
}

unique_ptr<MultiFileReader> ReadVerticesV2::GraphArVerticesMultiFileReader::Copy() const {
    auto copy = make_uniq<GraphArVerticesMultiFileReader>();
    copy->state = state;
    return unique_ptr<MultiFileReader>(copy.release());
}

unique_ptr<MultiFileReader> ReadVerticesV2::GraphArVerticesMultiFileReader::CreateInstance(const BoundTableFunction &) {
    return make_uniq<GraphArVerticesMultiFileReader>();
}

//-------------------------------------------------------------------
// GraphArVertexFileReader — composite: one chunk = k property-group files,
// streamed through DuckDB's own read_parquet
//-------------------------------------------------------------------

ReadVerticesV2::GraphArVertexFileReader::GraphArVertexFileReader(const OpenFileInfo &file, idx_t file_list_idx_p,
                                                                 shared_ptr<GraphArVertexScanInfo> info_p)
    : BaseFileReader(file), info(std::move(info_p)) {
    // flattened schema: groups in order, then the physical index column.
    // MUST match the order Bind() uses for the global schema.
    for (idx_t g = 0; g < info->groups.size(); g++) {
        for (const auto &prop : info->groups[g].props) {
            columns.emplace_back(prop.name, GraphArFunctions::graphArT2duckT(prop.type_name));
            column_source.push_back(g);
        }
    }
    columns.emplace_back("_graphArVertexIndex", LogicalType::BIGINT);
    // sentinel: not a property-group column — Scan computes it as
    // chunk_idx * chunk_size + within-chunk row (matching GraphAr semantics)
    column_source.push_back(DConstants::INVALID_INDEX);
    file_list_idx = file_list_idx_p;
}

void ReadVerticesV2::GraphArVertexFileReader::OpenChunk(ClientContext &context) {
    // the bind-time initial reader may not have its file index assigned yet —
    // it always corresponds to the first chunk
    const auto chunk_idx = file_list_idx.IsValid() ? file_list_idx.GetIndex() : 0;

    // which flattened (base) columns are projected? Virtual columns appended by
    // the framework live at positions >= column_source.size()
    vector<bool> projected(columns.size(), false);
    for (const auto &ci : column_indexes) {
        const auto p = ci.GetPrimaryIndex();
        if (p < columns.size()) {
            projected[p] = true;
        }
    }

    auto next = make_shared_ptr<ScanSession>();
    next->con = make_uniq<Connection>(*context.db);
    next->streams.resize(info->groups.size());
    group_query_columns.assign(info->groups.size(), {});

    for (idx_t g = 0; g < info->groups.size(); g++) {
        string sql = "SELECT ";
        bool first = true;
        for (idx_t p = 0; p < column_source.size(); p++) {
            if (!projected[p] || column_source[p] != g) {
                continue;
            }
            if (!first) {
                sql += ", ";
            }
            first = false;
            sql += SqlQuoteIdentifier(columns[p].name.GetIdentifierName());
            group_query_columns[g].push_back(p);
        }
        if (first) {
            // nothing projected from this group — still read one tiny column
            // to keep row alignment cheap (parquet only reads that column);
            // the alignment column is never referenced in the output
            idx_t first_prop_pos = DConstants::INVALID_INDEX;
            for (idx_t p = 0; p < column_source.size() - 1; p++) {
                if (column_source[p] == g) {
                    first_prop_pos = p;
                    break;
                }
            }
            sql += SqlQuoteIdentifier(first_prop_pos != DConstants::INVALID_INDEX
                                          ? columns[first_prop_pos].name.GetIdentifierName()
                                          : "_graphArVertexIndex");
            group_query_columns[g].push_back(first_prop_pos != DConstants::INVALID_INDEX ? first_prop_pos
                                                                                        : column_source.size() - 1);
            first = false;
        }
        sql += " FROM read_parquet('" + StringUtil::Replace(info->GetChunkPath(g, chunk_idx), "'", "''") + "')";
        auto res = next->con->Query(sql);
        if (res->HasError()) {
            throw IOException("read_parquet failed for '%s': %s", info->GetChunkPath(g, chunk_idx),
                              res->GetError().c_str());
        }
        next->streams[g].result = std::move(res);
        next->streams[g].consumed = 0;
    }

    next->rows_total = info->vertex_count - chunk_idx * info->chunk_size;
    if (next->rows_total > info->chunk_size) {
        next->rows_total = info->chunk_size;
    }
    session = std::move(next); // publish only once every stream opened cleanly
}

void ReadVerticesV2::GraphArVertexFileReader::EnsureRows(ClientContext &context, idx_t group_idx, idx_t n) {
    auto &st = session->streams[group_idx];
    while (!st.current || st.consumed >= st.current->size()) {
        st.current = st.result->Fetch();
        st.consumed = 0;
        if (!st.current || st.current->size() == 0) {
            throw InternalException("read_vertices_v2: stream exhausted early in group %lld", group_idx);
        }
        (void)context;
    }
    if (st.current->size() - st.consumed < n) {
        throw InternalException("read_vertices_v2: misaligned stream in group %lld", group_idx);
    }
}

bool ReadVerticesV2::GraphArVertexFileReader::TryInitializeScan(ClientContext &context, GlobalTableFunctionState &,
                                                                LocalTableFunctionState &) {
    if (exhausted.load(std::memory_order_acquire)) {
        return false;
    }
    // a whole chunk file is a single batch: exactly one thread claims it and
    // scans it to exhaustion; every later claimant reports "no more batches",
    // which makes the framework FinishFile() this reader and move on. FinishFile
    // must not disturb the claiming thread's scan — hence we keep it a no-op
    if (claimed.exchange(true, std::memory_order_acq_rel)) {
        return false;
    }
    // NOTE: do NOT open the chunk here. TryInitializeScan runs while the
    // multi-file global lock is held — OpenChunk runs a nested query, and
    // blocking the lock (plus this worker) on it starves the scheduler and can
    // deadlock the whole query. The chunk is opened lazily in Scan(), which
    // runs without any lock held
    return true;
}

AsyncResult ReadVerticesV2::GraphArVertexFileReader::Scan(ClientContext &context, GlobalTableFunctionState &,
                                                          LocalTableFunctionState &, DataChunk &chunk) {
    if (!session) {
        // defensive: some claim paths (e.g. the bind-time initial reader) may
        // reach Scan without TryInitializeScan having opened the chunk
        OpenChunk(context);
    }
    auto &ss = *session;
    if (ss.offset >= ss.rows_total) {
        // file exhausted — release the scan resources; this reader is never
        // scanned again (later claimants are rejected via `exhausted`)
        exhausted.store(true, std::memory_order_release);
        session.reset();
        chunk.SetCardinality(0);
        return AsyncResult::FromChunk(chunk);
    }
    const idx_t n = MinValue<idx_t>(STANDARD_VECTOR_SIZE, ss.rows_total - ss.offset);

    // ensure every group's stream has n rows buffered
    for (idx_t g = 0; g < ss.streams.size(); g++) {
        EnsureRows(context, g, n);
    }

    // assemble the scan chunk: column j = flattened[column_indexes[j]]
    vector<LogicalType> scan_types;
    scan_types.reserve(column_indexes.size());
    for (idx_t j = 0; j < column_indexes.size(); j++) {
        const auto flatten_pos = column_indexes[j].GetPrimaryIndex();
        scan_types.push_back(flatten_pos < columns.size() ? columns[flatten_pos].type : LogicalType::BIGINT);
    }
    if (chunk.ColumnCount() != column_indexes.size()) {
        chunk.Initialize(context, scan_types);
    }

    const idx_t batch_start = ss.offset;
    for (idx_t j = 0; j < column_indexes.size(); j++) {
        const auto flatten_pos = column_indexes[j].GetPrimaryIndex();
        if (flatten_pos >= column_source.size()) {
            // virtual column appended by the framework after our base columns
            const auto virtual_index = flatten_pos - column_source.size();
            if (virtual_index >= virtual_column_ids.size()) {
                throw InternalException("Unknown virtual column in read_vertices_v2 scan output");
            }
            const auto virtual_id = virtual_column_ids[virtual_index];
            if (virtual_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
                for (idx_t i = 0; i < n; i++) {
                    chunk.data[j].SetValue(i, Value::BIGINT(static_cast<int64_t>(batch_start + i)));
                }
            } else if (virtual_id == MultiFileReader::COLUMN_IDENTIFIER_FILENAME ||
                       virtual_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX) {
                chunk.data[j].Reference(Value(file.path), static_cast<count_t>(n));
            } else {
                throw NotImplementedException("Unsupported virtual column in read_vertices_v2");
            }
            continue;
        }
        const auto g = column_source[flatten_pos];
        if (g == DConstants::INVALID_INDEX) {
            // the vertex index column: global index = chunk offset + row
            const auto chunk_base =
                file_list_idx.IsValid() ? file_list_idx.GetIndex() * info->chunk_size : static_cast<idx_t>(0);
            for (idx_t i = 0; i < n; i++) {
                chunk.data[j].SetValue(i, Value::BIGINT(static_cast<int64_t>(chunk_base + batch_start + i)));
            }
            continue;
        }
        auto &st = ss.streams[g];
        // find the query column index for this flatten position
        idx_t qidx = DConstants::INVALID_INDEX;
        for (idx_t q = 0; q < group_query_columns[g].size(); q++) {
            if (group_query_columns[g][q] == flatten_pos) {
                qidx = q;
                break;
            }
        }
        if (qidx == DConstants::INVALID_INDEX || st.consumed + n > st.current->size()) {
            throw InternalException("read_vertices_v2: column/stream mismatch (group %lld, col %lld)", g, j);
        }
        auto &src = st.current->data[qidx];
        // always copy: Slice may alias the fetched chunk's buffer (buffer->Slice
        // returns null for full-range slices), and that chunk is destroyed by
        // the next Fetch -> dangling buffer -> SIGBUS
        SelectionVector sel(n);
        for (idx_t i = 0; i < n; i++) {
            sel.set_index(i, static_cast<sel_t>(st.consumed + i));
        }
        chunk.data[j].Copy(src, sel, src.size(), st.consumed, 0, n);
    }
    chunk.SetCardinality(n);
    ss.offset += n;
    for (auto &st : ss.streams) {
        st.consumed += n;
    }
    // apply pushed-down filters (the mapper assigned them to us — we own them)
    if (filters && filters->HasFilters()) {
        if (filters->HasMultiColumnFilters()) {
            throw NotImplementedException("Multi-column filters are not supported by read_vertices_v2 yet");
        }
        vector<unique_ptr<Expression>> filter_exprs;
        for (auto &entry : *filters) {
            // local filter indexes are positions in the reader's scan output
            const auto scan_pos = entry.GetIndex().GetIndex();
            auto ref = make_uniq<BoundReferenceExpression>(scan_types[scan_pos], scan_pos);
            filter_exprs.push_back(entry.Filter().ToExpression(*ref));
        }
        unique_ptr<Expression> combined;
        for (auto &e : filter_exprs) {
            if (!combined) {
                combined = std::move(e);
            } else {
                auto conj = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
                conj->GetChildrenMutable().push_back(std::move(combined));
                conj->GetChildrenMutable().push_back(std::move(e));
                combined = std::move(conj);
            }
        }
        if (combined) {
            ExpressionExecutor filter_executor(context, *combined);
            SelectionVector sel(n);
            const auto count = filter_executor.SelectExpression(chunk, sel);
            chunk.Slice(sel, count);
        }
    }

    if (chunk.size() == 0 && ss.offset < ss.rows_total) {
        // every row of this batch was filtered out — an empty chunk maps to
        // FINISHED, which would end the whole file before it is exhausted
        return AsyncResult(SourceResultType::HAVE_MORE_OUTPUT);
    }
    return AsyncResult::FromChunk(chunk);
}

double ReadVerticesV2::GraphArVertexFileReader::GetProgressInFile(ClientContext &) {
    return !session || session->rows_total == 0 ? 1.0
                                                : static_cast<double>(session->offset) / session->rows_total;
}

string ReadVerticesV2::GraphArVertexFileReader::GetReaderType() const {
    return "graphar_vertices_v2";
}

void ReadVerticesV2::GraphArVertexFileReader::AddVirtualColumn(column_t virtual_column_id) {
    // the mapper appended a local column for it right before this call
    virtual_column_ids.push_back(virtual_column_id);
}

//-------------------------------------------------------------------
// Registration: clone parquet_scan, swap the reader
//-------------------------------------------------------------------

void ReadVerticesV2::Register(ExtensionLoader &loader) {
    // our extension may load before parquet (registration is alphabetical) —
    // force-load the statically linked parquet extension first
    DuckDB db_handle(loader.GetDatabaseInstance()); // non-owning view over the instance
    if (ExtensionHelper::LoadExtension(db_handle, "parquet") != ExtensionLoadResult::LOADED_EXTENSION) {
        return;
    }
    auto entry = loader.TryGetTableFunction("parquet_scan");
    if (!entry) {
        // parquet extension not loaded — cannot build on top of it
        return;
    }
    auto &catalog_entry = entry->Cast<TableFunctionCatalogEntry>();
    const auto &original_set = catalog_entry.functions;

    // FunctionSet holds immutable functions — build a fresh set with modified copies
    TableFunctionSet new_set(FUNCTION_NAME);
    for (const auto &fn : original_set.functions) {
        TableFunction copy(*fn);
        // parquet_scan signatures end with **kwargs — rebuild the signature with "type" inserted before it
        auto &signature = copy.GetSignature();
        vector<FunctionParameter> params;
        params.reserve(signature.GetParameterCount() + 1);
        for (idx_t i = 0; i < signature.GetParameterCount(); i++) {
            auto &param = signature.GetParameter(i);
            if (param.GetKind() == FunctionParameterKind::VAR_KEYWORD) {
                params.emplace_back("type", LogicalType::VARCHAR, Value(), FunctionParameterKind::KEYWORD_ONLY);
            }
            params.push_back(std::move(param));
        }
        auto return_type = signature.GetReturnType();
        signature = FunctionSignature(std::move(params), std::move(return_type));
        copy.get_multi_file_reader = GraphArVerticesMultiFileReader::CreateInstance;
        // plan transport of the cloned function is not ours to serialize
        copy.serialize = nullptr;
        copy.deserialize = nullptr;
        copy.statistics = nullptr;
        copy.SetName(FUNCTION_NAME);
        new_set.AddFunction(std::move(copy));
    }
    loader.RegisterFunction(std::move(new_set));
}

} // namespace duckdb
