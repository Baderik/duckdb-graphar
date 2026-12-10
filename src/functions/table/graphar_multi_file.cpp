#include "functions/table/graphar_multi_file.hpp"

#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "parquet_multi_file_info.hpp"
#include "parquet_reader.hpp"
#include "utils/vid_filter.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <exception>
#include <functional>
#include <thread>

namespace duckdb {

//===--------------------------------------------------------------------===//
// YAML subset
//===--------------------------------------------------------------------===//
namespace graphar_yaml {

vector<YLine> ParseLines(const string& text) {
    vector<YLine> out;
    for (const auto& raw : StringUtil::Split(text, "\n")) {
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
        const auto colon = content.find(':');
        if (colon == string::npos) {
            // list scalar without a colon ("- Person.vertex.yaml")
            if (StringUtil::StartsWith(content, "- ")) {
                content = content.substr(2);
            }
            StringUtil::Trim(content);
            out.push_back({static_cast<int>(indent), string(), content});
            continue;
        }
        auto key = content.substr(0, colon);
        auto val = colon + 1 < content.size() ? content.substr(colon + 1) : string();
        StringUtil::Trim(val);
        if (StringUtil::StartsWith(key, "- ")) {
            // list item opener: the item's first key follows the dash
            key = key.substr(2);
        }
        StringUtil::Trim(key);
        out.push_back({static_cast<int>(indent), key, val});
    }
    return out;
}

optional_idx FindKey(const vector<YLine>& lines, const string& key, idx_t from) {
    for (idx_t i = from; i < lines.size(); i++) {
        if (lines[i].key == key) {
            return i;
        }
    }
    return optional_idx();
}

string TopLevelValue(const vector<YLine>& lines, const string& key) {
    for (const auto& l : lines) {
        if (l.indent == 0 && l.key == key) {
            return l.val;
        }
    }
    return string();
}

vector<GarPropertyGroup> ParsePropertyGroups(const vector<YLine>& lines, idx_t pg_line) {
    vector<GarPropertyGroup> result;
    const int pg_indent = lines[pg_line].indent;
    const int item_indent = pg_indent + 2;  // "- file_type" items
    GarPropertyGroup current;
    bool have_group = false;
    bool in_props = false;
    int props_indent = 0;
    GarProperty cur_prop;
    bool have_prop = false;

    auto flush_prop = [&]() {
        if (have_prop && !cur_prop.name.empty()) {
            current.props.push_back(cur_prop);
        }
        cur_prop = GarProperty();
        have_prop = false;
    };
    auto flush_group = [&]() {
        flush_prop();
        if (have_group) {
            result.push_back(current);
        }
        current = GarPropertyGroup();
        have_group = false;
    };

    for (idx_t i = pg_line + 1; i < lines.size(); i++) {
        const auto& l = lines[i];
        if (l.indent <= pg_indent) {
            break;  // end of the property_groups block
        }
        if (l.indent == item_indent && l.key == "file_type") {
            // new group begins
            flush_group();
            in_props = false;
            have_group = true;
            current.file_type = l.val;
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

vector<string> TopLevelList(const vector<YLine>& lines, const string& key) {
    vector<string> result;
    for (idx_t i = 0; i < lines.size(); i++) {
        if (lines[i].indent != 0 || lines[i].key != key) {
            continue;
        }
        for (idx_t j = i + 1; j < lines.size() && lines[j].indent > 0; j++) {
            if (lines[j].key.empty() && !lines[j].val.empty()) {
                result.push_back(lines[j].val);
            }
        }
        break;
    }
    return result;
}

string ReadTextFile(FileSystem& fs, const string& path, const char* what) {
    unique_ptr<FileHandle> handle;
    try {
        handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
    } catch (std::exception& e) {
        // surface the underlying error (missing s3 config, auth failure, ...)
        throw IOException("Failed to open %s: %s (%s)", what, path, e.what());
    }
    // progressive read: NO GetFileSize() — on object stores that is an extra
    // HEAD round-trip per file on the critical path (same reasoning as
    // duckdb-iceberg's IcebergUtils::FileToString)
    string result;
    idx_t capacity = 4096;
    idx_t size = 0;
    result.resize(capacity);
    while (true) {
        if (size == capacity) {
            capacity *= 2;
            result.resize(capacity);
        }
        const auto bytes_read = handle->Read(&result[size], capacity - size);
        if (bytes_read == 0) {
            break;
        }
        size += NumericCast<idx_t>(bytes_read);
    }
    result.resize(size);
    return result;
}

//! like ReadTextFile but returns false instead of throwing when the file
//! cannot be opened; the error text goes to *error for the caller to report
bool TryReadTextFile(FileSystem& fs, const string& path, string& out, string* error) {
    try {
        out = ReadTextFile(fs, path, "info file");
        return true;
    } catch (IOException& e) {
        if (error) {
            *error = e.what();
        }
        return false;
    }
}

idx_t ReadCountFile(FileSystem& fs, const string& path, const char* what) {
    unique_ptr<FileHandle> handle;
    try {
        handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
    } catch (std::exception& e) {
        throw IOException("Failed to open %s: %s (%s)", what, path, e.what());
    }
    // GraphAr writes the counter as a raw little-endian int64 (8 bytes); some
    // hand-made data uses text. Read sequentially — no GetFileSize() HEAD trip
    char raw[sizeof(int64_t)];
    const auto bytes_read = handle->Read(raw, sizeof(raw));
    if (bytes_read == static_cast<int64_t>(sizeof(int64_t))) {
        int64_t value = 0;
        std::memcpy(&value, raw, sizeof(int64_t));
        if (value < 0) {
            throw IOException("Negative count in %s: %s", what, path);
        }
        return static_cast<idx_t>(value);
    }
    auto text = string(raw, NumericCast<idx_t>(bytes_read));
    StringUtil::Trim(text);
    return std::stoull(text);
}

string JoinPath(const string& a, const string& b) {
    if (a.empty()) {
        return b;
    }
    if (b.empty()) {
        return a;
    }
    if (a.back() == '/') {
        return b.front() == '/' ? a + b.substr(1) : a + b;
    }
    return b.front() == '/' ? a + b : a + "/" + b;
}

string DirName(const string& path) {
    const auto slash = path.find_last_of('/');
    return slash == string::npos ? string() : path.substr(0, slash);
}

}  // namespace graphar_yaml

namespace {

//! Runs work(i) for every i in [0, count) on up to `max_threads` threads that
//! take turns at the items, on the calling thread when one is enough. Returns
//! once all of them finished; the first exception met is rethrown.
void RunInParallel(idx_t count, idx_t max_threads, const std::function<void(idx_t)>& work) {
    const auto thread_count = MinValue(count, MaxValue<idx_t>(max_threads, 1));
    if (thread_count <= 1) {
        for (idx_t i = 0; i < count; i++) {
            work(i);
        }
        return;
    }
    vector<std::exception_ptr> errors(thread_count);
    auto run = [&](idx_t thread_idx) {
        try {
            for (idx_t i = thread_idx; i < count; i += thread_count) {
                work(i);
            }
        } catch (...) {
            errors[thread_idx] = std::current_exception();
        }
    };
    vector<std::thread> threads;
    threads.reserve(thread_count - 1);
    idx_t started = 1;
    try {
        for (; started < thread_count; started++) {
            threads.emplace_back(run, started);
        }
    } catch (...) {
        // no thread left to start: what is left runs on the calling thread
    }
    run(0);
    for (auto& thread : threads) {
        thread.join();
    }
    for (; started < thread_count; started++) {
        run(started);
    }
    for (auto& error : errors) {
        if (error) {
            std::rethrow_exception(error);
        }
    }
}

//! The offsets of the vertices of a vertex part in an ordered adjacency list:
//! how many edges of the part lie in front of each vertex's edges, and the
//! part's edge count at the end. Empty when they cannot be read.
vector<int64_t> ReadVertexOffsets(ClientContext& context, const ParquetOptions& options, const string& path) {
    try {
        auto reader = make_shared_ptr<ParquetReader>(context, OpenFileInfo(path), options);
        reader->column_ids.push_back(MultiFileLocalColumnId(0));
        reader->column_indexes.emplace_back(0);
        const auto file_type = reader->columns[0].type;
        DataChunk batch;
        batch.Initialize(context, {file_type});
        auto gstate = make_uniq<ParquetReadGlobalState>(nullptr);
        auto lstate = make_uniq<ParquetReadLocalState>();
        vector<int64_t> offsets;
        // the same driving loop as the group readers: claim a row group, run
        // its I/O inline, decode
        while (reader->TryInitializeScan(context, *gstate, *lstate)) {
            reader->PrepareScan(context, *gstate, *lstate);
            auto io_result = reader->ScheduleIO(context, *gstate, *lstate);
            if (io_result.GetResultType() == AsyncResultType::BLOCKED) {
                io_result.ExecuteTasksSynchronously();
            }
            while (true) {
                batch.Reset();
                auto result = reader->Scan(context, *gstate, *lstate, batch);
                if (result.GetResultType() == AsyncResultType::BLOCKED) {
                    result.ExecuteTasksSynchronously();
                    continue;
                }
                Vector values(LogicalType::BIGINT);
                if (file_type == LogicalType::BIGINT) {
                    values.Reference(batch.data[0]);
                } else {
                    VectorOperations::Cast(context, batch.data[0], values, batch.size());
                }
                const auto data = FlatVector::GetData<int64_t>(values);
                offsets.insert(offsets.end(), data, data + batch.size());
                if (result.GetResultType() == AsyncResultType::FINISHED) {
                    break;
                }
            }
        }
        return offsets;
    } catch (InterruptException&) {
        throw;
    } catch (...) {
        // unreadable: the caller reads the part whole
        return {};
    }
}

//! The vertices the filters name in `column` (id =, IN, OR of equalities);
//! empty when they name none there
vector<int64_t> VerticesNamedBy(ClientContext& context, const vector<unique_ptr<Expression>>& filters,
                                const string& column) {
    // the extraction takes the filters it looks at away: it gets copies
    vector<unique_ptr<Expression>> probes;
    probes.reserve(filters.size());
    for (const auto& filter : filters) {
        probes.push_back(filter->Copy());
    }
    const auto extracted = ExtractVidFilterPushdown(
        context, probes, [&column](const string& name, const Value&) { return name == column; });
    if (!extracted.consumed || extracted.matched_column != column) {
        return {};
    }
    return vector<int64_t>(extracted.vids.begin(), extracted.vids.end());
}

}  // namespace

//===--------------------------------------------------------------------===//
// GraphArLayout
//===--------------------------------------------------------------------===//
GraphArLayout::~GraphArLayout() = default;

void GraphArLayout::AddFile(File file) {
    lock_guard<mutex> guard(files_lock);
    file_names.push_back(file.group_paths[0]);
    files[file.group_paths[0]] = std::move(file);
}

GraphArLayout::File GraphArLayout::GetFile(const string& path) const {
    lock_guard<mutex> guard(files_lock);
    auto entry = files.find(path);
    if (entry == files.end()) {
        throw InternalException("GraphAr: no composite file is listed as '%s'", path);
    }
    return entry->second;
}

string GraphArLayout::GetFileName(idx_t file_idx) const {
    lock_guard<mutex> guard(files_lock);
    if (file_idx >= file_names.size()) {
        throw InternalException("GraphAr: composite file %llu is not listed", file_idx);
    }
    return file_names[file_idx];
}

idx_t GraphArLayout::FileCount() const {
    lock_guard<mutex> guard(files_lock);
    return file_names.size();
}

void GraphArLayout::SetRowCount(idx_t rows, bool exact) {
    total_rows = rows;
    has_exact_row_count = exact;
}

//===--------------------------------------------------------------------===//
// GraphArEdgeParts
//===--------------------------------------------------------------------===//
GraphArEdgeParts::GraphArEdgeParts(ClientContext& context_p, GraphArLayout& layout_p, GraphArEdgeLocation location_p,
                                   idx_t window_p, optional<idx_t> known_vertex_count)
    : context(context_p),
      fs(FileSystem::GetFileSystem(context)),
      layout(layout_p),
      location(std::move(location_p)),
      window(MaxValue<idx_t>(window_p, 1)),
      vertex_count(known_vertex_count ? *known_vertex_count : ReadVertexCount()),
      part_count((vertex_count + location.vertex_chunk_size - 1) / location.vertex_chunk_size) {}

idx_t GraphArEdgeParts::ConfiguredWindow(ClientContext& context) {
    Value setting;
    (void)context.TryGetCurrentSetting(Identifier("graphar_edge_part_window"), setting);
    const auto window = setting.IsNull() ? DEFAULT_WINDOW : setting.GetValue<idx_t>();
    if (window == 0) {
        throw InvalidInputException("graphar_edge_part_window must be at least 1");
    }
    return window;
}

bool GraphArEdgeParts::ListNextWindow() {
    lock_guard<mutex> guard(lock);
    return ListWindow(state);
}

idx_t GraphArEdgeParts::ListedParts() const {
    lock_guard<mutex> guard(lock);
    return state.listed_parts;
}

idx_t GraphArEdgeParts::FileCount() const {
    lock_guard<mutex> guard(lock);
    return state.file_names.size();
}

string GraphArEdgeParts::GetFileName(idx_t file_idx) const {
    lock_guard<mutex> guard(lock);
    if (file_idx >= state.file_names.size()) {
        throw InternalException("GraphAr: composite file %llu is not listed", file_idx);
    }
    return state.file_names[file_idx];
}

idx_t GraphArEdgeParts::ListedRows() const {
    lock_guard<mutex> guard(lock);
    idx_t rows = 0;
    for (const auto& name : state.file_names) {
        rows += layout.GetFile(name).rows;
    }
    return rows;
}

void GraphArEdgeParts::ResolveRowCount() {
    std::call_once(row_count_once, [&] {
        idx_t parts, edges;
        // GraphAr counts the edges of a vertex part only, so the count of the
        // whole edge type comes from the parts listed: all of them when the
        // first window covers the graph, a sample otherwise
        ListNextWindow();
        // a sample without edges says nothing about the rest of the graph
        for (;;) {
            {
                lock_guard<mutex> guard(lock);
                parts = state.listed_parts;
                edges = state.listed_edges;
            }
            if (edges > 0 || parts == part_count) {
                break;
            }
            ListNextWindow();
        }
        if (parts == part_count) {
            layout.SetRowCount(edges, true);
            return;
        }
        const auto edges_per_part = static_cast<double>(edges) / static_cast<double>(parts);
        const auto estimate = static_cast<idx_t>(std::ceil(edges_per_part * static_cast<double>(part_count)));
        layout.SetRowCount(MaxValue<idx_t>(estimate, 1), false);
    });
}

void GraphArEdgeParts::RestrictToVertices(const vector<int64_t>& vids) {
    State next;
    next.restricted = true;
    // ids outside the vertex count have no edges
    vector<int64_t> wanted;
    for (const auto vid : vids) {
        if (vid >= 0 && vid < static_cast<int64_t>(vertex_count)) {
            wanted.push_back(vid);
        }
    }
    std::sort(wanted.begin(), wanted.end());
    wanted.erase(std::unique(wanted.begin(), wanted.end()), wanted.end());
    // one entry per vertex part, with the vertices wanted in it as ranges
    for (const auto vid : wanted) {
        const auto part = static_cast<idx_t>(vid / static_cast<int64_t>(location.vertex_chunk_size));
        if (next.wanted_parts.empty() || next.wanted_parts.back() != part) {
            next.wanted_parts.push_back(part);
            next.wanted_ranges.emplace_back();
        }
        auto& ranges = next.wanted_ranges.back();
        if (!ranges.empty() && ranges.back().second + 1 == vid) {
            ranges.back().second = vid;
        } else {
            ranges.emplace_back(vid, vid);
        }
    }

    lock_guard<mutex> guard(lock);
    state = std::move(next);
}

bool GraphArEdgeParts::ListWindow(State& state) {
    // a resolver lists the vertex parts in a row: every one of them, or just
    // the wanted ones
    const auto sequence_size = state.restricted ? static_cast<idx_t>(state.wanted_parts.size()) : part_count;
    const auto first = state.restricted ? state.next_wanted : state.listed_parts;
    if (first == sequence_size) {
        return false;
    }
    const auto count = MinValue(window, sequence_size - first);
    const auto part_of = [&](idx_t i) { return state.restricted ? state.wanted_parts[i] : i; };
    // only the chunks of a wanted part are picked from its offset file
    const bool pick_chunks = state.restricted && location.ordered;

    vector<idx_t> counts(count);
    vector<vector<int64_t>> offsets(count);
    vector<std::optional<vector<ChunkRange>>> chunks(count);
    // one thread per request, as far as that fits MAX_THREADS: the offset file
    // of a part is read alongside its counter
    const auto options = ParquetOptions(context);
    const auto reads = pick_chunks ? 2 : 1;
    RunInParallel(reads * count, MinValue(reads * count, MAX_THREADS), [&](idx_t i) {
        const auto part = part_of(first + i / reads);
        if (pick_chunks && i % reads != 0) {
            offsets[i / reads] = ReadVertexOffsets(context, options, OffsetPath(part));
        } else {
            counts[i / reads] = graphar_yaml::ReadCountFile(fs, CounterPath(part), "edge count file");
        }
    });
    for (idx_t i = 0; i < count; i++) {
        const auto part = part_of(first + i);
        if (pick_chunks) {
            chunks[i] = ChunksOfVertices(part, counts[i], state.wanted_ranges[first + i], offsets[i]);
        }
        AddPartFiles(state, part, counts[i], chunks[i]);
    }
    if (state.restricted) {
        state.next_wanted += count;
    }
    return true;
}

void GraphArEdgeParts::AddPartFiles(State& state, idx_t part, idx_t edge_count,
                                    const std::optional<vector<ChunkRange>>& chunks) {
    const auto chunk_count = (edge_count + location.chunk_size - 1) / location.chunk_size;
    const auto add = [&](idx_t chunk) {
        GraphArLayout::File file;
        file.group_paths.reserve(layout.group_count);
        file.rows = MinValue(location.chunk_size, edge_count - chunk * location.chunk_size);
        const auto chunk_name = "part" + std::to_string(part) + "/chunk" + std::to_string(chunk);
        for (const auto& group_dir : location.group_dirs) {
            file.group_paths.push_back(graphar_yaml::JoinPath(group_dir, chunk_name));
        }
        state.file_names.push_back(file.group_paths[0]);
        layout.AddFile(std::move(file));
    };
    if (!chunks) {
        for (idx_t chunk = 0; chunk < chunk_count; chunk++) {
            add(chunk);
        }
    } else {
        // a range past the part's chunks would mean offsets that do not fit its counter
        for (const auto& range : *chunks) {
            for (idx_t chunk = range.first; chunk < chunk_count && chunk <= range.second; chunk++) {
                add(chunk);
            }
        }
    }
    state.listed_parts++;
    state.listed_edges += edge_count;
}

std::optional<vector<GraphArEdgeParts::ChunkRange>> GraphArEdgeParts::ChunksOfVertices(
    idx_t part, idx_t edge_count, const vector<VertexRange>& ranges, const vector<int64_t>& offsets) const {
    // one offset per vertex of the part, and the part's edge count in front of them
    const auto vertices = MinValue<idx_t>(location.vertex_chunk_size, vertex_count - part * location.vertex_chunk_size);
    if (offsets.size() != vertices + 1 || offsets.back() != static_cast<int64_t>(edge_count)) {
        return nullopt;
    }
    const auto part_begin = static_cast<int64_t>(part) * static_cast<int64_t>(location.vertex_chunk_size);
    vector<ChunkRange> chunks;
    for (const auto& range : ranges) {
        const auto first = range.first - part_begin;
        const auto last = range.second + 1 - part_begin;  // where the edges of the next vertex start
        if (last >= NumericCast<int64_t>(offsets.size()) || offsets[first] > offsets[last]) {
            // the offsets do not describe these vertices
            return nullopt;
        }
        if (offsets[last] > offsets[first]) {
            chunks.emplace_back(static_cast<idx_t>(offsets[first] / static_cast<int64_t>(location.chunk_size)),
                                static_cast<idx_t>((offsets[last] - 1) / static_cast<int64_t>(location.chunk_size)));
        }
    }
    return chunks;
}

idx_t GraphArEdgeParts::ReadVertexCount() const {
    return graphar_yaml::ReadCountFile(fs, graphar_yaml::JoinPath(location.adj_dir, "vertex_count"),
                                       "vertex count file");
}

string GraphArEdgeParts::CounterPath(idx_t part) const {
    return graphar_yaml::JoinPath(location.adj_dir, "edge_count" + std::to_string(part));
}

string GraphArEdgeParts::OffsetPath(idx_t part) const {
    return graphar_yaml::JoinPath(graphar_yaml::JoinPath(location.adj_dir, "offset"), "chunk" + std::to_string(part));
}

//===--------------------------------------------------------------------===//
// GraphArScanState
//===--------------------------------------------------------------------===//
shared_ptr<GraphArLayout> GraphArScanState::EnsureResolved() {
    if (!resolved) {
        for (const auto& kw : spec->keywords) {
            if (options.find(kw) == options.end()) {
                throw BinderException("%s requires the '%s' named parameter", spec->name, kw);
            }
        }
        resolved = spec->load(*this);
    }
    return resolved;
}

const string& GraphArScanState::GetOption(const string& key) const {
    auto entry = options.find(key);
    if (entry == options.end()) {
        throw BinderException("%s requires the '%s' named parameter", spec->name, key);
    }
    return entry->second;
}

//===--------------------------------------------------------------------===//
// GraphArFileList
//===--------------------------------------------------------------------===//
GraphArFileList::GraphArFileList(shared_ptr<GraphArScanState> state_p)
    : LazyMultiFileList(state_p->context), state(std::move(state_p)) {}

GraphArEdgeParts* GraphArFileList::Parts() const {
    return restricted_parts ? restricted_parts.get() : state->EnsureResolved()->parts.get();
}

idx_t GraphArFileList::ListedFileCount() const {
    const auto* parts = Parts();
    return parts ? parts->FileCount() : state->EnsureResolved()->FileCount();
}

string GraphArFileList::ListedFileName(idx_t file_idx) const {
    const auto* parts = Parts();
    return parts ? parts->GetFileName(file_idx) : state->EnsureResolved()->GetFileName(file_idx);
}

idx_t GraphArFileList::GetTotalFileCount() const { return ListedFileCount(); }

unique_ptr<NodeStatistics> GraphArFileList::GetCardinality(ClientContext&) const {
    auto& layout = *state->EnsureResolved();
    if (restricted_parts) {
        // The scan reads the files this resolver lists, whatever else the edge
        // type has: their rows are what it hands to its filters. Listing them
        // is no read of its own, the scan needs them anyway.
        while (restricted_parts->ListNextWindow()) {
        }
        const auto rows = restricted_parts->ListedRows();
        return make_uniq<NodeStatistics>(rows, rows);
    }
    // Asked for when the optimizer estimates the plan, which is after it pushed
    // the filters down: a restricted scan never gets here, and an unrestricted
    // one reads the sample window anyway.
    if (layout.parts) {
        layout.parts->ResolveRowCount();
    }
    if (layout.has_exact_row_count) {
        return make_uniq<NodeStatistics>(layout.total_rows, layout.total_rows);
    }
    // a sample-based estimate. Without any, the optimizer takes the scan for a
    // single row
    return make_uniq<NodeStatistics>(layout.total_rows);
}

unique_ptr<MultiFileList> GraphArFileList::Copy() const {
    auto copy = make_uniq<GraphArFileList>(state);
    copy->restricted_parts = restricted_parts;
    copy->wanted_chunks = wanted_chunks;
    return copy;
}

void GraphArFileList::Restart() {
    expanded_files.clear();
    expanded_listed_files = 0;
}

void GraphArFileList::RestrictToVertices(ClientContext& context, const GraphArEdgeLocation& location,
                                         const vector<int64_t>& vids) {
    auto& layout = *state->EnsureResolved();
    // the vertex count of the list the scan reads anyway is known already
    const bool same_list = layout.parts && layout.parts->Location().adj_dir == location.adj_dir;
    // a resolver of this list's own: the one Load created is shared by every
    // copy of the list
    auto parts =
        make_shared_ptr<GraphArEdgeParts>(context, layout, location, GraphArEdgeParts::ConfiguredWindow(context),
                                          same_list ? optional<idx_t>(layout.parts->VertexCount()) : nullopt);
    parts->RestrictToVertices(vids);

    lock_guard<mutex> guard(lock);
    restricted_parts = std::move(parts);
    Restart();
}

void GraphArFileList::RestrictToChunks(const vector<int64_t>& vids, idx_t vertex_chunk_size) {
    lock_guard<mutex> guard(lock);
    wanted_chunks.clear();
    // chunk file i holds the vertices [i * vertex_chunk_size, (i + 1) * vertex_chunk_size)
    for (const auto vid : vids) {
        if (vid >= 0) {
            wanted_chunks.insert(static_cast<idx_t>(vid) / vertex_chunk_size);
        }
    }
    Restart();
}

void GraphArFileList::ClearRestriction() {
    lock_guard<mutex> guard(lock);
    restricted_parts.reset();
    wanted_chunks.clear();
    Restart();
}

bool GraphArFileList::ExpandNextPath() const {
    while (true) {
        if (expanded_listed_files == ListedFileCount()) {
            // everything listed is expanded: list the next vertex parts
            auto* parts = Parts();
            if (!parts || !parts->ListNextWindow()) {
                return false;
            }
            continue;
        }
        const auto file_idx = expanded_listed_files++;
        // a vertex layout restricted to some chunks leaves the other files unread
        if (wanted_chunks.size() && !restricted_parts && !wanted_chunks.count(file_idx)) {
            continue;
        }
        expanded_files.push_back(OpenFileInfo(ListedFileName(file_idx)));
        return true;
    }
}

//===--------------------------------------------------------------------===//
// GraphArMultiFileReader
//===--------------------------------------------------------------------===//
GraphArMultiFileReader::GraphArMultiFileReader(const GraphArFunctionSpec& spec_p) : spec(spec_p) {}

shared_ptr<MultiFileList> GraphArMultiFileReader::CreateFileList(ClientContext& context, const vector<string>& paths,
                                                                 const FileGlobInput&) {
    if (paths.size() != 1) {
        throw BinderException("%s takes a single path to a graph info yaml", spec.name);
    }
    if (!state) {
        state = make_shared_ptr<GraphArScanState>();
        state->spec = &spec;
        state->gar_path = paths[0];
        state->context = &context;
    }
    return make_shared_ptr<GraphArFileList>(state);
}

bool GraphArMultiFileReader::ParseOption(const Identifier& key, const Value& val, MultiFileOptions&, ClientContext&) {
    const auto& name = key.GetIdentifierName();
    for (const auto& kw : spec.keywords) {
        if (StringUtil::CIEquals(name, kw)) {
            // omitted keywords arrive as their NULL default — EnsureResolved
            // then reports the missing parameter
            if (!val.IsNull()) {
                state->options[kw] = StringValue::Get(val);
            }
            return true;
        }
    }
    return false;  // fall through to parquet's own options
}

bool GraphArMultiFileReader::Bind(MultiFileOptions&, MultiFileList& files, vector<LogicalType>& return_types,
                                  vector<Identifier>& names, MultiFileReaderBindData& bind_data) {
    auto layout = files.Cast<GraphArFileList>().state->EnsureResolved();
    // column order here MUST match the composite reader's `columns`
    vector<string> col_names;
    for (const auto& col : layout->columns) {
        col_names.push_back(col.name);
        return_types.push_back(col.type);
    }
    names = StringsToIdentifiers(col_names);
    bind_data.mapping = MultiFileColumnMappingMode::BY_NAME;
    return true;
}

void GraphArMultiFileReader::BindOptions(MultiFileOptions& options, MultiFileList&, vector<LogicalType>&,
                                         vector<Identifier>&, MultiFileReaderBindData&) {
    options.auto_detect_hive_partitioning = false;
    options.hive_partitioning = false;
    options.union_by_name = false;
}

unique_ptr<MultiFileList> GraphArMultiFileReader::ComplexFilterPushdown(ClientContext& context, MultiFileList& files,
                                                                        const MultiFileOptions&, MultiFilePushdownInfo&,
                                                                        vector<unique_ptr<Expression>>& filters) {
    auto& list = files.Cast<GraphArFileList>();
    auto& layout = *list.state->EnsureResolved();
    // The filters stay with the scan, which applies them to the rows it reads:
    // the restriction only keeps files from being read. It is taken from the
    // filters of this call alone, so a list copied from a restricted one ends
    // up restricted by its own filters - or not at all.
    // The first column is the id of the vertex a row starts at, the second the
    // id of the one it ends at.
    const auto& columns = layout.columns;
    const bool edges = !layout.edge_lists.empty();
    auto vids = VerticesNamedBy(context, filters, columns[0].name);
    bool by_dst = false;
    if (vids.empty() && edges) {
        vids = VerticesNamedBy(context, filters, columns[1].name);
        by_dst = true;
    }
    if (vids.empty()) {
        list.ClearRestriction();
        return nullptr;
    }
    if (!edges) {
        list.RestrictToChunks(vids, layout.vertex_chunk_size);
        return nullptr;
    }
    // the edges of a vertex are grouped by part only in a list aligned by its side
    for (const auto& candidate : layout.edge_lists) {
        if (candidate.aligned_by_dst == by_dst) {
            list.RestrictToVertices(context, candidate, vids);
            return nullptr;
        }
    }
    list.ClearRestriction();
    return nullptr;
}

ReaderInitializeType GraphArMultiFileReader::InitializeReader(MultiFileReaderData& reader_data,
                                                              const MultiFileBindData& bind_data,
                                                              const vector<MultiFileColumnDefinition>& global_columns,
                                                              const vector<ColumnIndex>& global_column_ids,
                                                              optional_ptr<TableFilterSet> table_filters,
                                                              ClientContext& context, MultiFileGlobalState& gstate) {
    MultiFileReader::FinalizeBind(reader_data, bind_data.file_options, bind_data.reader_bind, global_columns,
                                  global_column_ids, context, gstate.multi_file_reader_state.get());
    return MultiFileReader::CreateMapping(context, reader_data, global_columns, global_column_ids, table_filters,
                                          gstate.file_list, bind_data.reader_bind, bind_data.virtual_columns);
}

shared_ptr<BaseFileReader> GraphArMultiFileReader::CreateReader(ClientContext&, GlobalTableFunctionState&,
                                                                const OpenFileInfo& file, idx_t,
                                                                const MultiFileBindData&) {
    return make_shared_ptr<GraphArCompositeFileReader>(file, state->EnsureResolved());
}

shared_ptr<BaseFileReader> GraphArMultiFileReader::CreateReader(ClientContext&, const OpenFileInfo& file,
                                                                BaseFileReaderOptions&, const MultiFileOptions&,
                                                                MultiFileReaderInterface&) {
    return make_shared_ptr<GraphArCompositeFileReader>(file, state->EnsureResolved());
}

unique_ptr<MultiFileReader> GraphArMultiFileReader::Copy() const {
    auto copy = make_uniq<GraphArMultiFileReader>(spec);
    copy->state = state;
    return unique_ptr<MultiFileReader>(copy.release());
}

//===--------------------------------------------------------------------===//
// GraphArCompositeFileReader
//===--------------------------------------------------------------------===//
GraphArCompositeFileReader::GraphArCompositeFileReader(const OpenFileInfo& file, shared_ptr<GraphArLayout> layout_p)
    : BaseFileReader(file), layout(std::move(layout_p)) {
    for (const auto& col : layout->columns) {
        columns.emplace_back(col.name, col.type);
        column_source.push_back(col.group);
    }
}

void GraphArCompositeFileReader::OpenSession(ClientContext& context) {
    // a copy: the layout keeps growing while the scan runs
    const auto description = layout->GetFile(file.path);
    const auto& paths = description.group_paths;

    // which flattened (base) columns are projected? Virtual columns appended by
    // the framework live at positions >= column_source.size()
    vector<bool> projected(column_source.size(), false);
    for (const auto& ci : column_indexes) {
        const auto p = ci.GetPrimaryIndex();
        if (p < column_source.size()) {
            projected[p] = true;
        }
    }

    // the projected columns of each group, in flatten order. A group without
    // any is not read at all: row alignment never depends on it, GraphAr
    // guarantees all group files of a chunk hold the same rows
    vector<vector<idx_t>> group_columns_of(layout->group_count);
    active_groups.clear();
    for (idx_t p = 0; p < column_source.size(); p++) {
        const auto g = column_source[p];
        if (projected[p] && g != DConstants::INVALID_INDEX) {
            group_columns_of[g].push_back(p);
        }
    }
    for (idx_t g = 0; g < layout->group_count; g++) {
        if (!group_columns_of[g].empty()) {
            active_groups.push_back(g);
        }
    }
    column_query_pos.assign(column_source.size(), DConstants::INVALID_INDEX);

    auto next = make_shared_ptr<ScanSession>();
    next->streams.resize(layout->group_count);
    // every open is a request pair, and every row group read another one: on
    // object storage the group files are read alongside each other, so that k
    // of them do not cost k round trips before the first row
    next->parallel_groups = FileSystem::IsRemoteFile(paths[0]);
    const auto options = ParquetOptions(context);
    const auto open = [&](idx_t g) {
        next->streams[g].reader = make_shared_ptr<ParquetReader>(context, OpenFileInfo(paths[g]), options);
    };
    ForEachGroup(*next, active_groups, open);

    for (const auto g : active_groups) {
        const auto& group_columns = group_columns_of[g];
        auto& reader = *next->streams[g].reader;
        // projection pushdown: the reader emits exactly the group's projected
        // columns, in flatten order. No filters are handed to it — dropping
        // rows in one group would break the row alignment between groups
        vector<LogicalType> buffer_types;
        for (idx_t q = 0; q < group_columns.size(); q++) {
            const auto p = group_columns[q];
            const auto& name = columns[p].name.GetIdentifierName();
            optional_idx file_col;
            for (idx_t i = 0; i < reader.columns.size() && !file_col.IsValid(); i++) {
                if (reader.columns[i].name.GetIdentifierName() == name) {
                    file_col = i;
                }
            }
            for (idx_t i = 0; i < reader.columns.size() && !file_col.IsValid(); i++) {
                if (StringUtil::CIEquals(reader.columns[i].name.GetIdentifierName(), name)) {
                    file_col = i;
                }
            }
            if (!file_col.IsValid()) {
                throw IOException("GraphAr: column '%s' not found in '%s'", name, paths[g]);
            }
            column_query_pos[p] = q;
            reader.column_ids.push_back(MultiFileLocalColumnId(file_col.GetIndex()));
            reader.column_indexes.emplace_back(file_col.GetIndex());
            buffer_types.push_back(reader.columns[file_col.GetIndex()].type);
        }
        auto& st = next->streams[g];
        st.buffer = make_uniq<DataChunk>();
        st.buffer->Initialize(context, buffer_types);
        st.gstate = make_uniq<ParquetReadGlobalState>(nullptr);
        st.lstate = make_uniq<ParquetReadLocalState>();
    }

    next->rows_total = description.rows;
    next->index_base = description.index_base;
    session = std::move(next);  // publish only once every reader opened cleanly
}

void GraphArCompositeFileReader::ForEachGroup(ScanSession& ss, const vector<idx_t>& groups,
                                              const std::function<void(idx_t)>& work) {
    if (!ss.parallel_groups || groups.size() <= 1) {
        for (const auto g : groups) {
            work(g);
        }
        return;
    }
    RunInParallel(groups.size(), GROUP_IO_THREADS, [&](idx_t i) { work(groups[i]); });
}

void GraphArCompositeFileReader::FetchBatch(ClientContext& context, ScanSession::GroupStream& st, idx_t group_idx) {
    // same driving loop as parquet's read_single_parquet_file: claim the next
    // row group, run its I/O inline, decode until a non-empty batch
    auto& reader = *st.reader;
    st.consumed = 0;
    bool resuming_blocked_scan = false;
    while (true) {
        if (!st.has_row_group) {
            if (!reader.TryInitializeScan(context, *st.gstate, *st.lstate)) {
                throw IOException("GraphAr: group %llu file '%s' has fewer rows than expected", group_idx,
                                  reader.GetFileName());
            }
            reader.PrepareScan(context, *st.gstate, *st.lstate);
            st.has_row_group = true;
            auto io_result = reader.ScheduleIO(context, *st.gstate, *st.lstate);
            if (io_result.GetResultType() == AsyncResultType::BLOCKED) {
                io_result.ExecuteTasksSynchronously();
            }
        }
        if (!resuming_blocked_scan) {
            st.buffer->Reset();
        }
        auto scan_result = reader.Scan(context, *st.gstate, *st.lstate, *st.buffer);
        resuming_blocked_scan = scan_result.GetResultType() == AsyncResultType::BLOCKED;
        switch (scan_result.GetResultType()) {
            case AsyncResultType::BLOCKED:
                // partial data stays in the buffer; the resumed scan completes it
                scan_result.ExecuteTasksSynchronously();
                continue;
            case AsyncResultType::HAVE_MORE_OUTPUT:
                if (st.buffer->size() == 0) {
                    continue;
                }
                return;
            case AsyncResultType::FINISHED:
                st.has_row_group = false;
                if (st.buffer->size() != 0) {
                    return;
                }
                continue;
            default:
                throw InternalException("GraphAr: unexpected parquet scan result %s",
                                        EnumUtil::ToChars(scan_result.GetResultType()));
        }
    }
}

bool GraphArCompositeFileReader::TryInitializeScan(ClientContext&, GlobalTableFunctionState&,
                                                   LocalTableFunctionState&) {
    if (exhausted.load(std::memory_order_acquire)) {
        return false;
    }
    // a composite file is a single batch: exactly one thread claims it and
    // scans it to exhaustion; every later claimant reports "no more batches",
    // which makes the framework FinishFile() this reader and move on. FinishFile
    // must not disturb the claiming thread's scan — hence we keep it a no-op
    if (claimed.exchange(true, std::memory_order_acq_rel)) {
        return false;
    }
    // NOTE: do NOT open the files here. TryInitializeScan runs while the
    // multi-file global lock is held — opening k parquet files (footer reads)
    // under it would serialize every worker behind this one. They are opened
    // lazily in Scan(), which runs without any lock held
    return true;
}

AsyncResult GraphArCompositeFileReader::Scan(ClientContext& context, GlobalTableFunctionState&,
                                             LocalTableFunctionState&, DataChunk& chunk) {
    if (!session) {
        OpenSession(context);
    }
    auto& ss = *session;
    if (ss.offset >= ss.rows_total) {
        // file exhausted — release the scan resources; this reader is never
        // scanned again (later claimants are rejected via `exhausted`)
        exhausted.store(true, std::memory_order_release);
        session.reset();
        chunk.SetCardinality(0);
        return AsyncResult::FromChunk(chunk);
    }
    idx_t n = MinValue<idx_t>(STANDARD_VECTOR_SIZE, ss.rows_total - ss.offset);

    // every group needs buffered rows; batch boundaries may differ per group
    // file (different row-group sizes), so emit the common prefix only
    vector<idx_t> fetch_groups;
    for (const auto g : active_groups) {
        if (ss.streams[g].consumed >= ss.streams[g].buffer->size()) {
            fetch_groups.push_back(g);
        }
    }
    ForEachGroup(ss, fetch_groups, [&](idx_t g) { FetchBatch(context, ss.streams[g], g); });
    for (const auto g : active_groups) {
        n = MinValue<idx_t>(n, ss.streams[g].buffer->size() - ss.streams[g].consumed);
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
                throw InternalException("GraphAr: unknown virtual column in scan output");
            }
            const auto virtual_id = virtual_column_ids[virtual_index];
            if (virtual_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
                auto writer = FlatVector::Writer<int64_t>(chunk.data[j], n);
                for (idx_t i = 0; i < n; i++) {
                    writer.WriteValue(static_cast<int64_t>(batch_start + i));
                }
            } else if (virtual_id == MultiFileReader::COLUMN_IDENTIFIER_FILENAME ||
                       virtual_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX) {
                chunk.data[j].Reference(Value(file.path), static_cast<count_t>(n));
            } else {
                throw NotImplementedException("Unsupported virtual column in GraphAr scan");
            }
            continue;
        }
        const auto g = column_source[flatten_pos];
        if (g == DConstants::INVALID_INDEX) {
            // computed global index: file base + row within the file
            const auto base = ss.index_base;
            auto writer = FlatVector::Writer<int64_t>(chunk.data[j], n);
            for (idx_t i = 0; i < n; i++) {
                writer.WriteValue(static_cast<int64_t>(base + batch_start + i));
            }
            continue;
        }
        auto& st = ss.streams[g];
        const auto qidx = column_query_pos[flatten_pos];
        if (qidx == DConstants::INVALID_INDEX || st.consumed + n > st.buffer->size()) {
            throw InternalException("GraphAr: column/stream mismatch (group %lld, col %lld)", g, j);
        }
        auto& src = st.buffer->data[qidx];
        auto& dst = chunk.data[j];
        if (src.GetType() != dst.GetType()) {
            // parquet physical type differs from the GraphAr-declared type
            Vector slice(src, st.consumed, st.consumed + n);
            VectorOperations::Cast(context, slice, dst, n);
        } else if (st.consumed == 0 && n == st.buffer->size()) {
            // whole decoded batch: zero-copy. The buffer is only reset by the
            // next FetchBatch, i.e. after this chunk was consumed downstream
            dst.Reference(src);
        } else {
            VectorOperations::Copy(src, dst, st.consumed + n, st.consumed, 0);
        }
    }
    chunk.SetCardinality(n);
    ss.offset += n;
    for (const auto g : active_groups) {
        ss.streams[g].consumed += n;
    }
    if (n == 0) {
        throw InternalException("GraphAr: empty batch before end of file %s", file.path);
    }
    // apply pushed-down filters (the mapper assigned them to us — we own them)
    if (filters && filters->HasFilters()) {
        if (filters->HasMultiColumnFilters()) {
            throw NotImplementedException("Multi-column filters are not supported by GraphAr scans yet");
        }
        vector<unique_ptr<Expression>> filter_exprs;
        for (auto& entry : *filters) {
            // local filter indexes are positions in the reader's scan output
            const auto scan_pos = entry.GetIndex().GetIndex();
            auto ref = make_uniq<BoundReferenceExpression>(scan_types[scan_pos], scan_pos);
            filter_exprs.push_back(entry.Filter().ToExpression(*ref));
        }
        unique_ptr<Expression> combined;
        for (auto& e : filter_exprs) {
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

double GraphArCompositeFileReader::GetProgressInFile(ClientContext&) {
    return !session || session->rows_total == 0 ? 1.0 : static_cast<double>(session->offset) / session->rows_total;
}

string GraphArCompositeFileReader::GetReaderType() const { return "graphar_composite"; }

void GraphArCompositeFileReader::AddVirtualColumn(column_t virtual_column_id) {
    // the mapper appended a local column for it right before this call
    virtual_column_ids.push_back(virtual_column_id);
}

//===--------------------------------------------------------------------===//
// Registration: clone parquet_scan, swap the reader
//===--------------------------------------------------------------------===//
void RegisterGraphArScan(ExtensionLoader& loader, const GraphArFunctionSpec& spec,
                         table_function_get_multi_file_reader_t create_reader) {
    // our extension may load before parquet (registration is alphabetical) —
    // force-load the statically linked parquet extension first
    DuckDB db_handle(loader.GetDatabaseInstance());  // non-owning view over the instance
    if (ExtensionHelper::LoadExtension(db_handle, "parquet") != ExtensionLoadResult::LOADED_EXTENSION) {
        return;
    }
    auto entry = loader.TryGetTableFunction("parquet_scan");
    if (!entry) {
        return;
    }
    auto& catalog_entry = entry->Cast<TableFunctionCatalogEntry>();
    const auto& original_set = catalog_entry.functions;

    // FunctionSet holds immutable functions — build a fresh set with modified copies
    TableFunctionSet new_set(spec.name);
    for (const auto& fn : original_set.functions) {
        TableFunction copy(*fn);
        // parquet_scan signatures end with **kwargs — insert our keywords before it
        auto& signature = copy.GetSignature();
        vector<FunctionParameter> params;
        params.reserve(signature.GetParameterCount() + spec.keywords.size());
        for (idx_t i = 0; i < signature.GetParameterCount(); i++) {
            auto& param = signature.GetParameter(i);
            if (param.GetKind() == FunctionParameterKind::VAR_KEYWORD) {
                for (const auto& kw : spec.keywords) {
                    params.emplace_back(kw.c_str(), LogicalType::VARCHAR, Value(), FunctionParameterKind::KEYWORD_ONLY);
                }
            }
            params.push_back(std::move(param));
        }
        auto return_type = signature.GetReturnType();
        signature = FunctionSignature(std::move(params), std::move(return_type));
        copy.get_multi_file_reader = create_reader;
        // plan transport of the cloned function is not ours to serialize
        copy.serialize = nullptr;
        copy.deserialize = nullptr;
        copy.statistics = nullptr;
        // the parquet_scan wrapper implements these by casting every open
        // reader to TableFunctionFileReader — ours is not one (release builds
        // do not check the cast -> SIGBUS when a LIMIT finalizes the scan with
        // a file still open)
        copy.get_metrics = nullptr;
        copy.get_partition_stats = nullptr;
        copy.SetName(spec.name);
        new_set.AddFunction(std::move(copy));
    }
    loader.RegisterFunction(std::move(new_set));
}

}  // namespace duckdb
