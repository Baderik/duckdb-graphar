//===----------------------------------------------------------------------===//
// GraphAr multi-file scan core — shared by read_vertices_v2 / read_edges_v2.
//
// A GraphAr entity (vertex type, edge type) is resolved into a GraphArLayout:
// a list of composite "files", each made of k parquet files (one per column
// group) holding the same rows in the same order. The scan is parquet_scan's
// multi-file machinery with our MultiFileReader injected via
// get_multi_file_reader (same pattern as duckdb-iceberg's iceberg_scan).
//
// Each composite file is read by GraphArCompositeFileReader: one DuckDB
// ParquetReader per projected group, zipped column-wise by row position.
// The framework only ever sees whole rows.
//
// The list of composite files is GraphArFileList. Vertex layouts are listed
// up front (their chunk count is one counter); edge layouts are listed vertex
// part by vertex part while the scan runs (GraphArEdgeParts). A filter that
// names vertices on a GraphAr index column (=, IN, OR of equalities) narrows
// the list to the files that can hold their rows, for vertices and edges alike.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <atomic>
#include <functional>
#include <mutex>
#include <utility>
#include <vector>

namespace duckdb {

//-------------------------------------------------------------------
// Minimal YAML subset reader for GraphAr info files
//-------------------------------------------------------------------
namespace graphar_yaml {

struct YLine {
    int indent = 0;
    string key;
    string val; // empty when the line opens a nested block
};

struct GarProperty {
    string name;
    string type_name; // graphar data_type string, e.g. "int32"
};

struct GarPropertyGroup {
    string prefix;
    string file_type;
    vector<GarProperty> props;
};

vector<YLine> ParseLines(const string &text);
optional_idx FindKey(const vector<YLine> &lines, const string &key, idx_t from = 0);
//! value of a top-level (indent 0) key, empty if absent
string TopLevelValue(const vector<YLine> &lines, const string &key);
//! all property groups of the "property_groups:" block starting at pg_line
vector<GarPropertyGroup> ParsePropertyGroups(const vector<YLine> &lines, idx_t pg_line);
//! list scalars directly under a top-level list key ("vertices:", "edges:")
vector<string> TopLevelList(const vector<YLine> &lines, const string &key);

//! read through the instance's FileSystem, so s3:// etc. work like local paths
string ReadTextFile(FileSystem &fs, const string &path, const char *what);
//! like ReadTextFile, but false instead of a throw when the file can't be opened
bool TryReadTextFile(FileSystem &fs, const string &path, string &out, string *error);
//! GraphAr counter files: raw little-endian int64 (or text, for hand-made data)
idx_t ReadCountFile(FileSystem &fs, const string &path, const char *what);
//! join path segments with exactly one '/' between them
string JoinPath(const string &a, const string &b);
//! directory of a file path ("" when it has none)
string DirName(const string &path);

} // namespace graphar_yaml

//-------------------------------------------------------------------
// Resolved layout
//-------------------------------------------------------------------
class GraphArEdgeParts;

//! Where the chunk files of one adjacency list of an edge type are, and how
//! they are cut
struct GraphArEdgeLocation {
    //! holds vertex_count, edge_count{i} and - for an ordered list - offset/chunk{i}
    string adj_dir;
    //! directory of the chunk files of every group
    vector<string> group_dirs;
    //! rows per edge chunk file
    idx_t chunk_size = 0;
    //! vertices per vertex part, on the side the list is aligned by
    idx_t vertex_chunk_size = 0;
    //! the edges are grouped by the chunks of their destination vertex
    bool aligned_by_dst = false;
    //! an ordered list has an offset file per part: where the edges of every
    //! vertex start inside the part
    bool ordered = false;
};

struct GraphArLayout {
    //! one composite file: the parquet files of all groups for the same rows
    struct File {
        //! one parquet path per group; the first is what the file is known as
        vector<string> group_paths;
        idx_t rows = 0;
        //! base of the computed index column, if the layout has one
        idx_t index_base = 0;
    };
    struct Column {
        string name;
        LogicalType type;
        //! group the column is read from; INVALID_INDEX = computed global row
        //! index (file.index_base + row within the file)
        idx_t group;
    };

    ~GraphArLayout();

    //! lists one more composite file
    void AddFile(File file);
    //! copies the description of the composite file known as `path`
    File GetFile(const string &path) const;
    //! number of composite files listed so far
    idx_t FileCount() const;
    //! path the file listed i-th is known as
    string GetFileName(idx_t file_idx) const;
    //! row count of the whole layout, for the optimizer: exact or extrapolated
    //! from the parts listed when the count was asked for
    void SetRowCount(idx_t rows, bool exact);

    //! flattened schema, in scan order
    vector<Column> columns;
    idx_t group_count = 0;
    //! vertex layouts: vertices per chunk file; file i holds the vertices
    //! [i * vertex_chunk_size, (i + 1) * vertex_chunk_size)
    idx_t vertex_chunk_size = 0;
    //! Edge layouts list their files vertex part by vertex part: `parts` lists
    //! the first adjacency list of `edge_lists`. Null for vertex layouts, whose
    //! files Load lists up front.
    unique_ptr<GraphArEdgeParts> parts;
    //! the parquet adjacency lists of the edge type, the one `parts` lists first
    vector<GraphArEdgeLocation> edge_lists;
    idx_t total_rows = 0;
    bool has_exact_row_count = false;

private:
    //! listed while file lists expand and scans look their files up
    mutable mutex files_lock;
    //! listed files, by the path of their first group
    unordered_map<string, File> files;
    //! the paths of the listed files, in listing order
    vector<string> file_names;
};

//-------------------------------------------------------------------
// Listing of an edge layout, vertex part by vertex part
//-------------------------------------------------------------------
//! How many edge chunk files a vertex part holds is only known once its
//! edge_count{i} counter is read. The parts are therefore listed on demand, a
//! window of them at a time and in parallel: every counter is a request pair on
//! object storage, so reading them all up front costs a round trip per vertex
//! part of the graph, whatever the query ends up reading.
//! A resolver lists every part, or - for a scan whose filter names vertices on
//! the side the adjacency list is aligned by - only the parts of those vertices
//! and, for an ordered list, the chunks holding their edges.
class GraphArEdgeParts {
public:
    //! a range of edge chunk files of a vertex part, both ends included
    using ChunkRange = std::pair<idx_t, idx_t>;
    //! a range of vertex ids, first and last included
    using VertexRange = std::pair<int64_t, int64_t>;

    //! vertex parts whose counters are read in one round: the
    //! graphar_edge_part_window setting
    static constexpr idx_t DEFAULT_WINDOW = 32;
    //! the files of a window are read in parallel, at most this many at a time
    static constexpr idx_t MAX_THREADS = 64;

    //! Reads the vertex count of `location`'s side - one request, unless it is
    //! given
    GraphArEdgeParts(ClientContext &context, GraphArLayout &layout, GraphArEdgeLocation location, idx_t window,
                     optional<idx_t> known_vertex_count = nullopt);

    //! The window to list with: the graphar_edge_part_window setting
    static idx_t ConfiguredWindow(ClientContext &context);

    const GraphArEdgeLocation &Location() const { return location; }
    idx_t VertexCount() const { return vertex_count; }
    idx_t Window() const { return window; }

    //! Lists the next window of vertex parts; false once every part the
    //! resolver lists is listed
    bool ListNextWindow();
    //! parts whose counters were read so far
    idx_t ListedParts() const;
    //! composite files listed so far
    idx_t FileCount() const;
    //! path the file listed i-th is known as
    string GetFileName(idx_t file_idx) const;
    //! rows of the files listed so far
    idx_t ListedRows() const;

    //! Determines the row count of the layout from the first window: all of it
    //! when that covers the graph, an extrapolation when it does not. GraphAr
    //! has a counter per vertex part, none for the whole edge type; the first
    //! window is one every scan of the whole list reads anyway. Runs once.
    void ResolveRowCount();
    //! From now on lists only the chunks that can hold the edges of the
    //! vertices `vids`, on the side the list is aligned by; ids outside the
    //! vertex count have no edges. The listing starts over: what the resolver
    //! listed before stays listed in the layout, it just does not refer to it.
    void RestrictToVertices(const vector<int64_t> &vids);

private:
    //! what was listed and what is to be, guarded by `lock`: the resolver Load
    //! creates is shared by every copy of the scan's file list
    struct State {
        idx_t listed_parts = 0;
        //! edges in the parts listed so far
        idx_t listed_edges = 0;
        vector<string> file_names;
        //! the vertex parts left to list when restricted, and the vertices
        //! wanted in each of them
        bool restricted = false;
        vector<idx_t> wanted_parts;
        vector<vector<VertexRange>> wanted_ranges;
        idx_t next_wanted = 0;
    };

    //! lists the next window; the lock is held
    bool ListWindow(State &state);
    //! lists the chunk files of a part: all of them, or only `chunks`
    void AddPartFiles(State &state, idx_t part, idx_t edge_count,
                      const std::optional<vector<ChunkRange>> &chunks);
    //! the chunks of `part` holding the edges of `ranges`; nullopt when the
    //! offsets cannot tell, then the part is read whole
    std::optional<vector<ChunkRange>> ChunksOfVertices(idx_t part, idx_t edge_count, const vector<VertexRange> &ranges,
                                                        const vector<int64_t> &offsets) const;
    idx_t ReadVertexCount() const;
    string CounterPath(idx_t part) const;
    string OffsetPath(idx_t part) const;

    ClientContext &context;
    FileSystem &fs;
    GraphArLayout &layout;
    const GraphArEdgeLocation location;
    const idx_t window;
    const idx_t vertex_count;
    const idx_t part_count;

    mutable mutex lock;
    State state;
    std::once_flag row_count_once;
};

struct GraphArScanState;

//! What distinguishes one GraphAr scan function from another
struct GraphArFunctionSpec {
    const char *name;
    //! keyword parameters intercepted by our MultiFileReader (e.g. "type")
    vector<string> keywords;
    shared_ptr<GraphArLayout> (*load)(GraphArScanState &state);
};

//! Shared between the MultiFileReader and the file list: CreateFileList runs
//! BEFORE ParseOption, so resolution must be lazy (iceberg does the same).
struct GraphArScanState {
    const GraphArFunctionSpec *spec = nullptr;
    string gar_path;
    case_insensitive_map_t<string> options;
    //! captured in CreateFileList — resolution reads info files through the
    //! instance's FileSystem (s3 support comes from loaded httpfs/aws)
    optional_ptr<ClientContext> context;
    shared_ptr<GraphArLayout> resolved;

    shared_ptr<GraphArLayout> EnsureResolved();
    const string &GetOption(const string &key) const;
};

//-------------------------------------------------------------------
// Composite reader: one composite file = k group parquet files, zipped
//-------------------------------------------------------------------
class GraphArCompositeFileReader : public BaseFileReader {
public:
    GraphArCompositeFileReader(const OpenFileInfo &file, shared_ptr<GraphArLayout> layout_p);

    bool TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
                           LocalTableFunctionState &lstate) override;
    AsyncResult Scan(ClientContext &context, GlobalTableFunctionState &global_state,
                     LocalTableFunctionState &local_state, DataChunk &chunk) override;
    double GetProgressInFile(ClientContext &context) override;
    string GetReaderType() const override;
    void AddVirtualColumn(column_t virtual_column_id) override;

private:
    //! All mutable scan state. FinishFile() (called by the framework when a
    //! later claimant is rejected) must NOT touch this: the claiming thread
    //! keeps scanning the file until it reports exhaustion. The session is
    //! released by the scanning thread itself in Scan().
    struct ScanSession {
        //! one group parquet file, read by its own ParquetReader with private
        //! scan states (typed as their bases here so the parquet headers stay
        //! out of this header)
        struct GroupStream {
            shared_ptr<BaseFileReader> reader;
            unique_ptr<GlobalTableFunctionState> gstate;
            unique_ptr<LocalTableFunctionState> lstate;
            //! last decoded batch and how many of its rows were emitted
            unique_ptr<DataChunk> buffer; // DataChunk is not movable
            idx_t consumed = 0;
            bool has_row_group = false;
        };
        vector<GroupStream> streams;
        idx_t offset = 0;
        idx_t rows_total = 0;
        //! base of the computed index column of the file being scanned
        idx_t index_base = 0;
        //! the group files are on object storage: their I/O runs alongside each other
        bool parallel_groups = false;
    };

    void OpenSession(ClientContext &context);
    //! runs work(g) for every group in `groups`: alongside each other when the
    //! files are on object storage, one round trip instead of one per group
    void ForEachGroup(ScanSession &ss, const vector<idx_t> &groups, const std::function<void(idx_t)> &work);
    //! decode the next non-empty batch of a group into its buffer
    void FetchBatch(ClientContext &context, ScanSession::GroupStream &st, idx_t group_idx);

    //! threads at most that read the group files of one composite file
    static constexpr idx_t GROUP_IO_THREADS = 8;

    //! the file's description is looked up by its name and copied into the
    //! session when the file is opened: the layout keeps growing while the scan runs
    shared_ptr<GraphArLayout> layout;
    shared_ptr<ScanSession> session;
    //! the groups with projected columns, the only ones read; empty until the
    //! file is opened
    vector<idx_t> active_groups;
    //! flatten position -> position in its group's reader output
    vector<idx_t> column_query_pos;
    //! the groups the Scan in progress reads a batch for (kept for its threads)
    vector<idx_t> fetch_groups;
    //! flattened column -> group; sized to the BASE columns only — the
    //! framework appends virtual columns (file_row_number etc.) to `columns`
    //! after construction, positions >= column_source.size() are virtual
    vector<idx_t> column_source;
    //! local ids of requested virtual columns, in append order
    vector<column_t> virtual_column_ids;
    //! one claimant per composite file — scanned by a single thread
    std::atomic<bool> claimed {false};
    std::atomic<bool> exhausted {false};
};

//-------------------------------------------------------------------
// Lazily expanded file list: file #i = composite file #i of the layout
//-------------------------------------------------------------------
class GraphArFileList : public LazyMultiFileList {
public:
    explicit GraphArFileList(shared_ptr<GraphArScanState> state_p);

    //! The multi-file framework asks for the total once per scan, when the scan
    //! is initialized, and hands the number only to TableFunctionFileReader -
    //! which a GraphAr scan does not read through. Listing every vertex part of
    //! an edge layout to answer it would read every edge counter of the graph
    //! up front, so this reports the files listed so far. GetFileCount() and
    //! GetAllFiles() keep their contract: the former expands as far as asked,
    //! the latter lists everything.
    idx_t GetTotalFileCount() const override;
    unique_ptr<NodeStatistics> GetCardinality(ClientContext &context) const override;
    unique_ptr<MultiFileList> Copy() const override;

    //! An edge layout: from now on lists only the chunks that can hold the
    //! edges of the vertices `vids` in the adjacency list `location` - the one
    //! aligned by the side the scan's filter names vertices of. A vertex id that
    //! a whole graph is scanned for costs a full read instead. The chunks come
    //! from a resolver of this list's own; copies of the list share it.
    void RestrictToVertices(ClientContext &context, const GraphArEdgeLocation &location,
                            const vector<int64_t> &vids);
    //! A vertex layout: from now on lists only the chunk files holding the
    //! vertices `vids`
    void RestrictToChunks(const vector<int64_t> &vids, idx_t vertex_chunk_size);
    //! Lists the whole layout again: for a scan whose filters name no vertices
    void ClearRestriction();

protected:
    //! lists the next composite file; false once every file to list is listed
    bool ExpandNextPath() const override;

public:
    shared_ptr<GraphArScanState> state;

private:
    //! the resolver an edge layout lists with; null for a vertex layout
    GraphArEdgeParts *Parts() const;
    idx_t ListedFileCount() const;
    string ListedFileName(idx_t file_idx) const;
    //! makes the list start over; the lock is held - restrictions are set
    //! before the list is scanned
    void Restart();

    //! the resolver of a restriction on edges; copies of the list share it
    shared_ptr<GraphArEdgeParts> restricted_parts;
    //! the chunk files a restriction on vertices lists
    unordered_set<idx_t> wanted_chunks;
    //! number of listed files that are in expanded_files
    mutable idx_t expanded_listed_files = 0;
};

//-------------------------------------------------------------------
// MultiFileReader injected into the cloned parquet_scan
//-------------------------------------------------------------------
class GraphArMultiFileReader : public MultiFileReader {
public:
    explicit GraphArMultiFileReader(const GraphArFunctionSpec &spec_p);

    shared_ptr<MultiFileList> CreateFileList(ClientContext &context, const vector<string> &paths,
                                             const FileGlobInput &glob_input) override;
    //! schema comes from the GraphAr YAML, NOT from a parquet footer
    bool Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
              vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;
    bool ParseOption(const Identifier &key, const Value &val, MultiFileOptions &options,
                     ClientContext &context) override;
    void BindOptions(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
                     vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;
    //! A filter naming vertices (id =, IN, OR of equalities) narrows the file
    //! list to the files that can hold their rows. The filters themselves stay
    //! with the scan, which applies them to the rows.
    unique_ptr<MultiFileList> ComplexFilterPushdown(ClientContext &context, MultiFileList &files,
                                                    const MultiFileOptions &options, MultiFilePushdownInfo &info,
                                                    vector<unique_ptr<Expression>> &filters) override;
    ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
                                          const vector<MultiFileColumnDefinition> &global_columns,
                                          const vector<ColumnIndex> &global_column_ids,
                                          optional_ptr<TableFilterSet> table_filters, ClientContext &context,
                                          MultiFileGlobalState &gstate) override;
    shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
                                            const OpenFileInfo &file, idx_t file_idx,
                                            const MultiFileBindData &bind_data) override;
    shared_ptr<BaseFileReader> CreateReader(ClientContext &context, const OpenFileInfo &file,
                                            BaseFileReaderOptions &options, const MultiFileOptions &file_options,
                                            MultiFileReaderInterface &interface) override;
    unique_ptr<MultiFileReader> Copy() const override;

private:
    const GraphArFunctionSpec &spec;
    shared_ptr<GraphArScanState> state;
};

//! Clone parquet_scan, add spec.keywords, inject the reader factory and
//! register it under spec.name
void RegisterGraphArScan(ExtensionLoader &loader, const GraphArFunctionSpec &spec,
                         table_function_get_multi_file_reader_t create_reader);

} // namespace duckdb
