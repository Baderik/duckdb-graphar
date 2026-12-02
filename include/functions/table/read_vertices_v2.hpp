//===----------------------------------------------------------------------===//
// read_vertices_v2 — iceberg-style vertex reader, fully DuckDB-native.
//
// read_vertices_v2 = parquet_scan machinery + GraphArMultiFileReader injected
// via get_multi_file_reader (same pattern as duckdb-iceberg's iceberg_scan).
//
// No Arrow, no graphar C++ API in the scan path:
//   * metadata: minimal YAML parser (graph.yaml / vertex.yaml)
//   * chunk paths / vertex counter: manual (GraphAr path convention)
//   * data: per-chunk `SELECT ... FROM read_parquet('<path>')` streamed
//     through a Connection onto the same DuckDB instance
//
// One "file" = one vertex chunk = k property-group parquet files, zipped
// column-wise inside Scan() by row position (i-th row of each file = one
// vertex). The framework only ever sees whole rows.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_result.hpp"

#include <atomic>
#include <utility>
#include <vector>

namespace duckdb {

class ReadVerticesV2 {
public:
    //! Shared between the reader and the file list: CreateFileList runs
    //! BEFORE ParseOption, so resolution must be lazy (iceberg does the same
    //! — IcebergMultiFileList::Bind resolves metadata on first use).
    struct GraphArVertexScanInfo;
    struct GraphArScanState {
        string gar_path;
        string vertex_type;
        shared_ptr<GraphArVertexScanInfo> resolved;

        shared_ptr<GraphArVertexScanInfo> EnsureResolved();
    };

    struct GarProperty {
        string name;
        string type_name; // graphar data_type string, e.g. "int32"
    };
    struct GarPropertyGroup {
        string prefix;
        vector<GarProperty> props;
    };

    //! Resolved vertex metadata — computed once.
    struct GraphArVertexScanInfo {
        string graph_dir;   // directory holding the graph.yaml
        string vertex_prefix; // e.g. "vertex/Person/" (with trailing slash)
        string vertex_type;
        idx_t chunk_size = 0;
        idx_t vertex_count = 0;
        vector<GarPropertyGroup> groups;

        //! chunk path for group g, chunk i (GraphAr convention:
        //! {vertex_prefix}/{pg_prefix}/chunk{i}, relative to graph_dir)
        string GetChunkPath(idx_t group_idx, idx_t chunk_idx) const;

        static shared_ptr<GraphArVertexScanInfo> Load(const GraphArScanState &state);
    };

    //! Composite single-"file" reader: one vertex chunk = k property-group
    //! files zipped column-wise inside Scan(). The framework only ever sees
    //! whole rows, so its one-file=whole-rows assumption holds.
    class GraphArVertexFileReader : public BaseFileReader {
    public:
        GraphArVertexFileReader(const OpenFileInfo &file, idx_t file_list_idx,
                                shared_ptr<GraphArVertexScanInfo> info_p);

        bool TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
                               LocalTableFunctionState &lstate) override;
        AsyncResult Scan(ClientContext &context, GlobalTableFunctionState &global_state,
                         LocalTableFunctionState &local_state, DataChunk &chunk) override;
        double GetProgressInFile(ClientContext &context) override;
        string GetReaderType() const override;
        void AddVirtualColumn(column_t virtual_column_id) override;

    private:
        void OpenChunk(ClientContext &context);
        void EnsureRows(ClientContext &context, idx_t group_idx, idx_t n);

        shared_ptr<GraphArVertexScanInfo> info;
        //! All mutable scan state. FinishFile() (called by the framework when a
        //! later claimant is rejected) must NOT touch this: the claiming thread
        //! keeps scanning the file until it reports exhaustion. The session is
        //! released by the scanning thread itself in Scan().
        struct ScanSession {
            //! streaming query result per property group
            struct GroupStream {
                unique_ptr<QueryResult> result;
                unique_ptr<DataChunk> current;
                idx_t consumed = 0;
            };
            unique_ptr<Connection> con;
            vector<GroupStream> streams;
            idx_t offset = 0;
            idx_t rows_total = 0;
        };
        shared_ptr<ScanSession> session;
        //! per group: flatten positions of the columns in SELECT order
        vector<vector<idx_t>> group_query_columns;
        //! flattened column -> (group index); sized to the BASE columns only —
        //! the framework appends virtual columns (file_row_number etc.) to
        //! reader.columns after construction, positions >= column_source.size()
        //! are virtual
        vector<idx_t> column_source;
        //! local ids of requested virtual columns (file_row_number / filename),
        //! in append order (virtual column i lives at column_source.size() + i)
        vector<column_t> virtual_column_ids;
        //! one claimant per chunk — the whole file is scanned by a single thread
        std::atomic<bool> claimed {false};
        std::atomic<bool> exhausted {false};
    };

    //! Virtual file list: file #i = vertex chunk #i
    class GraphArVerticesFileList : public MultiFileList {
    public:
        explicit GraphArVerticesFileList(shared_ptr<GraphArScanState> state_p);

        vector<OpenFileInfo> GetAllFiles() const override;
        FileExpandResult GetExpandResult() const override;
        idx_t GetTotalFileCount() const override;
        unique_ptr<NodeStatistics> GetCardinality(ClientContext &context) const override;
        unique_ptr<MultiFileList> Copy() const override;

    protected:
        bool FileIsAvailable(idx_t i) const override;
        OpenFileInfo GetFile(idx_t i) const override;

    public:
        shared_ptr<GraphArScanState> state;
    };

    //! Injected into the cloned parquet_scan via get_multi_file_reader
    class GraphArVerticesMultiFileReader : public MultiFileReader {
    public:
        //! Hand out the (lazily resolved) chunk list
        shared_ptr<MultiFileList> CreateFileList(ClientContext &context, const vector<string> &paths,
                                                 const FileGlobInput &glob_input) override;

        //! Schema comes from the GraphAr YAML, NOT from a parquet footer
        bool Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
                  vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;

        //! intercept the "type" named parameter (iceberg: ParseOption for snapshot options)
        bool ParseOption(const Identifier &key, const Value &val, MultiFileOptions &options,
                         ClientContext &context) override;

        void BindOptions(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
                         vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;

        //! per-file init: FinalizeBind + CreateMapping against the composite reader
        ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
                                              const vector<MultiFileColumnDefinition> &global_columns,
                                              const vector<ColumnIndex> &global_column_ids,
                                              optional_ptr<TableFilterSet> table_filters, ClientContext &context,
                                              MultiFileGlobalState &gstate) override;

        //! hand out the composite reader instead of a parquet reader
        shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
                                                const OpenFileInfo &file, idx_t file_idx,
                                                const MultiFileBindData &bind_data) override;
        shared_ptr<BaseFileReader> CreateReader(ClientContext &context, const OpenFileInfo &file,
                                                BaseFileReaderOptions &options, const MultiFileOptions &file_options,
                                                MultiFileReaderInterface &interface) override;

        unique_ptr<MultiFileReader> Copy() const override;

        static unique_ptr<MultiFileReader> CreateInstance(const BoundTableFunction &table);

    private:
        shared_ptr<GraphArScanState> state;
    };

    //! Clone parquet_scan and inject the reader; registers "read_vertices_v2"
    static void Register(ExtensionLoader &loader);

    static constexpr const char *FUNCTION_NAME = "read_vertices_v2";
};

} // namespace duckdb
