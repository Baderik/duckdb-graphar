//===----------------------------------------------------------------------===//
// read_vertices_v2 — iceberg-style vertex reader.
//
// read_vertices_v2 = parquet_scan machinery + GraphArMultiFileReader injected
// via get_multi_file_reader (same pattern as duckdb-iceberg's iceberg_scan).
//
// The "file list" is NOT a glob: file #i = vertex chunk #i of the FIRST
// property group (which holds _graphArVertexIndex, so the row id comes from
// a physical column — no virtual column machinery needed).
//
// Skeleton scope (scenario A): one property group per scan. The schema is
// taken from the GraphAr YAML (first property group), not from a parquet
// footer. Multi-group zip is the next step (composite BaseFileReader).
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <graphar/graph_info.h>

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

    //! Resolved vertex metadata — computed once, zero I/O.
    struct GraphArVertexScanInfo {
        std::shared_ptr<graphar::GraphInfo> graph_info;
        std::shared_ptr<graphar::VertexInfo> vertex_info;
        //! First property group — the one scanned in scenario A
        std::shared_ptr<graphar::PropertyGroup> property_group;
        //! chunk files of the property group, resolved via GetFilePath
        vector<OpenFileInfo> chunk_files;
        idx_t chunk_size = 0;
        idx_t vertex_count = 0;

        static shared_ptr<GraphArVertexScanInfo> Load(const GraphArScanState &state);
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
