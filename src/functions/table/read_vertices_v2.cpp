#include "functions/table/read_vertices_v2.hpp"

#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

#include "utils/func.hpp"
#include "utils/type_info.hpp"

#include <algorithm>

namespace duckdb {

//-------------------------------------------------------------------
// GraphArVertexScanInfo
//-------------------------------------------------------------------

shared_ptr<ReadVerticesV2::GraphArVertexScanInfo> ReadVerticesV2::GraphArVertexScanInfo::Load(
    const GraphArScanState &state) {
    auto maybe_graph_info = graphar::GraphInfo::Load(state.gar_path);
    if (maybe_graph_info.has_error()) {
        throw IOException("Failed to load graph info from path: %s", state.gar_path);
    }
    auto graph_info = maybe_graph_info.value();

    auto vertex_info = graph_info->GetVertexInfo(state.vertex_type);
    if (!vertex_info) {
        throw BinderException("No vertices of type '%s' in graph '%s'", state.vertex_type, state.gar_path);
    }

    auto result = make_shared_ptr<GraphArVertexScanInfo>();
    result->graph_info = graph_info;
    result->vertex_info = vertex_info;

    // scenario A: first property group (must be parquet, must hold _graphArVertexIndex)
    const auto &pgs = vertex_info->GetPropertyGroups();
    if (pgs.empty()) {
        throw BinderException("Vertex type '%s' has no property groups", state.vertex_type);
    }
    auto &pg = pgs[0];
    if (pg->GetFileType() != graphar::FileType::PARQUET) {
        throw BinderException("read_vertices_v2 supports parquet property groups only");
    }

    result->property_group = pg;
    result->chunk_size = vertex_info->GetChunkSize();

    // exact vertex count from the GraphAr counter file (cached helper), then
    // chunk paths via GetFilePath — pure path computation, no probing
    result->vertex_count = static_cast<idx_t>(GetCountClass::GetCount(vertex_info, graph_info->GetPrefix()));
    const auto chunk_count = (result->vertex_count + result->chunk_size - 1) / result->chunk_size;
    const auto &prefix = graph_info->GetPrefix();
    for (idx_t i = 0; i < chunk_count; i++) {
        auto maybe_path = vertex_info->GetFilePath(pg, i);
        if (maybe_path.has_error()) {
            throw IOException("Failed to get chunk path %lld: %s", i, maybe_path.error().message().c_str());
        }
        result->chunk_files.push_back(OpenFileInfo(prefix.empty() ? maybe_path.value()
                                                                  : prefix + "/" + maybe_path.value()));
    }

    // NOTE: the row id column (_graphArVertexIndex) is expected in the first
    // property group once the data generation produces it; current datasets
    // do not have it yet, so this is not enforced.
    return result;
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
    return state->EnsureResolved()->chunk_files;
}

FileExpandResult ReadVerticesV2::GraphArVerticesFileList::GetExpandResult() const {
    return state->EnsureResolved()->chunk_files.size() > 1 ? FileExpandResult::MULTIPLE_FILES
                                                           : FileExpandResult::SINGLE_FILE;
}

idx_t ReadVerticesV2::GraphArVerticesFileList::GetTotalFileCount() const {
    return state->EnsureResolved()->chunk_files.size();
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
    return i < info.chunk_files.size() ? info.chunk_files[i] : OpenFileInfo();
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

    vector<string> prop_names;
    for (const auto &prop : info->property_group->GetProperties()) {
        prop_names.push_back(prop.name);
        return_types.push_back(GraphArFunctions::graphArT2duckT(prop.type->ToTypeName()));
    }
    // _graphArVertexIndex is physically present in the group's parquet files
    // but not declared in the YAML properties — expose it as the row id column
    prop_names.push_back("_graphArVertexIndex");
    return_types.push_back(LogicalType::BIGINT);
    names = StringsToIdentifiers(prop_names);
    // match file-local columns by name (chunk files of one group share the schema)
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

unique_ptr<MultiFileReader> ReadVerticesV2::GraphArVerticesMultiFileReader::Copy() const {
    auto copy = make_uniq<GraphArVerticesMultiFileReader>();
    copy->state = state;
    return unique_ptr<MultiFileReader>(copy.release());
}

unique_ptr<MultiFileReader> ReadVerticesV2::GraphArVerticesMultiFileReader::CreateInstance(const BoundTableFunction &) {
    return make_uniq<GraphArVerticesMultiFileReader>();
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
