#include "functions/table/graphar_multi_file.hpp"

#include <duckdb.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>

// Everything lives in a namespace of its own, with the duckdb names it uses
// imported by using-declarations: the other files of this unity build have
// "using namespace graphar" at file scope, and graphar has a FileSystem and a
// string of its own.
namespace graphar_edge_parts_test {

using Catch::Matchers::ContainsSubstring;
using duckdb::Connection;
using duckdb::DuckDB;
using duckdb::GraphArEdgeLocation;
using duckdb::GraphArEdgeParts;
using duckdb::GraphArLayout;
using duckdb::InternalException;
using duckdb::idx_t;
using duckdb::make_shared_ptr;
using duckdb::make_uniq;
using duckdb::shared_ptr;
using duckdb::string;
using duckdb::unique_ptr;
using duckdb::vector;
using std::nullopt;
using std::optional;
using std::pair;

//! A directory of the temp dir, removed with the object
class TempDir {
public:
	explicit TempDir(const char *name) {
		static std::atomic<idx_t> instance {0};
		path = (std::filesystem::temp_directory_path() / (name + std::to_string(instance.fetch_add(1))))
		           .string();
		std::filesystem::create_directories(path);
	}
	~TempDir() {
		std::filesystem::remove_all(path);
	}
	//! writes a GraphAr counter: raw little-endian int64
	void WriteCounter(const string &file, idx_t value) const {
		std::filesystem::create_directories(file.substr(0, file.find_last_of('/')));
		std::ofstream out(file, std::ios::binary);
		const int64_t raw = static_cast<int64_t>(value);
		out.write(reinterpret_cast<const char *>(&raw), sizeof(raw));
	}
	//! writes a parquet file with the single column `_graphArOffset`
	void WriteOffsets(Connection &con, const string &file, const vector<idx_t> &offsets) const {
		std::filesystem::create_directories(file.substr(0, file.find_last_of('/')));
		// VALUES, not a list literal: the unit tests run without the core_functions extension
		string values;
		for (const auto offset : offsets) {
			values += string(values.empty() ? "" : ",") + "(" + std::to_string(offset) + "::BIGINT)";
		}
		const auto result =
		    con.Query("COPY (SELECT * FROM (VALUES " + values + ") offsets(_graphArOffset)) TO '" + file +
		              "' (FORMAT parquet)");
		INFO(result->GetError());
		REQUIRE_FALSE(result->HasError());
	}

	string path;
};

//! The edge counters of one adjacency list: vertex_count, and edge_count{i} for
//! every part that has one
class CounterDir : public TempDir {
public:
	CounterDir(idx_t vertices_per_part_p, const vector<optional<idx_t>> &edges_per_part)
	    : TempDir("graphar_edge_counters"), vertices_per_part(vertices_per_part_p),
	      part_count(edges_per_part.size()) {
		WriteCounter(path + "/vertex_count", part_count * vertices_per_part);
		for (idx_t part = 0; part < edges_per_part.size(); part++) {
			if (edges_per_part[part]) {
				WriteCounter(path + "/edge_count" + std::to_string(part), *edges_per_part[part]);
			}
		}
	}
	//! where the resolver under test lists: two groups, the adjacency list and one property group
	GraphArEdgeLocation Location(idx_t edge_chunk_size, bool ordered = false) const {
		return {path, {path + "/adj_list", path + "/weight"}, edge_chunk_size, vertices_per_part, false, ordered};
	}
	//! the offsets of the vertices of `part`: the edges of each vertex start
	//! where the edges of the vertex in front of it end
	void WriteOffsets(Connection &con, idx_t part, const vector<idx_t> &edges_per_vertex) {
		idx_t total = 0;
		vector<idx_t> offsets;
		for (const auto edges : edges_per_vertex) {
			offsets.push_back(total);
			total += edges;
		}
		offsets.push_back(total);
		TempDir::WriteOffsets(con, path + "/offset/chunk" + std::to_string(part), offsets);
	}

	const idx_t vertices_per_part;
	const idx_t part_count;
};

//! An edge layout whose files a resolver lists from the counters of `dir`
class PartListenedLayout {
public:
	PartListenedLayout(CounterDir &dir, idx_t edge_chunk_size, idx_t window = GraphArEdgeParts::DEFAULT_WINDOW,
	                   bool ordered = false)
	    : layout(make_shared_ptr<GraphArLayout>()) {
		layout->group_count = 2;
		parts = make_uniq<GraphArEdgeParts>(*con.context, *layout, dir.Location(edge_chunk_size, ordered), window);
	}
	idx_t ListedRows() {
		idx_t rows = 0;
		for (idx_t i = 0; i < parts->FileCount(); i++) {
			rows += layout->GetFile(parts->GetFileName(i)).rows;
		}
		return rows;
	}
	//! "part0/chunk1,part2/chunk0": the listed files
	string ListedFiles() {
		vector<string> names;
		for (idx_t i = 0; i < parts->FileCount(); i++) {
			const auto name = parts->GetFileName(i);
			names.push_back(name.substr(name.find_last_of('/', name.find_last_of('/') - 1) + 1));
		}
		return duckdb::StringUtil::Join(names, ",");
	}

	DuckDB db;
	Connection con {db};
	shared_ptr<GraphArLayout> layout;
	unique_ptr<GraphArEdgeParts> parts;
};

//! A GraphAr edge type in the temp dir, laid out from a table `edges` of the
//! connection that builds it: Person knows Person, 10 vertices per part on both
//! sides, one property `w`. Part i holds the vertices [10i, 10i + 10). Vertex v
//! has v % 4 edges, its k-th one going to (v * 7 + k * 3 + 1) % vertices.
class EdgeGraph : public TempDir {
public:
	//! an adjacency list: aligned by the destination side, ordered or not
	struct List {
		bool by_dst = false;
		bool ordered = true;
		//! GraphAr's directory name of the list
		string Prefix() const {
			return string(ordered ? "ordered_by_" : "unordered_by_") + (by_dst ? "dest/" : "source/");
		}
	};
	//! what is written besides the info files and vertex_count
	enum class Files { COUNTERS, OFFSETS, ALL };

	EdgeGraph(Connection &con, idx_t parts_p, idx_t edge_chunk_size_p, const vector<List> &lists_p, Files files)
	    : TempDir("graphar_edge_graph"), parts(parts_p), edge_chunk_size(edge_chunk_size_p), lists(lists_p) {
		// the edges
		string values;
		for (idx_t v = 0; v < parts * 10; v++) {
			for (idx_t k = 0; k < v % 4; k++) {
				const auto dst = (v * 7 + k * 3 + 1) % (parts * 10);
				values += string(values.empty() ? "" : ",") + "(" + std::to_string(v) + "," + std::to_string(dst) + "," +
				           std::to_string(v * 100 + k) + ")";
				edges.emplace_back(v, dst);
			}
		}
		REQUIRE_FALSE(con.Query("CREATE OR REPLACE TEMP TABLE edges(src BIGINT, dst BIGINT, w BIGINT); INSERT INTO edges "
		                        "VALUES " + values)
		                  ->HasError());

		// the info files
		std::ofstream(path + "/Edge.graph.yaml")
		    << "edges:\n  - Person_knows_Person.edge.yaml\nname: Edge\nvertices:\n  - Person.vertex.yaml\nversion: "
		       "gar/v1\n";
		string adj_lists = "adj_lists:\n";
		for (const auto &list : lists) {
			adj_lists += string("  - aligned_by: ") + (list.by_dst ? "dst" : "src") +
			             "\n    file_type: parquet\n    ordered: " + (list.ordered ? "true" : "false") +
			             "\n    prefix: " + list.Prefix() + "\n";
		}
		std::ofstream(path + "/Person_knows_Person.edge.yaml")
		    << adj_lists << "chunk_size: " << edge_chunk_size
		       << "\ndirected: true\ndst_chunk_size: 10\ndst_type: Person\nedge_type: "
		          "knows\nprefix: edge/Person_knows_Person/\nproperty_groups:\n  - file_type: parquet\n    prefix: "
		          "w/\n    properties:\n      - data_type: int64\n        is_nullable: false\n        is_primary: "
		          "false\n        name: w\nsrc_chunk_size: 10\nsrc_type: Person\nversion: gar/v1\n";

		// the counters, and what else is asked for
		for (const auto &list : lists) {
			const auto dir = Dir(list);
			WriteCounter(dir + "/vertex_count", parts * 10);
			for (idx_t part = 0; part < parts; part++) {
				WriteCounter(dir + "/edge_count" + std::to_string(part), EdgesInPart(list, part));
				if (files == Files::COUNTERS) {
					continue;
				}
				if (list.ordered) {
					WriteOffsets(con, list, part);
				}
				if (files == Files::ALL) {
					WriteChunks(con, list, part);
				}
			}
		}
	}
	string Yaml() const {
		return path + "/Edge.graph.yaml";
	}
	string Dir(const List &list) const {
		return path + "/edge/Person_knows_Person/" + list.Prefix();
	}
	//! removes the chunk files of every part but `kept` from a list: reading
	//! one of them fails from now on
	void RemoveParts(const List &list, const vector<idx_t> &kept) {
		for (idx_t part = 0; part < parts; part++) {
			if (std::find(kept.begin(), kept.end(), part) == kept.end()) {
				std::filesystem::remove_all(Dir(list) + "/adj_list/part" + std::to_string(part));
				std::filesystem::remove_all(Dir(list) + "/w/part" + std::to_string(part));
			}
		}
	}
	//! removes the edge counters of every part but `kept` from a list: listing
	//! one of them fails from now on
	void RemoveCounters(const List &list, const vector<idx_t> &kept) {
		for (idx_t part = 0; part < parts; part++) {
			if (std::find(kept.begin(), kept.end(), part) == kept.end()) {
				std::filesystem::remove(Dir(list) + "/edge_count" + std::to_string(part));
			}
		}
	}

private:
	const char *Side(const List &list) const {
		return list.by_dst ? "dst" : "src";
	}
	const char *Other(const List &list) const {
		return list.by_dst ? "src" : "dst";
	}
	idx_t EdgesInPart(const List &list, idx_t part) const {
		idx_t count = 0;
		for (const auto &edge : edges) {
			count += (list.by_dst ? edge.second : edge.first) / 10 == part;
		}
		return count;
	}
	void WriteOffsets(Connection &con, const List &list, idx_t part) {
		vector<idx_t> edges_per_vertex;
		for (idx_t v = part * 10; v < part * 10 + 10; v++) {
			idx_t count = 0;
			for (const auto &edge : edges) {
				count += (list.by_dst ? edge.second : edge.first) == v;
			}
			edges_per_vertex.push_back(count);
		}
		idx_t total = 0;
		vector<idx_t> offsets;
		for (const auto edges_of_vertex : edges_per_vertex) {
			offsets.push_back(total);
			total += edges_of_vertex;
		}
		offsets.push_back(total);
		TempDir::WriteOffsets(con, Dir(list) + "/offset/chunk" + std::to_string(part), offsets);
	}
	void WriteChunks(Connection &con, const List &list, idx_t part) {
		const auto chunk_count = (EdgesInPart(list, part) + edge_chunk_size - 1) / edge_chunk_size;
		for (idx_t chunk = 0; chunk < chunk_count; chunk++) {
			for (const auto *group : {"adj_list", "w"}) {
				const auto file =
				    Dir(list) + "/" + group + "/part" + std::to_string(part) + "/chunk" + std::to_string(chunk);
				std::filesystem::create_directories(file.substr(0, file.find_last_of('/')));
				// the rows of the part, in the order the adjacency list stores them
				const auto rows = string("FROM (SELECT *, row_number() OVER (PARTITION BY ") + Side(list) +
				                         " // 10 ORDER BY " + Side(list) + ", " + Other(list) + ") - 1 AS position "
				                           "FROM edges) WHERE " + Side(list) + " // 10 = " + std::to_string(part) +
				         " AND position // " + std::to_string(edge_chunk_size) + " = " + std::to_string(chunk);
				const auto columns = string(group) == "adj_list" ? "src AS _graphArSrcIndex, dst AS _graphArDstIndex" : "w";
				const auto result = con.Query(string("COPY (SELECT ") + columns + " " + rows + " ORDER BY position) TO '" +
				                              file + "' (FORMAT parquet)");
				REQUIRE_FALSE(result->HasError());
			}
		}
	}

	idx_t parts;
	idx_t edge_chunk_size;
	vector<List> lists;
	vector<pair<idx_t, idx_t>> edges;
};

//! An edge layout for EXPLAIN: info files and counters only. A plan does not
//! open the chunk files, so there are none. 10 vertices per part, part i
//! holding (i + 1) * 10 edges.
class ExplainGraph : public TempDir {
public:
	explicit ExplainGraph(idx_t parts) : TempDir("graphar_window_graph") {
		const auto counters = path + "/edge/Person_knows_Person/ordered_by_source/";
		std::filesystem::create_directories(counters);
		std::ofstream graph_yaml(path + "/Window.graph.yaml");
		graph_yaml << "edges:\n  - Person_knows_Person.edge.yaml\nname: Window\nvertices:\n  - "
		              "Person.vertex.yaml\nversion: gar/v1\n";
		std::ofstream edge_yaml(path + "/Person_knows_Person.edge.yaml");
		edge_yaml << "adj_lists:\n  - aligned_by: src\n    file_type: parquet\n    ordered: true\n    prefix: "
		             "ordered_by_source/\nchunk_size: 1000\ndirected: true\ndst_chunk_size: 10\ndst_type: "
		             "Person\nedge_type: knows\nprefix: edge/Person_knows_Person/\nsrc_chunk_size: 10\nsrc_type: "
		             "Person\nversion: gar/v1\n";
		WriteCounter(counters + "vertex_count", parts * 10);
		for (idx_t part = 0; part < parts; part++) {
			WriteCounter(counters + "edge_count" + std::to_string(part), (part + 1) * 10);
		}
	}
	string Yaml() const {
		return path + "/Window.graph.yaml";
	}
};

//! A GraphAr vertex type in the temp dir: Person, 10 vertices per chunk file,
//! one property `id`. File i holds the vertices [10i, 10i + 10); vertex v has
//! id v * 10.
class VertexGraph : public TempDir {
public:
	VertexGraph(Connection &con, idx_t chunks) : TempDir("graphar_vertex_graph"), chunks(chunks) {
		std::ofstream(path + "/Vertex.graph.yaml")
		    << "edges:\nname: Vertex\nvertices:\n  - Person.vertex.yaml\nversion: gar/v1\n";
		std::ofstream(path + "/Person.vertex.yaml")
		    << "chunk_size: 10\nprefix: vertex/Person/\nproperty_groups:\n  - file_type: parquet\n    prefix: "
		       "id/\n    properties:\n      - data_type: int64\n        is_nullable: false\n        is_primary: "
		       "true\n        name: id\ntype: Person\nversion: gar/v1\n";
		WriteCounter(path + "/vertex/Person/vertex_count", chunks * 10);
		for (idx_t chunk = 0; chunk < chunks; chunk++) {
			const auto file = Dir() + "/id/chunk" + std::to_string(chunk);
			std::filesystem::create_directories(file.substr(0, file.find_last_of('/')));
			const auto result = con.Query("COPY (SELECT i * 10::BIGINT AS id FROM range(" + std::to_string(chunk * 10) +
			                              ", " + std::to_string((chunk + 1) * 10) + ") r(i)) TO '" + file +
			                              "' (FORMAT parquet)");
			REQUIRE_FALSE(result->HasError());
		}
	}
	string Yaml() const {
		return path + "/Vertex.graph.yaml";
	}
	string Dir() const {
		return path + "/vertex/Person";
	}
	//! removes every chunk file but `kept`: reading one of them fails from now on
	void RemoveChunks(const vector<idx_t> &kept) {
		for (idx_t chunk = 0; chunk < chunks; chunk++) {
			if (std::find(kept.begin(), kept.end(), chunk) == kept.end()) {
				std::filesystem::remove(Dir() + "/id/chunk" + std::to_string(chunk));
			}
		}
	}

private:
	idx_t chunks;
};

//! the value of a single-cell result: the last line of its text form
string Cell(duckdb::QueryResult &result) {
	const auto text = result.ToString();
	const auto end = text.find_last_not_of("\n \t");
	if (end == string::npos) {
		return string();
	}
	const auto newline = text.find_last_of('\n', end);
	return text.substr(newline == string::npos ? 0 : newline + 1, end + 1);
}

//! renames the columns of a scan filter into those of the `edges` table
string OnEdgesTable(string condition) {
	condition = duckdb::StringUtil::Replace(condition, "_graphArSrcIndex", "src");
	return duckdb::StringUtil::Replace(condition, "_graphArDstIndex", "dst");
}

// The test cases sit in the same namespace as their fixtures

// GraphAr has an edge counter per vertex part and none for the whole edge type,
// so the row count comes from the parts listed at bind. A graph that fits into
// one window is listed completely there, so the count is exact.
TEST_CASE("GraphArEdgeParts lists every vertex part from its edge counter", "[read_edges_v2]") {
	CounterDir dir(10, {idx_t(7), idx_t(0), idx_t(5)});
	PartListenedLayout layout(dir, /*edge_chunk_size=*/3);

	layout.parts->ResolveRowCount();
	CHECK(layout.layout->has_exact_row_count);
	CHECK(layout.layout->total_rows == 12);
	// part0: 3 + 3 + 1 rows, part1 has no edges and no files, part2: 3 + 2 rows
	CHECK(layout.parts->FileCount() == 5);
	CHECK(layout.parts->ListedParts() == 3);
	CHECK_FALSE(layout.parts->ListNextWindow());
	CHECK(layout.ListedRows() == 12);
	CHECK(layout.ListedFiles() == "part0/chunk0,part0/chunk1,part0/chunk2,part2/chunk0,part2/chunk1");
	CHECK(layout.layout->GetFile(layout.parts->GetFileName(3)).group_paths ==
	      vector<string> {dir.path + "/adj_list/part2/chunk0", dir.path + "/weight/part2/chunk0"});
}

// A single part is read inline, not on a thread of its own
TEST_CASE("GraphArEdgeParts lists a single-part graph", "[read_edges_v2]") {
	CounterDir dir(10, {idx_t(7)});
	PartListenedLayout layout(dir, /*edge_chunk_size=*/3);

	layout.parts->ResolveRowCount();
	CHECK(layout.layout->has_exact_row_count);
	CHECK(layout.layout->total_rows == 7);
	CHECK(layout.parts->FileCount() == 3);
	CHECK_FALSE(layout.parts->ListNextWindow());
}

// The rest of the graph is listed as a scan gets to it
TEST_CASE("GraphArEdgeParts extrapolates the row count from the first window of a larger graph",
          "[read_edges_v2]") {
	CounterDir dir(10, vector<optional<idx_t>>(100, 10));
	PartListenedLayout layout(dir, /*edge_chunk_size=*/4);

	layout.parts->ResolveRowCount();
	CHECK_FALSE(layout.layout->has_exact_row_count);
	CHECK(layout.layout->has_row_count_estimate);
	CHECK(layout.layout->total_rows == 1000);
	CHECK(layout.parts->ListedParts() == GraphArEdgeParts::DEFAULT_WINDOW);
	CHECK(layout.parts->FileCount() == GraphArEdgeParts::DEFAULT_WINDOW * 3);

	while (layout.parts->ListNextWindow()) {
	}
	CHECK(layout.parts->ListedParts() == 100);
	CHECK(layout.parts->FileCount() == 300);
	CHECK(layout.ListedRows() == 1000);
	CHECK_FALSE(layout.parts->ListNextWindow());
}

// Vertex parts without edges are common (chunks of low-degree vertices): an
// empty sample must not be extrapolated into an empty graph
TEST_CASE("GraphArEdgeParts lists past empty parts before estimating", "[read_edges_v2]") {
	vector<optional<idx_t>> counts(100, 5);
	for (idx_t part = 0; part < 40; part++) {
		counts[part] = 0;
	}
	CounterDir dir(10, counts);
	PartListenedLayout layout(dir, /*edge_chunk_size=*/3);

	layout.parts->ResolveRowCount();
	CHECK_FALSE(layout.layout->has_exact_row_count);
	// two windows: 64 parts listed, 24 of them with 5 edges each -> 120 / 64 * 100
	CHECK(layout.parts->ListedParts() == 2 * GraphArEdgeParts::DEFAULT_WINDOW);
	CHECK(layout.layout->total_rows == 188);
}

TEST_CASE("GraphArEdgeParts row count of a graph without edges is exact", "[read_edges_v2]") {
	CounterDir dir(10, {idx_t(0), idx_t(0), idx_t(0)});
	PartListenedLayout layout(dir, /*edge_chunk_size=*/3);

	layout.parts->ResolveRowCount();
	CHECK(layout.layout->has_exact_row_count);
	CHECK(layout.layout->total_rows == 0);
	CHECK(layout.parts->FileCount() == 0);
}

// The window is the graphar_edge_part_window setting. It sizes the rounds and
// the sample the row count is taken from: the first four parts here carry a
// tenth of the edges of the others
TEST_CASE("GraphArEdgeParts lists as many parts per round as the window says", "[read_edges_v2]") {
	vector<optional<idx_t>> counts(10, 100);
	for (idx_t part = 0; part < 4; part++) {
		counts[part] = 10;
	}
	CounterDir dir(10, counts);
	SECTION("a small window: the sample is off") {
		PartListenedLayout layout(dir, /*edge_chunk_size=*/1000, /*window=*/4);
		layout.parts->ResolveRowCount();
		CHECK(layout.parts->ListedParts() == 4);
		CHECK_FALSE(layout.layout->has_exact_row_count);
		CHECK(layout.layout->total_rows == 100);
		CHECK(layout.parts->FileCount() == 4);
		CHECK(layout.parts->ListNextWindow());
		CHECK(layout.parts->ListedParts() == 8);
		CHECK(layout.parts->ListNextWindow());
		CHECK(layout.parts->ListedParts() == 10);
		CHECK_FALSE(layout.parts->ListNextWindow());
		CHECK(layout.ListedRows() == 640);
	}
	SECTION("a window that covers the graph: exact after one round") {
		PartListenedLayout layout(dir, /*edge_chunk_size=*/1000, /*window=*/10);
		layout.parts->ResolveRowCount();
		CHECK(layout.parts->ListedParts() == 10);
		CHECK(layout.layout->has_exact_row_count);
		CHECK(layout.layout->total_rows == 640);
		CHECK_FALSE(layout.parts->ListNextWindow());
	}
	SECTION("a window of one: a round per part") {
		PartListenedLayout layout(dir, /*edge_chunk_size=*/1000, /*window=*/1);
		layout.parts->ResolveRowCount();
		CHECK(layout.parts->ListedParts() == 1);
		CHECK_FALSE(layout.layout->has_exact_row_count);
		// 10 edges in the only listed part -> 10 per part * 10
		CHECK(layout.layout->total_rows == 100);
		for (idx_t round = 0; round < 9; round++) {
			CHECK(layout.parts->ListNextWindow());
		}
		CHECK(layout.parts->ListedParts() == 10);
		CHECK_FALSE(layout.parts->ListNextWindow());
	}
	SECTION("a window below one lists one part per round") {
		PartListenedLayout layout(dir, /*edge_chunk_size=*/1000, /*window=*/0);
		CHECK(layout.parts->Window() == 1);
		layout.parts->ResolveRowCount();
		CHECK(layout.parts->ListedParts() == 1);
	}
}

// The counters are read on their own threads: their errors must still reach
// the query, with the counter named
TEST_CASE("GraphArEdgeParts reports a missing edge counter", "[read_edges_v2]") {
	SECTION("in the first window") {
		CounterDir dir(10, {idx_t(7), nullopt, idx_t(5)});
		PartListenedLayout layout(dir, /*edge_chunk_size=*/3);
		REQUIRE_THROWS_WITH(layout.parts->ResolveRowCount(), ContainsSubstring("edge_count1"));
	}
	SECTION("in a later window") {
		vector<optional<idx_t>> counts(60, 10);
		counts[40] = nullopt;
		CounterDir dir(10, counts);
		PartListenedLayout layout(dir, /*edge_chunk_size=*/3);
		REQUIRE_NOTHROW(layout.parts->ResolveRowCount());
		CHECK(layout.layout->total_rows == 600);
		REQUIRE_THROWS_WITH(layout.parts->ListNextWindow(), ContainsSubstring("edge_count40"));
	}
}

TEST_CASE("GraphArLayout files are looked up by the name they are listed as", "[read_edges_v2]") {
	CounterDir dir(10, {idx_t(7)});
	PartListenedLayout layout(dir, /*edge_chunk_size=*/3);

	REQUIRE_NOTHROW(layout.parts->ResolveRowCount());
	REQUIRE(layout.parts->FileCount() == 3);
	CHECK(layout.layout->GetFile(layout.parts->GetFileName(2)).rows == 1);
	CHECK(layout.layout->GetFile(layout.parts->GetFileName(0)).part == 0);
	CHECK_THROWS_AS(layout.layout->GetFile("nowhere/chunk0"), InternalException);
	CHECK_THROWS_AS(layout.parts->GetFileName(3), InternalException);
}

// A scan whose filter names vertices is restricted to the edge chunks that can
// hold their edges. On a list that is not ordered nothing says where inside a
// part the edges of a vertex are, so the whole part is listed.
TEST_CASE("GraphArEdgeParts restricts a listing to the parts of the wanted vertices", "[read_edges_v2]") {
	CounterDir dir(10, {idx_t(13), idx_t(0), idx_t(13), idx_t(13), idx_t(13)});
	PartListenedLayout layout(dir, /*edge_chunk_size=*/5);
	REQUIRE_NOTHROW(layout.parts->ResolveRowCount());
	REQUIRE(layout.parts->FileCount() == 12);

	SECTION("the parts of the vertices, whatever was listed before") {
		layout.parts->RestrictToVertices({15, 25, 3});
		CHECK(layout.parts->FileCount() == 0);
		CHECK(layout.parts->ListNextWindow());
		CHECK(layout.parts->ListedParts() == 3);
		CHECK(layout.parts->FileCount() == 6);
		CHECK(layout.ListedFiles() == "part0/chunk0,part0/chunk1,part0/chunk2,part2/chunk0,part2/chunk1,part2/chunk2");
		CHECK_FALSE(layout.parts->ListNextWindow());
	}
	SECTION("ids without edges, inside the vertex count or outside it") {
		layout.parts->RestrictToVertices({10, 19, 500, -1});
		CHECK(layout.parts->ListNextWindow());
		CHECK(layout.parts->FileCount() == 0);
		CHECK_FALSE(layout.parts->ListNextWindow());
	}
	SECTION("the window counts the wanted parts, in windows over them") {
		CounterDir wide(10, vector<optional<idx_t>>(20, 13));
		PartListenedLayout windows(wide, /*edge_chunk_size=*/5, /*window=*/2);
		windows.parts->RestrictToVertices({105, 25, 5, 175, 195, 65});
		CHECK(windows.parts->ListNextWindow());
		CHECK(windows.parts->ListedParts() == 2);
		CHECK(windows.parts->ListNextWindow());
		CHECK(windows.parts->ListedParts() == 4);
		CHECK(windows.parts->ListNextWindow());
		CHECK(windows.parts->ListedParts() == 6);
		CHECK_FALSE(windows.parts->ListNextWindow());
		CHECK(windows.ListedFiles() ==
		      "part0/chunk0,part0/chunk1,part0/chunk2,part2/chunk0,part2/chunk1,part2/chunk2,part6/chunk0,part6/chunk1,"
		      "part6/chunk2,part10/chunk0,part10/chunk1,part10/chunk2,part17/chunk0,part17/chunk1,part17/chunk2,"
		      "part19/chunk0,part19/chunk1,part19/chunk2");
	}
}

// Part 0 of the fixture: the vertices have 0, 1, 2, 3, 0, 1, 2, 3, 0, 1 edges,
// 13 in total, in chunks of 5 rows: the edges of vertex 3 lie in two chunks
TEST_CASE("GraphArEdgeParts restricts an ordered list to the chunks of the wanted vertices", "[read_edges_v2]") {
	CounterDir dir(10, {idx_t(13), idx_t(13)});
	PartListenedLayout layout(dir, /*edge_chunk_size=*/5, GraphArEdgeParts::DEFAULT_WINDOW, /*ordered=*/true);
	dir.WriteOffsets(layout.con, 0, {0, 1, 2, 3, 0, 1, 2, 3, 0, 1});
	dir.WriteOffsets(layout.con, 1, {0, 1, 2, 3, 0, 1, 2, 3, 0, 1});
	const auto listed_after = [&](const vector<int64_t> &vids) {
		layout.parts->RestrictToVertices(vids);
		while (layout.parts->ListNextWindow()) {
		}
		return layout.ListedFiles();
	};

	CHECK(listed_after({3}) == "part0/chunk0,part0/chunk1");
	CHECK(listed_after({1}) == "part0/chunk0");
	CHECK(listed_after({9}) == "part0/chunk2");
	CHECK(listed_after({7, 8}) == "part0/chunk1,part0/chunk2");
	// vertices without edges list nothing
	CHECK(listed_after({0, 4}).empty());
	CHECK(listed_after({0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) == "part0/chunk0,part0/chunk1,part0/chunk2");
	CHECK(listed_after({3, 13}) == "part0/chunk0,part0/chunk1,part1/chunk0,part1/chunk1");
}

// The offsets cannot always tell: a list written without them, or offsets that
// do not fit the part. The part is then read whole rather than wrongly.
TEST_CASE("GraphArEdgeParts reads a part whole when its offsets cannot tell", "[read_edges_v2]") {
	const string whole_part = "part0/chunk0,part0/chunk1,part0/chunk2";
	CounterDir dir(10, {idx_t(13)});
	PartListenedLayout layout(dir, /*edge_chunk_size=*/5, GraphArEdgeParts::DEFAULT_WINDOW, /*ordered=*/true);
	const auto listed_for = [&](int64_t vid) {
		layout.parts->RestrictToVertices({vid});
		while (layout.parts->ListNextWindow()) {
		}
		return layout.ListedFiles();
	};

	SECTION("no offset file") {
		CHECK(listed_for(1) == whole_part);
	}
	SECTION("offsets shorter than the part") {
		dir.WriteOffsets(layout.con, 0, {0, 1, 2, 3, 0});
		CHECK(listed_for(7) == whole_part);
	}
	SECTION("offsets that do not grow") {
		dir.TempDir::WriteOffsets(layout.con, dir.path + "/offset/chunk0", {0, 3, 1, 4, 0, 1, 2, 3, 0, 1, 13});
		CHECK(listed_for(1) == whole_part);
	}
	SECTION("offsets that do not end with the edge count of the part") {
		dir.TempDir::WriteOffsets(layout.con, dir.path + "/offset/chunk0", {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10});
		CHECK(listed_for(3) == whole_part);
	}
}

// A scan with a filter on a vertex id reads the same rows as the table the
// graph was laid out from
TEST_CASE("read_edges_v2 filters on the vertex ids", "[read_edges_v2]") {
	DuckDB db;
	Connection con {db};
	EdgeGraph graph(con, /*parts=*/5, /*edge_chunk_size=*/4,
	                {{/*by_dst=*/false, /*ordered=*/true}, {/*by_dst=*/true, /*ordered=*/true}}, EdgeGraph::Files::ALL);
	const auto scan = "FROM read_edges_v2('" + graph.Yaml() + "', src='Person', type='knows', dst='Person')";
	string last;
	const auto same_rows = [&](const string &condition) {
		const auto expected =
		    con.Query("SELECT src AS _graphArSrcIndex, dst AS _graphArDstIndex, w FROM edges WHERE " +
		              OnEdgesTable(condition) + " ORDER BY 1, 2, 3");
		const auto actual = con.Query("SELECT _graphArSrcIndex, _graphArDstIndex, w " + scan + " WHERE " + condition +
		                              " ORDER BY 1, 2, 3");
		REQUIRE_FALSE(actual->HasError());
		last = condition + "\ngot:      " + actual->ToString() + "expected: " + expected->ToString();
		return actual->ToString() == expected->ToString();
	};

	INFO(last);
	CHECK(same_rows("_graphArSrcIndex = 3"));
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex = 0"));
	// part1/chunk1 holds 11 -> 34, 13 -> 42, 14 -> 2, 14 -> 49
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex IN (3, 14, 27)"));
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex = 3 OR _graphArSrcIndex = 14"));
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex = 15 AND w > 1502"));
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex >= 40 AND _graphArSrcIndex < 50"));
	INFO(last);
	CHECK(same_rows("_graphArDstIndex = 13"));
	INFO(last);
	CHECK(same_rows("_graphArDstIndex = 13 OR _graphArDstIndex = 26"));
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex = 13 AND _graphArDstIndex = 26"));
	INFO(last);
	CHECK(same_rows("w = 131"));
	// nothing can match
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex = 500"));
	INFO(last);
	CHECK(same_rows("_graphArSrcIndex = -1"));
	INFO(last);
	CHECK(same_rows("_graphArDstIndex = 500"));

	SECTION("an unordered list has no offsets: whole parts") {
		EdgeGraph unordered(con, /*parts=*/5, /*edge_chunk_size=*/4, {{/*by_dst=*/false, /*ordered=*/false}},
		                    EdgeGraph::Files::ALL);
		const auto expected = con.Query(
		    "SELECT src AS _graphArSrcIndex, dst AS _graphArDstIndex, w FROM edges WHERE src = 13 ORDER BY 1, 2, 3");
		const auto actual =
		    con.Query("SELECT _graphArSrcIndex, _graphArDstIndex, w FROM read_edges_v2('" + unordered.Yaml() +
		              "', src='Person', type='knows', dst='Person') WHERE _graphArSrcIndex = 13 ORDER BY 1, 2, 3");
		REQUIRE_FALSE(actual->HasError());
		CHECK(actual->ToString() == expected->ToString());
	}
}

// Only the chunks of the filtered vertices are opened: with every other chunk
// file removed the scan still answers, and fails as soon as it needs one of them
TEST_CASE("read_edges_v2 leaves the chunks of other vertices unread", "[read_edges_v2]") {
	DuckDB db;
	Connection con {db};
	const EdgeGraph::List by_source;
	const EdgeGraph::List by_dest {/*by_dst=*/true, /*ordered=*/true};
	EdgeGraph graph(con, /*parts=*/5, /*edge_chunk_size=*/4, {by_source, by_dest}, EdgeGraph::Files::ALL);
	const auto scan = "FROM read_edges_v2('" + graph.Yaml() + "', src='Person', type='knows', dst='Person')";
	string last;
	const auto counted = [&](const string &condition) {
		const auto result = con.Query("SELECT count(*) " + scan + " WHERE " + condition);
		last = condition + " -> " + result->ToString();
		return result->HasError() ? string("error") : result->ToString();
	};
	const auto expected_count = [&](const string &condition) {
		return con.Query("SELECT count(*) FROM edges WHERE " + OnEdgesTable(condition))->ToString();
	};
	// part 1 holds the vertices 10..19
	graph.RemoveParts(by_source, {1});
	graph.RemoveParts(by_dest, {1});
	// nor the counters of the other parts: a filtered scan lists nothing it does not read
	graph.RemoveCounters(by_source, {1});
	graph.RemoveCounters(by_dest, {1});

	INFO(last);
	CHECK(counted("_graphArSrcIndex = 13") == expected_count("_graphArSrcIndex = 13"));
	INFO(last);
	CHECK(counted("_graphArSrcIndex IN (10, 11, 15)") == expected_count("_graphArSrcIndex IN (10, 11, 15)"));
	INFO(last);
	CHECK(counted("_graphArDstIndex = 13") == expected_count("_graphArDstIndex = 13"));
	INFO(last);
	CHECK(counted("_graphArSrcIndex = 3") == "error");
	INFO(last);
	CHECK(counted("_graphArDstIndex = 26") == "error");
}

// The row estimate the optimizer gets for a scan is what the scan hands to its
// filters: the rows of the files it reads. For a filter on a vertex id those are
// the chunks holding the edges of that vertex - so no sample of the whole graph
// is read for it - and a scan of the whole graph estimates from its first window.
TEST_CASE("read_edges_v2 estimates a scan by the chunks it reads", "[read_edges_v2]") {
	DuckDB db;
	Connection con {db};
	// 5 parts in chunks of 4 rows: 13 edges in the even parts, 17 in the odd ones
	const EdgeGraph::List by_source;
	EdgeGraph graph(con, /*parts=*/5, /*edge_chunk_size=*/4, {by_source}, EdgeGraph::Files::ALL);
	const auto dir = graph.Dir(by_source);
	auto layout = make_shared_ptr<GraphArLayout>();
	layout->group_count = 2;
	const GraphArEdgeLocation location {dir, {dir + "/adj_list", dir + "/w"}, 4, 10, false, true};
	// the rows of the files a scan restricted to `vids` reads
	const auto rows_read = [&](const vector<int64_t> &vids) {
		GraphArEdgeParts parts(*con.context, *layout, location, GraphArEdgeParts::DEFAULT_WINDOW);
		parts.RestrictToVertices(vids);
		while (parts.ListNextWindow()) {
		}
		return parts.ListedRows();
	};

	// vertex 3 has its 3 edges in rows 3..5 of part 0: the chunks 0 and 1, 8 rows
	CHECK(rows_read({3}) == 8);
	// vertex 15 has its 3 edges in rows 8..10 of part 1: chunk 2, 4 rows
	CHECK(rows_read({15}) == 4);
	CHECK(rows_read({3, 15}) == 12);
	// a vertex without edges: nothing is read
	CHECK(rows_read({0}) == 0);
	CHECK(rows_read({500}) == 0);

	// in the plan the scan is estimated after its filters: what is left of the rows it
	// reads. The more chunks a filter reaches, the more rows are estimated - and a scan
	// of the whole graph stays at the 73 edges it has.
	const auto scan = "FROM read_edges_v2('" + graph.Yaml() + "', src='Person', type='knows', dst='Person')";
	const auto scan_estimate = [&](const string &condition) {
		const auto result = con.Query("EXPLAIN SELECT * " + scan + (condition.empty() ? "" : " WHERE " + condition));
		REQUIRE_FALSE(result->HasError());
		const auto plan = result->ToString();
		const auto scan_block = plan.find("Function: READ_EDGES_V2");
		if (scan_block == string::npos) {
			// the optimizer removed the scan: nothing can come out of it
			return idx_t(0);
		}
		const auto estimate = plan.find("~", scan_block);
		REQUIRE(estimate != string::npos);
		return std::stoull(plan.substr(estimate + 1));
	};
	CHECK(scan_estimate("") == 73);
	CHECK(scan_estimate("_graphArSrcIndex = 0") == 0);
	// one vertex's chunks are never more than two vertices' chunks
	CHECK(scan_estimate("_graphArSrcIndex = 15") <= scan_estimate("_graphArSrcIndex = 3"));
	CHECK(scan_estimate("_graphArSrcIndex IN (3, 15)") >= scan_estimate("_graphArSrcIndex = 15"));
	// the scan reads 8 rows for vertex 3, not the 73 of the graph
	CHECK(scan_estimate("_graphArSrcIndex = 3") < scan_estimate(""));
}

// The window reaches a scan through the graphar_edge_part_window setting. The
// row estimate EXPLAIN reports is taken from the first window, so it tells the
// window the scan was built with - the results of the other tests do not
// depend on the window, this is what checks the value that reaches the scan.
TEST_CASE("read_edges_v2 lists parts by the graphar_edge_part_window setting", "[read_edges_v2]") {
	DuckDB db;
	Connection con {db};
	// 10 parts, 550 edges
	ExplainGraph graph(10);
	const auto explains = [&]() {
		return con.Query("EXPLAIN SELECT * FROM read_edges_v2('" + graph.Yaml() +
		                 "', src='Person', type='knows', dst='Person')");
	};
	const auto estimates = [&](const char *rows) {
		auto result = explains();
		INFO(result->ToString());
		return !result->HasError() && result->ToString().find("~" + string(rows) + " rows") != string::npos;
	};

	// the default window covers the graph: the count is exact
	CHECK(GraphArEdgeParts::ConfiguredWindow(*con.context) == GraphArEdgeParts::DEFAULT_WINDOW);
	CHECK(estimates("550"));

	REQUIRE_FALSE(con.Query("SET graphar_edge_part_window = 3")->HasError());
	// (10 + 20 + 30) / 3 parts * 10
	CHECK(estimates("200"));

	REQUIRE_FALSE(con.Query("SET graphar_edge_part_window = 1")->HasError());
	// 10 / 1 part * 10
	CHECK(estimates("100"));

	REQUIRE_FALSE(con.Query("SET graphar_edge_part_window = 0")->HasError());
	auto result = explains();
	REQUIRE(result->HasError());
	CHECK_THAT(result->GetError(), ContainsSubstring("graphar_edge_part_window must be at least 1"));

	REQUIRE_FALSE(con.Query("RESET graphar_edge_part_window")->HasError());
	CHECK(estimates("550"));
}

// A scan with a filter on the vertex index reads the same rows as the sequence
// the graph was laid out from
TEST_CASE("read_vertices_v2 filters on the vertex index", "[read_vertices_v2]") {
	DuckDB db;
	Connection con {db};
	// 10 chunk files, 100 vertices
	VertexGraph graph(con, 10);
	const auto scan = "FROM read_vertices_v2('" + graph.Yaml() + "', type='Person')";
	string last;
	const auto same_rows = [&](const string &condition) {
		const auto reference = duckdb::StringUtil::Replace(condition, "_graphArVertexIndex", "i");
		const auto expected =
		    con.Query("SELECT i AS _graphArVertexIndex, i * 10 AS id FROM range(100) r(i) WHERE " + reference +
		              " ORDER BY 1");
		const auto actual =
		    con.Query("SELECT _graphArVertexIndex, id " + scan + " WHERE " + condition + " ORDER BY 1");
		REQUIRE_FALSE(actual->HasError());
		last = condition + "\ngot:      " + actual->ToString() + "expected: " + expected->ToString();
		return actual->ToString() == expected->ToString();
	};

	INFO(last);
	CHECK(same_rows("_graphArVertexIndex = 37"));
	INFO(last);
	CHECK(same_rows("_graphArVertexIndex IN (1, 37, 99)"));
	INFO(last);
	CHECK(same_rows("_graphArVertexIndex = 5 OR _graphArVertexIndex = 64"));
	INFO(last);
	CHECK(same_rows("_graphArVertexIndex >= 40 AND _graphArVertexIndex < 50"));
	INFO(last);
	CHECK(same_rows("id = 370"));
	INFO(last);
	CHECK(same_rows("_graphArVertexIndex = 500"));
	INFO(last);
	CHECK(same_rows("_graphArVertexIndex = -1"));
}

// Only the chunk files of the filtered vertices are opened: with every other
// chunk file removed the scan still answers, and fails as soon as it needs one
// of them
TEST_CASE("read_vertices_v2 leaves the chunks of other vertices unread", "[read_vertices_v2]") {
	DuckDB db;
	Connection con {db};
	// 10 chunk files, 100 vertices; file 3 holds the vertices 30..39
	VertexGraph graph(con, 10);
	graph.RemoveChunks({3});
	const auto scan = "FROM read_vertices_v2('" + graph.Yaml() + "', type='Person')";
	const auto counted = [&](const string &condition) {
		// count(id): the index alone is computed, a file is only read for a property
		const auto result = con.Query("SELECT count(id) " + scan + " WHERE " + condition);
		return result->HasError() ? string("error") : Cell(*result);
	};
	const auto expected_count = [&](const string &condition) {
		return Cell(*con.Query("SELECT count(*) FROM range(100) r(i) WHERE " +
		                       duckdb::StringUtil::Replace(condition, "_graphArVertexIndex", "i")));
	};

	CHECK(counted("_graphArVertexIndex = 37") == expected_count("_graphArVertexIndex = 37"));
	CHECK(counted("_graphArVertexIndex IN (30, 39)") == expected_count("_graphArVertexIndex IN (30, 39)"));
	CHECK(counted("_graphArVertexIndex = 1") == "error");
}

} // namespace graphar_edge_parts_test
