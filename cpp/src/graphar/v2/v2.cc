/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "graphar/v2/v2.h"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <random>
#include <sstream>
#include <unordered_map>

#include "arrow/api.h"
#include "arrow/compute/api.h"
#include "arrow/io/file.h"
#include "mini-yaml/yaml/Yaml.hpp"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"

#include "graphar/types.h"
#include "graphar/util.h"

namespace fs = std::filesystem;
namespace cp = arrow::compute;

namespace graphar::v2 {

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

namespace {

void InitArrow() {
  auto st = graphar::EnsureComputeInitialized();
  if (!st.ok()) throw Error("arrow compute init: " + st.message());
}

void Check(const arrow::Status& st, const std::string& what = "") {
  if (!st.ok()) {
    throw Error(what.empty() ? st.ToString() : what + ": " + st.ToString());
  }
}

template <typename T>
T Unwrap(arrow::Result<T> r, const std::string& what = "") {
  Check(r.status(), what);
  return std::move(r).ValueUnsafe();
}

std::string NewUid() {
  static thread_local std::mt19937_64 rng{std::random_device{}() ^
                                          static_cast<uint64_t>(::getpid())};
  std::ostringstream os;
  os << std::hex;
  os.width(16);
  os.fill('0');
  os << rng();
  return os.str();
}

int64_t NowMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::string SnapshotName(int64_t id) {
  std::ostringstream os;
  os.width(20);
  os.fill('0');
  os << id;
  return os.str() + ".yml";
}

std::string JoinPath(const std::string& a, const std::string& b) {
  if (a.empty()) return b;
  if (a.back() == '/') return a + b;
  return a + "/" + b;
}

std::string DirPrefix(const std::string& p) {
  if (p.empty() || p.back() == '/') return p;
  return p + "/";
}

std::shared_ptr<arrow::Table> ReadParquetAbs(const std::string& abs) {
  auto in = Unwrap(arrow::io::ReadableFile::Open(abs), "open " + abs);
  auto reader = Unwrap(parquet::arrow::OpenFile(in, arrow::default_memory_pool()),
                       "parquet open " + abs);
  return Unwrap(reader->ReadTable(), "parquet read " + abs);
}

void WriteParquetAbs(const std::string& abs, const arrow::Table& table) {
  fs::create_directories(fs::path(abs).parent_path());
  auto out = Unwrap(arrow::io::FileOutputStream::Open(abs), "create " + abs);
  Check(parquet::arrow::WriteTable(table, arrow::default_memory_pool(), out,
                                   1 << 20),
        "write " + abs);
  Check(out->Close());
}

std::shared_ptr<arrow::Array> Int64Array(const std::vector<int64_t>& v) {
  arrow::Int64Builder b;
  Check(b.AppendValues(v));
  return Unwrap(b.Finish());
}

std::vector<int64_t> ToInt64Vector(const std::shared_ptr<arrow::ChunkedArray>& c) {
  std::vector<int64_t> out;
  out.reserve(c->length());
  auto casted = Unwrap(cp::Cast(c, arrow::int64())).chunked_array();
  for (const auto& chunk : casted->chunks()) {
    auto a = std::static_pointer_cast<arrow::Int64Array>(chunk);
    for (int64_t i = 0; i < a->length(); ++i) out.push_back(a->Value(i));
  }
  return out;
}

std::shared_ptr<arrow::Table> Combine(const std::shared_ptr<arrow::Table>& t) {
  return Unwrap(t->CombineChunks());
}

std::shared_ptr<arrow::Table> Concat(
    const std::vector<std::shared_ptr<arrow::Table>>& tables,
    const std::shared_ptr<arrow::Schema>& schema) {
  if (tables.empty()) {
    return Unwrap(arrow::Table::MakeEmpty(schema));
  }
  return Unwrap(arrow::ConcatenateTables(tables));
}

// Make `t` have exactly the fields of `schema` (by name, cast; missing ->
// nulls). Extra columns are dropped.
std::shared_ptr<arrow::Table> Conform(const std::shared_ptr<arrow::Table>& t,
                                      const std::shared_ptr<arrow::Schema>& schema) {
  std::vector<std::shared_ptr<arrow::ChunkedArray>> cols;
  for (const auto& f : schema->fields()) {
    auto c = t->GetColumnByName(f->name());
    if (c == nullptr) {
      auto nulls = Unwrap(arrow::MakeArrayOfNull(f->type(), t->num_rows()));
      cols.push_back(std::make_shared<arrow::ChunkedArray>(nulls));
    } else if (!c->type()->Equals(*f->type())) {
      cols.push_back(Unwrap(cp::Cast(c, f->type()),
                            "cast column " + f->name())
                         .chunked_array());
    } else {
      cols.push_back(c);
    }
  }
  return arrow::Table::Make(schema, cols, t->num_rows());
}

std::shared_ptr<arrow::Table> NullTable(const std::shared_ptr<arrow::Schema>& schema,
                                        int64_t rows) {
  std::vector<std::shared_ptr<arrow::Array>> cols;
  for (const auto& f : schema->fields()) {
    cols.push_back(Unwrap(arrow::MakeArrayOfNull(f->type(), rows)));
  }
  return arrow::Table::Make(schema, cols, rows);
}

std::shared_ptr<arrow::Schema> GroupSchema(const PropertyGroup& pg) {
  std::vector<std::shared_ptr<arrow::Field>> fields;
  for (const auto& p : pg.GetProperties()) {
    fields.push_back(arrow::field(p.name, DataType::DataTypeToArrowDataType(p.type)));
  }
  return arrow::schema(fields);
}

std::vector<int64_t> ReadDv(const Dataset& ds, const std::string& rel) {
  if (rel.empty()) return {};
  auto t = ReadParquetAbs(ds.Abs(rel));
  return ToInt64Vector(t->GetColumnByName("row"));
}

std::shared_ptr<arrow::Table> DvTable(const std::vector<int64_t>& rows) {
  auto schema = arrow::schema({arrow::field("row", arrow::int64(), false)});
  return arrow::Table::Make(schema, {Int64Array(rows)});
}

std::shared_ptr<arrow::Table> FilterOut(const std::shared_ptr<arrow::Table>& t,
                                        const std::vector<int64_t>& deleted) {
  if (deleted.empty()) return t;
  std::vector<bool> keep(t->num_rows(), true);
  for (auto r : deleted) {
    if (r >= 0 && r < t->num_rows()) keep[r] = false;
  }
  arrow::BooleanBuilder b;
  Check(b.AppendValues(keep));
  auto mask = Unwrap(b.Finish());
  return Unwrap(cp::Filter(t, mask)).table();
}

std::string ReadTextFile(const std::string& abs) {
  std::ifstream in(abs);
  if (!in) throw Error("cannot read " + abs);
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

void WriteTextFile(const std::string& abs, const std::string& text) {
  fs::create_directories(fs::path(abs).parent_path());
  std::ofstream out(abs, std::ios::trunc);
  out << text;
  if (!out) throw Error("cannot write " + abs);
}

int64_t ReadInt64File(const std::string& abs) {
  std::ifstream in(abs, std::ios::binary);
  int64_t v = 0;
  in.read(reinterpret_cast<char*>(&v), sizeof(v));
  if (in.gcount() != sizeof(v)) throw Error("cannot read count file " + abs);
  return v;
}

int64_t ChunkWidth(int64_t count, int64_t cs, int64_t k) {
  return std::max<int64_t>(0, std::min(cs, count - k * cs));
}

std::string AdjName(AdjListType t) { return AdjListTypeToString(t); }

AdjListType AdjFromName(const std::string& n) {
  for (auto t : {AdjListType::unordered_by_source, AdjListType::unordered_by_dest,
                 AdjListType::ordered_by_source, AdjListType::ordered_by_dest}) {
    if (n == AdjListTypeToString(t)) return t;
  }
  throw Error("unknown adj list type " + n);
}

bool AlignedBySrc(AdjListType t) {
  return t == AdjListType::ordered_by_source || t == AdjListType::unordered_by_source;
}

bool IsOrdered(AdjListType t) {
  return t == AdjListType::ordered_by_source || t == AdjListType::ordered_by_dest;
}

std::vector<std::shared_ptr<AdjacentList>> AdjLists(const EdgeInfo& ei) {
  std::vector<std::shared_ptr<AdjacentList>> out;
  for (auto t : {AdjListType::ordered_by_source, AdjListType::ordered_by_dest,
                 AdjListType::unordered_by_source, AdjListType::unordered_by_dest}) {
    if (ei.HasAdjacentListType(t)) out.push_back(ei.GetAdjacentList(t));
  }
  return out;
}

std::string CellKey(const std::shared_ptr<arrow::Array>& a, int64_t i) {
  if (a->IsNull(i)) return "\x01null";
  return Unwrap(a->GetScalar(i))->ToString();
}

// ---------------------------------------------------------------------------
// manifests
// ---------------------------------------------------------------------------

struct ManifestRow {
  std::string kind, adj_list, group;
  int64_t chunk = 0, level = -1, edge_chunk = -1;
  std::string path;
  int64_t row_count = 0, file_size = 0;
};

std::shared_ptr<arrow::Schema> ManifestSchema() {
  return arrow::schema({arrow::field("kind", arrow::utf8()),
                        arrow::field("adj_list", arrow::utf8()),
                        arrow::field("group", arrow::utf8()),
                        arrow::field("chunk", arrow::int64()),
                        arrow::field("level", arrow::int64()),
                        arrow::field("edge_chunk", arrow::int64()),
                        arrow::field("path", arrow::utf8()),
                        arrow::field("row_count", arrow::int64()),
                        arrow::field("file_size", arrow::int64())});
}

std::shared_ptr<arrow::Table> ManifestTable(const std::vector<ManifestRow>& rows) {
  arrow::StringBuilder kind, adj, group, path;
  arrow::Int64Builder chunk, level, echunk, rc, fsz;
  for (const auto& r : rows) {
    Check(kind.Append(r.kind));
    if (r.adj_list.empty()) Check(adj.AppendNull()); else Check(adj.Append(r.adj_list));
    if (r.group.empty()) Check(group.AppendNull()); else Check(group.Append(r.group));
    Check(chunk.Append(r.chunk));
    if (r.level < 0) Check(level.AppendNull()); else Check(level.Append(r.level));
    if (r.edge_chunk < 0) Check(echunk.AppendNull()); else Check(echunk.Append(r.edge_chunk));
    Check(path.Append(r.path));
    Check(rc.Append(r.row_count));
    Check(fsz.Append(r.file_size));
  }
  std::vector<std::shared_ptr<arrow::Array>> cols = {
      Unwrap(kind.Finish()),  Unwrap(adj.Finish()),    Unwrap(group.Finish()),
      Unwrap(chunk.Finish()), Unwrap(level.Finish()),  Unwrap(echunk.Finish()),
      Unwrap(path.Finish()),  Unwrap(rc.Finish()),     Unwrap(fsz.Finish())};
  return arrow::Table::Make(ManifestSchema(), cols);
}

std::vector<ManifestRow> ReadManifest(const std::string& abs) {
  auto t = Combine(ReadParquetAbs(abs));
  std::vector<ManifestRow> rows(t->num_rows());
  auto str = [&](const char* name) {
    return std::static_pointer_cast<arrow::StringArray>(t->GetColumnByName(name)->chunk(0));
  };
  auto i64 = [&](const char* name) {
    return std::static_pointer_cast<arrow::Int64Array>(t->GetColumnByName(name)->chunk(0));
  };
  if (t->num_rows() == 0) return rows;
  auto kind = str("kind"), adj = str("adj_list"), group = str("group"), path = str("path");
  auto chunk = i64("chunk"), level = i64("level"), echunk = i64("edge_chunk"),
       rc = i64("row_count"), fsz = i64("file_size");
  for (int64_t i = 0; i < t->num_rows(); ++i) {
    auto& r = rows[i];
    r.kind = kind->GetString(i);
    r.adj_list = adj->IsNull(i) ? "" : adj->GetString(i);
    r.group = group->IsNull(i) ? "" : group->GetString(i);
    r.chunk = chunk->Value(i);
    r.level = level->IsNull(i) ? -1 : level->Value(i);
    r.edge_chunk = echunk->IsNull(i) ? -1 : echunk->Value(i);
    r.path = path->GetString(i);
    r.row_count = rc->Value(i);
    r.file_size = fsz->Value(i);
  }
  return rows;
}

int64_t FileSize(const Dataset& ds, const std::string& rel) {
  std::error_code ec;
  auto s = fs::file_size(ds.Abs(rel), ec);
  return ec ? -1 : static_cast<int64_t>(s);
}

std::vector<ManifestRow> VertexRows(const Dataset& ds, const VertexInfo& vi,
                                    const VertexState& st) {
  std::vector<ManifestRow> rows;
  for (const auto& [k, ch] : st.chunks) {
    auto width = ChunkWidth(st.vertex_count, vi.GetChunkSize(), k);
    for (const auto& [g, p] : ch.groups) {
      rows.push_back({"vertex_group", "", g, k, -1, -1, p, width, FileSize(ds, p)});
    }
    if (!ch.dv.empty()) {
      rows.push_back({"vertex_dv", "", "", k, -1, -1, ch.dv, ch.dv_count, FileSize(ds, ch.dv)});
    }
  }
  return rows;
}

std::vector<ManifestRow> EdgeRows(const Dataset& ds, const EdgeInfo& ei,
                                  const EdgeState& st) {
  std::vector<ManifestRow> rows;
  auto ecs = ei.GetChunkSize();
  for (const auto& [adj, as] : st.adj) {
    for (const auto& [p, levels] : as.parts) {
      for (const auto& lv : levels) {
        for (size_t j = 0; j < lv.adj.size(); ++j) {
          auto n = std::min<int64_t>(ecs, lv.rows - static_cast<int64_t>(j) * ecs);
          rows.push_back({"adj", adj, "", p, lv.seq, static_cast<int64_t>(j), lv.adj[j], n,
                          FileSize(ds, lv.adj[j])});
        }
        for (const auto& [g, files] : lv.groups) {
          for (size_t j = 0; j < files.size(); ++j) {
            auto n = std::min<int64_t>(ecs, lv.rows - static_cast<int64_t>(j) * ecs);
            rows.push_back({"edge_group", adj, g, p, lv.seq, static_cast<int64_t>(j), files[j], n,
                            FileSize(ds, files[j])});
          }
        }
        if (!lv.offset.empty()) {
          rows.push_back({"offset", adj, "", p, lv.seq, -1, lv.offset, -1, FileSize(ds, lv.offset)});
        }
        if (!lv.dv.empty()) {
          rows.push_back({"edge_dv", adj, "", p, lv.seq, -1, lv.dv, lv.dv_count, FileSize(ds, lv.dv)});
        }
      }
    }
  }
  return rows;
}

VertexState VertexFromRows(const std::vector<ManifestRow>& rows, int64_t vertex_count) {
  VertexState st;
  st.vertex_count = vertex_count;
  for (const auto& r : rows) {
    auto& ch = st.chunks[r.chunk];
    if (r.kind == "vertex_group") {
      ch.groups[r.group] = r.path;
    } else if (r.kind == "vertex_dv") {
      ch.dv = r.path;
      ch.dv_count = r.row_count;
    }
  }
  return st;
}

EdgeState EdgeFromRows(const std::vector<ManifestRow>& rows) {
  EdgeState st;
  // (adj, part, level) -> Level
  std::map<std::tuple<std::string, int64_t, int64_t>, Level> levels;
  for (const auto& r : rows) {
    auto& lv = levels[{r.adj_list, r.chunk, r.level}];
    lv.seq = r.level;
    if (r.kind == "adj") {
      if (lv.adj.size() <= static_cast<size_t>(r.edge_chunk)) lv.adj.resize(r.edge_chunk + 1);
      lv.adj[r.edge_chunk] = r.path;
      lv.rows += r.row_count;
    } else if (r.kind == "edge_group") {
      auto& v = lv.groups[r.group];
      if (v.size() <= static_cast<size_t>(r.edge_chunk)) v.resize(r.edge_chunk + 1);
      v[r.edge_chunk] = r.path;
    } else if (r.kind == "offset") {
      lv.offset = r.path;
    } else if (r.kind == "edge_dv") {
      lv.dv = r.path;
      lv.dv_count = r.row_count;
    }
  }
  for (auto& [key, lv] : levels) {
    st.adj[std::get<0>(key)].parts[std::get<1>(key)].push_back(std::move(lv));
  }
  return st;
}

// ---------------------------------------------------------------------------
// snapshot yaml
// ---------------------------------------------------------------------------

std::string SnapshotToYaml(const Snapshot& s) {
  std::ostringstream o;
  o << "format: gar/v2\n";
  o << "snapshot: " << s.id << "\n";
  o << "parent: " << s.parent << "\n";
  o << "timestamp_ms: " << s.timestamp_ms << "\n";
  o << "operation: " << s.operation << "\n";
  o << "writer: \"" << s.writer << "\"\n";
  o << "schema: " << s.schema << "\n";
  o << "schema_changed: " << (s.schema_changed ? "true" : "false") << "\n";
  o << "archive: " << (s.archive ? "true" : "false") << "\n";
  o << "changed_types:\n";
  for (const auto& c : s.changed) o << "  - " << c << "\n";
  o << "vertex_types:\n";
  for (const auto& [t, st] : s.vertices) {
    o << "  " << t << ":\n";
    o << "    manifest: " << st.manifest << "\n";
    o << "    vertex_count: " << st.vertex_count << "\n";
    o << "    live_count: " << st.LiveCount() << "\n";
  }
  o << "edge_types:\n";
  for (const auto& [t, st] : s.edges) {
    o << "  " << t << ":\n";
    o << "    manifest: " << st.manifest << "\n";
    o << "    edge_count: " << st.LiveCount() << "\n";
  }
  o << "summary:\n";
  for (const auto& [k, v] : s.summary) o << "  " << k << ": " << v << "\n";
  return o.str();
}

}  // namespace

// ---------------------------------------------------------------------------
// state helpers
// ---------------------------------------------------------------------------

std::string EdgeKey(const std::string& src, const std::string& edge,
                    const std::string& dst) {
  return src + "_" + edge + "_" + dst;
}

int64_t VertexState::LiveCount() const {
  int64_t dead = 0;
  for (const auto& [_, ch] : chunks) dead += ch.dv_count;
  return vertex_count - dead;
}

int64_t EdgeState::LiveCount() const {
  if (adj.empty()) return 0;
  int64_t n = 0;
  for (const auto& [_, levels] : adj.begin()->second.parts) {
    for (const auto& lv : levels) n += lv.rows - lv.dv_count;
  }
  return n;
}

std::shared_ptr<VertexInfo> Snapshot::GetVertexInfo(const std::string& type) const {
  auto vi = info->GetVertexInfo(type);
  if (!vi) throw Error("unknown vertex type " + type);
  return vi;
}

std::shared_ptr<EdgeInfo> Snapshot::GetEdgeInfo(const std::string& key) const {
  for (const auto& ei : info->GetEdgeInfos()) {
    if (EdgeKey(ei->GetSrcType(), ei->GetEdgeType(), ei->GetDstType()) == key) return ei;
  }
  throw Error("unknown edge type " + key);
}

std::shared_ptr<arrow::Schema> VertexSchema(const VertexInfo& info) {
  std::vector<std::shared_ptr<arrow::Field>> fields;
  fields.push_back(arrow::field(kVertexIdCol, arrow::int64(), false));
  for (const auto& pg : info.GetPropertyGroups()) {
    for (const auto& p : pg->GetProperties()) {
      fields.push_back(arrow::field(p.name, DataType::DataTypeToArrowDataType(p.type)));
    }
  }
  return arrow::schema(fields);
}

std::shared_ptr<arrow::Schema> EdgeSchema(const EdgeInfo& info) {
  std::vector<std::shared_ptr<arrow::Field>> fields;
  fields.push_back(arrow::field(kSrcCol, arrow::int64(), false));
  fields.push_back(arrow::field(kDstCol, arrow::int64(), false));
  for (const auto& pg : info.GetPropertyGroups()) {
    for (const auto& p : pg->GetProperties()) {
      fields.push_back(arrow::field(p.name, DataType::DataTypeToArrowDataType(p.type)));
    }
  }
  return arrow::schema(fields);
}

// ---------------------------------------------------------------------------
// reads
// ---------------------------------------------------------------------------

namespace {

// Raw rows of one vertex chunk (no deletion filtering): id + all props.
std::shared_ptr<arrow::Table> ReadVertexChunk(const Dataset& ds, const VertexInfo& vi,
                                              const VertexState& st, int64_t k) {
  auto cs = vi.GetChunkSize();
  auto width = ChunkWidth(st.vertex_count, cs, k);
  auto schema = VertexSchema(vi);
  std::vector<std::shared_ptr<arrow::ChunkedArray>> cols;
  std::vector<int64_t> ids(width);
  for (int64_t i = 0; i < width; ++i) ids[i] = k * cs + i;
  cols.push_back(std::make_shared<arrow::ChunkedArray>(Int64Array(ids)));
  auto it = st.chunks.find(k);
  for (const auto& pg : vi.GetPropertyGroups()) {
    auto gs = GroupSchema(*pg);
    std::shared_ptr<arrow::Table> gt;
    if (it != st.chunks.end() && it->second.groups.count(pg->GetPrefix())) {
      gt = Conform(ReadParquetAbs(ds.Abs(it->second.groups.at(pg->GetPrefix()))), gs);
      if (gt->num_rows() > width) gt = gt->Slice(0, width);
      if (gt->num_rows() < width) {
        gt = Concat({gt, NullTable(gs, width - gt->num_rows())}, gs);
      }
    } else {
      gt = NullTable(gs, width);
    }
    for (int i = 0; i < gt->num_columns(); ++i) cols.push_back(gt->column(i));
  }
  return arrow::Table::Make(schema, cols, width);
}

// Raw rows of one level (no deletion filtering): src, dst + props.
std::shared_ptr<arrow::Table> ReadLevel(const Dataset& ds, const EdgeInfo& ei,
                                        const Level& lv) {
  auto schema = EdgeSchema(ei);
  auto adj_schema = arrow::schema({schema->field(0), schema->field(1)});
  std::vector<std::shared_ptr<arrow::Table>> parts;
  for (const auto& f : lv.adj) parts.push_back(Conform(ReadParquetAbs(ds.Abs(f)), adj_schema));
  auto adj = Combine(Concat(parts, adj_schema));
  std::vector<std::shared_ptr<arrow::ChunkedArray>> cols = {adj->column(0), adj->column(1)};
  for (const auto& pg : ei.GetPropertyGroups()) {
    auto gs = GroupSchema(*pg);
    std::shared_ptr<arrow::Table> gt;
    auto it = lv.groups.find(pg->GetPrefix());
    if (it != lv.groups.end()) {
      std::vector<std::shared_ptr<arrow::Table>> gp;
      for (const auto& f : it->second) gp.push_back(Conform(ReadParquetAbs(ds.Abs(f)), gs));
      gt = Combine(Concat(gp, gs));
    } else {
      gt = NullTable(gs, adj->num_rows());
    }
    for (int i = 0; i < gt->num_columns(); ++i) cols.push_back(gt->column(i));
  }
  return arrow::Table::Make(schema, cols, adj->num_rows());
}

std::string PickAdj(const EdgeInfo& ei, const EdgeState& st, const std::string& want) {
  if (!want.empty()) return want;
  if (st.adj.count("ordered_by_source")) return "ordered_by_source";
  if (!st.adj.empty()) return st.adj.begin()->first;
  for (auto t : {AdjListType::ordered_by_source, AdjListType::ordered_by_dest,
                 AdjListType::unordered_by_source, AdjListType::unordered_by_dest}) {
    if (ei.HasAdjacentListType(t)) return AdjName(t);
  }
  throw Error("edge type has no adj list");
}

}  // namespace

std::shared_ptr<arrow::Table> ReadVertices(const Dataset& ds, const Snapshot& snap,
                                           const std::string& type, bool include_deleted,
                                           std::vector<int64_t>* deleted) {
  InitArrow();
  auto vi = snap.GetVertexInfo(type);
  auto schema = VertexSchema(*vi);
  auto sit = snap.vertices.find(type);
  if (sit == snap.vertices.end()) return Unwrap(arrow::Table::MakeEmpty(schema));
  const auto& st = sit->second;
  auto cs = vi->GetChunkSize();
  int64_t nchunks = (st.vertex_count + cs - 1) / cs;
  std::vector<std::shared_ptr<arrow::Table>> tables;
  for (int64_t k = 0; k < nchunks; ++k) {
    auto t = ReadVertexChunk(ds, *vi, st, k);
    auto it = st.chunks.find(k);
    if (it != st.chunks.end()) {
      auto dv = ReadDv(ds, it->second.dv);
      if (deleted) {
        for (auto r : dv) deleted->push_back(k * cs + r);
      }
      if (!include_deleted) t = FilterOut(t, dv);
    }
    tables.push_back(t);
  }
  return Combine(Concat(tables, schema));
}

std::shared_ptr<arrow::Table> ReadEdges(const Dataset& ds, const Snapshot& snap,
                                        const std::string& edge_key,
                                        const std::string& adj_list) {
  InitArrow();
  auto ei = snap.GetEdgeInfo(edge_key);
  auto schema = EdgeSchema(*ei);
  auto sit = snap.edges.find(edge_key);
  if (sit == snap.edges.end()) return Unwrap(arrow::Table::MakeEmpty(schema));
  auto adj = PickAdj(*ei, sit->second, adj_list);
  auto ait = sit->second.adj.find(adj);
  if (ait == sit->second.adj.end()) return Unwrap(arrow::Table::MakeEmpty(schema));
  std::vector<std::shared_ptr<arrow::Table>> tables;
  for (const auto& [p, levels] : ait->second.parts) {
    for (const auto& lv : levels) {
      tables.push_back(FilterOut(ReadLevel(ds, *ei, lv), ReadDv(ds, lv.dv)));
    }
  }
  return Combine(Concat(tables, schema));
}

// ---------------------------------------------------------------------------
// Dataset
// ---------------------------------------------------------------------------

namespace {

void SaveSchemaCopy(const Dataset& ds, const GraphInfo& info, const std::string& rel_dir) {
  auto dir = ds.Abs(rel_dir);
  fs::create_directories(dir);
  auto g = info.Dump();
  if (!g.status().ok()) throw Error("dump graph info: " + g.status().message());
  WriteTextFile(JoinPath(dir, ds.name() + ".graph.yml"), g.value());
  for (const auto& vi : info.GetVertexInfos()) {
    auto s = vi->Dump();
    if (!s.status().ok()) throw Error("dump vertex info: " + s.status().message());
    WriteTextFile(JoinPath(dir, vi->GetType() + ".vertex.yml"), s.value());
  }
  for (const auto& ei : info.GetEdgeInfos()) {
    auto s = ei->Dump();
    if (!s.status().ok()) throw Error("dump edge info: " + s.status().message());
    WriteTextFile(JoinPath(dir, EdgeKey(ei->GetSrcType(), ei->GetEdgeType(), ei->GetDstType()) +
                                    ".edge.yml"),
                  s.value());
  }
}

std::shared_ptr<GraphInfo> LoadInfo(const std::string& abs_graph_yml) {
  auto r = GraphInfo::Load(abs_graph_yml);
  if (!r.status().ok()) throw Error("load graph info " + abs_graph_yml + ": " + r.status().message());
  return r.value();
}

// Publish `s` as snapshot s.id with create-if-absent. Returns false on EEXIST.
bool PublishSnapshot(const Dataset& ds, const Snapshot& s) {
  auto dir = ds.Abs("_graphar/snapshots");
  fs::create_directories(dir);
  auto tmp = JoinPath(dir, ".tmp-" + NewUid());
  WriteTextFile(tmp, SnapshotToYaml(s));
  auto target = JoinPath(dir, SnapshotName(s.id));
  int rc = ::link(tmp.c_str(), target.c_str());
  int err = errno;
  ::unlink(tmp.c_str());
  if (rc != 0) {
    if (err == EEXIST) return false;
    throw Error(std::string("link snapshot: ") + std::strerror(err));
  }
  // HEAD is only a hint.
  auto head_tmp = JoinPath(ds.Abs("_graphar"), ".HEAD-" + NewUid());
  WriteTextFile(head_tmp, std::to_string(s.id) + "\n");
  fs::rename(head_tmp, ds.Abs("_graphar/HEAD"));
  return true;
}

std::string FindGraphYml(const std::string& root) {
  for (const auto& e : fs::directory_iterator(root)) {
    auto n = e.path().filename().string();
    if (n.size() > 10 && n.substr(n.size() - 10) == ".graph.yml") return e.path().string();
  }
  throw Error("no *.graph.yml in " + root);
}

}  // namespace

std::string Dataset::Abs(const std::string& rel) const {
  if (!rel.empty() && rel[0] == '/') return rel;
  return JoinPath(root_, rel);
}

std::shared_ptr<Dataset> Dataset::Open(const std::string& path) {
  InitArrow();
  auto ds = std::make_shared<Dataset>();
  fs::path p = fs::absolute(path);
  std::string yml;
  if (fs::is_directory(p)) {
    ds->root_ = p.string();
    yml = FindGraphYml(ds->root_);
  } else {
    ds->root_ = p.parent_path().string();
    yml = p.string();
  }
  if (!fs::exists(ds->Abs("_graphar/snapshots"))) {
    throw Error("not a GraphAr v2 dataset (no _graphar/snapshots): " + ds->root_);
  }
  auto fname = fs::path(yml).filename().string();
  ds->name_ = fname.substr(0, fname.size() - 10);
  return ds;
}

std::shared_ptr<Dataset> Dataset::OpenOrCreate(const std::string& root,
                                               const std::string& name) {
  if (fs::exists(JoinPath(fs::absolute(root).string(), "_graphar/snapshots"))) return Open(root);
  return Create(root, name);
}

std::shared_ptr<Dataset> Dataset::Create(const std::string& root, const std::string& name) {
  InitArrow();
  auto ds = std::make_shared<Dataset>();
  ds->root_ = fs::absolute(root).string();
  ds->name_ = name;
  fs::create_directories(ds->root_);
  auto info = CreateGraphInfo(name, {}, {}, {}, "./");
  // v1 head: an empty graph (the archive of snapshot 0).
  auto dumped = info->Dump();
  if (!dumped.status().ok()) throw Error("dump graph info: " + dumped.status().message());
  WriteTextFile(ds->Abs(name + ".graph.yml"), dumped.value());
  Snapshot s;
  s.id = 0;
  s.timestamp_ms = NowMs();
  s.operation = "create";
  s.writer = "libgraphar";
  s.schema = "_graphar/schema/" + NewUid() + "/" + name + ".graph.yml";
  s.schema_changed = true;
  s.archive = true;
  SaveSchemaCopy(*ds, *info, fs::path(s.schema).parent_path().string());
  if (!PublishSnapshot(*ds, s)) throw ConflictError("dataset already exists: " + ds->root_);
  return ds;
}

std::shared_ptr<Dataset> Dataset::InitFromV1(const std::string& graph_yml) {
  InitArrow();
  auto ds = std::make_shared<Dataset>();
  fs::path p = fs::absolute(graph_yml);
  ds->root_ = p.parent_path().string();
  auto fname = p.filename().string();
  ds->name_ = fname.substr(0, fname.size() - 10);
  auto info = LoadInfo(p.string());
  Snapshot s;
  s.id = 0;
  s.timestamp_ms = NowMs();
  s.operation = "init";
  s.writer = "libgraphar";
  s.schema = "_graphar/schema/" + NewUid() + "/" + ds->name_ + ".graph.yml";
  s.schema_changed = true;
  s.archive = true;
  s.info = info;
  std::map<std::string, int64_t> vcount;
  for (const auto& vi : info->GetVertexInfos()) {
    VertexState st;
    auto prefix = DirPrefix(vi->GetPrefix());
    st.vertex_count = ReadInt64File(ds->Abs(prefix + "vertex_count"));
    vcount[vi->GetType()] = st.vertex_count;
    auto cs = vi->GetChunkSize();
    for (int64_t k = 0; k * cs < st.vertex_count; ++k) {
      for (const auto& pg : vi->GetPropertyGroups()) {
        auto rel = prefix + DirPrefix(pg->GetPrefix()) + "chunk" + std::to_string(k);
        if (fs::exists(ds->Abs(rel))) st.chunks[k].groups[pg->GetPrefix()] = rel;
      }
    }
    s.vertices[vi->GetType()] = std::move(st);
  }
  for (const auto& ei : info->GetEdgeInfos()) {
    EdgeState st;
    auto key = EdgeKey(ei->GetSrcType(), ei->GetEdgeType(), ei->GetDstType());
    auto eprefix = DirPrefix(ei->GetPrefix());
    auto ecs = ei->GetChunkSize();
    for (const auto& al : AdjLists(*ei)) {
      auto t = al->GetType();
      auto aprefix = eprefix + DirPrefix(al->GetPrefix());
      bool by_src = AlignedBySrc(t);
      auto cs = by_src ? ei->GetSrcChunkSize() : ei->GetDstChunkSize();
      auto vc = vcount[by_src ? ei->GetSrcType() : ei->GetDstType()];
      auto& as = st.adj[AdjName(t)];
      for (int64_t p2 = 0; p2 * cs < vc; ++p2) {
        auto cnt_file = ds->Abs(aprefix + "edge_count" + std::to_string(p2));
        if (!fs::exists(cnt_file)) continue;
        auto cnt = ReadInt64File(cnt_file);
        if (cnt <= 0) continue;
        Level lv;
        lv.seq = 0;
        lv.rows = cnt;
        for (int64_t j = 0; j * ecs < cnt; ++j) {
          auto suffix = "part" + std::to_string(p2) + "/chunk" + std::to_string(j);
          lv.adj.push_back(aprefix + "adj_list/" + suffix);
          for (const auto& pg : ei->GetPropertyGroups()) {
            lv.groups[pg->GetPrefix()].push_back(aprefix + DirPrefix(pg->GetPrefix()) + suffix);
          }
        }
        if (IsOrdered(t)) lv.offset = aprefix + "offset/chunk" + std::to_string(p2);
        as.parts[p2].push_back(std::move(lv));
      }
    }
    s.edges[key] = std::move(st);
  }
  SaveSchemaCopy(*ds, *info, fs::path(s.schema).parent_path().string());
  fs::create_directories(ds->Abs("_graphar/manifests"));
  for (auto& [t, st] : s.vertices) {
    st.manifest = "_graphar/manifests/" + NewUid() + ".parquet";
    WriteParquetAbs(ds->Abs(st.manifest), *ManifestTable(VertexRows(*ds, *s.GetVertexInfo(t), st)));
    s.changed.push_back(t);
  }
  for (auto& [k, st] : s.edges) {
    st.manifest = "_graphar/manifests/" + NewUid() + ".parquet";
    WriteParquetAbs(ds->Abs(st.manifest), *ManifestTable(EdgeRows(*ds, *s.GetEdgeInfo(k), st)));
    s.changed.push_back(k);
  }
  if (!PublishSnapshot(*ds, s)) throw ConflictError("dataset is already a v2 dataset: " + ds->root_);
  return ds;
}

int64_t Dataset::Latest() const {
  int64_t h = 0;
  auto head = Abs("_graphar/HEAD");
  if (fs::exists(head)) {
    try {
      h = std::stoll(ReadTextFile(head));
    } catch (...) {
      h = 0;
    }
  }
  while (h > 0 && !fs::exists(Abs("_graphar/snapshots/" + SnapshotName(h)))) --h;
  while (fs::exists(Abs("_graphar/snapshots/" + SnapshotName(h + 1)))) ++h;
  return h;
}

std::shared_ptr<const Snapshot> Dataset::Load(int64_t id) const {
  if (id < 0) id = Latest();
  if (auto it = cache_.find(id); it != cache_.end()) return it->second;
  auto file = Abs("_graphar/snapshots/" + SnapshotName(id));
  if (!fs::exists(file)) throw Error("no snapshot " + std::to_string(id));
  ::Yaml::Node root;
  ::Yaml::Parse(root, ReadTextFile(file));
  auto s = std::make_shared<Snapshot>();
  s->id = root["snapshot"].As<int64_t>();
  s->parent = root["parent"].As<int64_t>();
  s->timestamp_ms = root["timestamp_ms"].As<int64_t>();
  s->operation = root["operation"].As<std::string>();
  s->writer = root["writer"].As<std::string>();
  s->schema = root["schema"].As<std::string>();
  s->schema_changed = root["schema_changed"].As<std::string>() == "true";
  s->archive = root["archive"].As<std::string>() == "true";
  auto& changed = root["changed_types"];
  if (changed.IsSequence()) {
    for (size_t i = 0; i < changed.Size(); ++i) s->changed.push_back(changed[i].As<std::string>());
  }
  s->info = LoadInfo(Abs(s->schema));
  auto& vt = root["vertex_types"];
  if (vt.IsMap()) {
    for (auto it = vt.Begin(); it != vt.End(); it++) {
      auto [name, node] = *it;
      auto manifest = node["manifest"].As<std::string>();
      auto st = VertexFromRows(ReadManifest(Abs(manifest)), node["vertex_count"].As<int64_t>());
      st.manifest = manifest;
      s->vertices[name] = std::move(st);
    }
  }
  auto& et = root["edge_types"];
  if (et.IsMap()) {
    for (auto it = et.Begin(); it != et.End(); it++) {
      auto [name, node] = *it;
      auto manifest = node["manifest"].As<std::string>();
      auto st = EdgeFromRows(ReadManifest(Abs(manifest)));
      st.manifest = manifest;
      s->edges[name] = std::move(st);
    }
  }
  auto& sum = root["summary"];
  if (sum.IsMap()) {
    for (auto it = sum.Begin(); it != sum.End(); it++) {
      auto [k, v] = *it;
      s->summary[k] = v.As<std::string>();
    }
  }
  cache_[id] = s;
  return s;
}

std::vector<std::shared_ptr<const Snapshot>> Dataset::History() const {
  std::vector<std::shared_ptr<const Snapshot>> out;
  auto latest = Latest();
  for (int64_t i = 0; i <= latest; ++i) {
    if (fs::exists(Abs("_graphar/snapshots/" + SnapshotName(i)))) out.push_back(Load(i));
  }
  return out;
}

std::unique_ptr<Transaction> Dataset::Begin(int64_t base) {
  return std::make_unique<Transaction>(shared_from_this(), Load(base));
}

int64_t Dataset::Compact(const std::string& writer) {
  auto txn = Begin();
  const auto& snap = txn->state();
  for (const auto& [key, est] : snap.edges) {
    auto ei = snap.GetEdgeInfo(key);
    for (const auto& [adj, as] : est.adj) {
      auto t = AdjFromName(adj);
      bool by_src = AlignedBySrc(t);
      std::map<int64_t, std::vector<Level>> replaced;
      for (const auto& [p, levels] : as.parts) {
        bool dirty = levels.size() > 1;
        for (const auto& lv : levels) dirty |= !lv.dv.empty();
        if (!dirty) continue;
        std::vector<std::shared_ptr<arrow::Table>> live;
        int64_t max_seq = 0;
        for (const auto& lv : levels) {
          live.push_back(FilterOut(ReadLevel(*this, *ei, lv), ReadDv(*this, lv.dv)));
          max_seq = std::max(max_seq, lv.seq);
        }
        auto all = Combine(Concat(live, EdgeSchema(*ei)));
        replaced[p] = {};
        if (all->num_rows() == 0) continue;
        cp::SortOptions opts({cp::SortKey(by_src ? kSrcCol : kDstCol),
                              cp::SortKey(by_src ? kDstCol : kSrcCol)});
        auto idx = Unwrap(cp::SortIndices(all, opts));
        auto sorted = Combine(Unwrap(cp::Take(all, idx)).table());
        // Re-use the append path for one part: write a single level.
        auto aligned_type = by_src ? ei->GetSrcType() : ei->GetDstType();
        (void)aligned_type;
        Level lv;
        lv.seq = max_seq + 1;
        lv.rows = sorted->num_rows();
        auto ecs = ei->GetChunkSize();
        auto eprefix = DirPrefix(ei->GetPrefix()) + DirPrefix(ei->GetAdjacentList(t)->GetPrefix());
        auto uid = "L" + NewUid();
        auto adj_schema = arrow::schema({arrow::field(kSrcCol, arrow::int64(), false),
                                         arrow::field(kDstCol, arrow::int64(), false)});
        for (int64_t j = 0; j * ecs < lv.rows; ++j) {
          auto slice = sorted->Slice(j * ecs, std::min(ecs, lv.rows - j * ecs));
          auto dir = eprefix + "adj_list/part" + std::to_string(p) + "/" + uid;
          lv.adj.push_back(txn->NewFile(dir, "chunk" + std::to_string(j),
                                        *Conform(slice, adj_schema)));
          for (const auto& pg : ei->GetPropertyGroups()) {
            auto gdir = eprefix + DirPrefix(pg->GetPrefix()) + "part" + std::to_string(p) + "/" + uid;
            lv.groups[pg->GetPrefix()].push_back(
                txn->NewFile(gdir, "chunk" + std::to_string(j), *Conform(slice, GroupSchema(*pg))));
          }
        }
        if (IsOrdered(t)) {
          auto cs = by_src ? ei->GetSrcChunkSize() : ei->GetDstChunkSize();
          auto vc = snap.vertices.count(by_src ? ei->GetSrcType() : ei->GetDstType())
                        ? snap.vertices.at(by_src ? ei->GetSrcType() : ei->GetDstType()).vertex_count
                        : 0;
          auto width = ChunkWidth(vc, cs, p);
          std::vector<int64_t> offsets(width + 1, 0);
          auto keys = ToInt64Vector(sorted->GetColumnByName(by_src ? kSrcCol : kDstCol));
          for (auto k : keys) {
            auto local = k - p * cs;
            if (local >= 0 && local < width) offsets[local + 1]++;
          }
          for (int64_t i = 0; i < width; ++i) offsets[i + 1] += offsets[i];
          auto ot = arrow::Table::Make(arrow::schema({arrow::field(kOffsetCol, arrow::int64())}),
                                       {Int64Array(offsets)});
          lv.offset = txn->NewFile(eprefix + "offset", "chunk" + std::to_string(p), *ot);
        }
        replaced[p] = {lv};
      }
      if (!replaced.empty()) txn->ReplaceParts(key, adj, replaced);
    }
  }
  if (!txn->HasChanges()) return snap.id;
  return txn->Commit("compact", writer);
}

// ---------------------------------------------------------------------------
// Transaction
// ---------------------------------------------------------------------------

Transaction::Transaction(std::shared_ptr<Dataset> ds, std::shared_ptr<const Snapshot> base)
    : ds_(std::move(ds)), base_(std::move(base)), work_(*base_) {
  InitArrow();
}

Transaction::~Transaction() {
  if (!done_) Abort();
}

void Transaction::Abort() {
  if (done_) return;
  done_ = true;
  for (const auto& f : written_) {
    std::error_code ec;
    fs::remove(ds_->Abs(f), ec);
  }
  written_.clear();
}

void Transaction::AddSummary(const std::string& key, int64_t delta) { summary_[key] += delta; }

std::string Transaction::NewFile(const std::string& rel_dir, const std::string& stem,
                                 const arrow::Table& table) {
  auto rel = JoinPath(rel_dir, stem + "." + NewUid());
  WriteParquetAbs(ds_->Abs(rel), table);
  written_.push_back(rel);
  return rel;
}

void Transaction::ReplaceParts(const std::string& edge_key, const std::string& adj,
                               const std::map<int64_t, std::vector<Level>>& parts) {
  auto& as = work_.edges[edge_key].adj[adj];
  for (const auto& [p, levels] : parts) {
    if (levels.empty()) {
      as.parts.erase(p);
    } else {
      as.parts[p] = levels;
    }
  }
  touched_.insert(edge_key);
  ops_.insert("compact");
}

void Transaction::CreateVertexType(const std::string& type, const std::vector<Property>& props,
                                   int64_t chunk_size) {
  if (work_.info->GetVertexInfo(type)) throw Error("vertex type exists: " + type);
  auto pg = CreatePropertyGroup(props, FileType::PARQUET);
  auto vi = CreateVertexInfo(type, chunk_size, {pg}, {}, "vertex/" + type + "/");
  auto r = work_.info->AddVertex(vi);
  if (!r.status().ok()) throw Error("add vertex type: " + r.status().message());
  work_.info = r.value();
  work_.vertices[type] = VertexState{};
  touched_.insert(type);
  schema_changed_ = true;
  ops_.insert("ddl");
}

void Transaction::CreateEdgeType(const std::string& src, const std::string& edge,
                                 const std::string& dst, const std::vector<Property>& props,
                                 int64_t chunk_size, bool directed) {
  auto key = EdgeKey(src, edge, dst);
  for (const auto& ei : work_.info->GetEdgeInfos()) {
    if (EdgeKey(ei->GetSrcType(), ei->GetEdgeType(), ei->GetDstType()) == key) {
      throw Error("edge type exists: " + key);
    }
  }
  auto svi = work_.GetVertexInfo(src);
  auto dvi = work_.GetVertexInfo(dst);
  AdjacentListVector adj = {CreateAdjacentList(AdjListType::ordered_by_source, FileType::PARQUET),
                            CreateAdjacentList(AdjListType::ordered_by_dest, FileType::PARQUET)};
  PropertyGroupVector pgs;
  if (!props.empty()) pgs.push_back(CreatePropertyGroup(props, FileType::PARQUET));
  auto ei = CreateEdgeInfo(src, edge, dst, chunk_size, svi->GetChunkSize(), dvi->GetChunkSize(),
                           directed, adj, pgs, "edge/" + key + "/");
  auto r = work_.info->AddEdge(ei);
  if (!r.status().ok()) throw Error("add edge type: " + r.status().message());
  work_.info = r.value();
  work_.edges[key] = EdgeState{};
  touched_.insert(key);
  schema_changed_ = true;
  ops_.insert("ddl");
}

int64_t Transaction::AppendVertices(const std::string& type,
                                    const std::shared_ptr<arrow::Table>& rows_in) {
  auto vi = work_.GetVertexInfo(type);
  auto& st = work_.vertices[type];
  auto cs = vi->GetChunkSize();
  auto schema = VertexSchema(*vi);
  int64_t m = rows_in->num_rows();
  int64_t first = st.vertex_count;
  if (m == 0) return first;
  auto rows = Combine(Conform(rows_in, schema));
  int64_t n0 = st.vertex_count;
  int64_t done = 0;
  while (done < m) {
    int64_t k = (n0 + done) / cs;
    int64_t r0 = (n0 + done) % cs;
    int64_t take = std::min(cs - r0, m - done);
    // existing rows of chunk k (copy-on-write) + new rows
    std::shared_ptr<arrow::Table> existing;
    if (r0 > 0) {
      VertexState tmp = st;
      tmp.vertex_count = n0 + done;
      existing = ReadVertexChunk(*ds_, *vi, tmp, k);
    }
    auto fresh = rows->Slice(done, take);
    // assign ids
    std::vector<int64_t> ids(take);
    for (int64_t i = 0; i < take; ++i) ids[i] = n0 + done + i;
    fresh = Unwrap(fresh->SetColumn(0, schema->field(0),
                                    std::make_shared<arrow::ChunkedArray>(Int64Array(ids))));
    auto chunk = existing ? Combine(Concat({existing, fresh}, schema)) : Combine(fresh);
    auto vprefix = DirPrefix(vi->GetPrefix());
    for (const auto& pg : vi->GetPropertyGroups()) {
      std::vector<std::shared_ptr<arrow::Field>> fields = {schema->field(0)};
      auto gsch = GroupSchema(*pg);
      for (const auto& f : gsch->fields()) fields.push_back(f);
      auto gt = Conform(chunk, arrow::schema(fields));
      st.chunks[k].groups[pg->GetPrefix()] =
          NewFile(vprefix + DirPrefix(pg->GetPrefix()), "chunk" + std::to_string(k), *gt);
    }
    done += take;
  }
  st.vertex_count = n0 + m;
  touched_.insert(type);
  ops_.insert("append");
  AddSummary("added_vertices." + type, m);
  return first;
}

void Transaction::UpdateVertices(const std::string& type, const std::vector<int64_t>& ids,
                                 const std::shared_ptr<arrow::Table>& values_in) {
  if (ids.empty()) return;
  auto vi = work_.GetVertexInfo(type);
  auto& st = work_.vertices[type];
  auto cs = vi->GetChunkSize();
  auto values = Combine(values_in);
  // chunk -> (row in chunk -> index in values), last write wins
  std::map<int64_t, std::map<int64_t, int64_t>> by_chunk;
  for (size_t i = 0; i < ids.size(); ++i) {
    by_chunk[ids[i] / cs][ids[i] % cs] = static_cast<int64_t>(i);
  }
  auto schema = VertexSchema(*vi);
  for (const auto& [k, rows] : by_chunk) {
    auto chunk = ReadVertexChunk(*ds_, *vi, st, k);
    auto width = chunk->num_rows();
    std::vector<bool> maskv(width, false);
    std::vector<int64_t> take_idx;
    for (const auto& [r, vi_idx] : rows) {
      maskv[r] = true;
      take_idx.push_back(vi_idx);
    }
    arrow::BooleanBuilder mb;
    Check(mb.AppendValues(maskv));
    auto mask = Unwrap(mb.Finish());
    auto take_arr = Int64Array(take_idx);
    bool changed_any = false;
    for (int c = 0; c < values->num_columns(); ++c) {
      auto name = values->schema()->field(c)->name();
      auto ci = chunk->schema()->GetFieldIndex(name);
      if (ci <= 0) continue;  // unknown or the id column
      auto target_type = chunk->schema()->field(ci)->type();
      auto repl = Unwrap(cp::Take(values->column(c)->chunk(0), take_arr)).make_array();
      if (!repl->type()->Equals(*target_type)) repl = Unwrap(cp::Cast(repl, target_type)).make_array();
      auto col = Combine(chunk)->column(ci)->chunk(0);
      auto replaced = Unwrap(cp::ReplaceWithMask(col, mask, repl)).make_array();
      chunk = Unwrap(chunk->SetColumn(ci, chunk->schema()->field(ci),
                                      std::make_shared<arrow::ChunkedArray>(replaced)));
      changed_any = true;
    }
    if (!changed_any) continue;
    auto vprefix = DirPrefix(vi->GetPrefix());
    for (const auto& pg : vi->GetPropertyGroups()) {
      bool touches = false;
      for (const auto& p : pg->GetProperties()) touches |= values->schema()->GetFieldIndex(p.name) >= 0;
      if (!touches) continue;
      std::vector<std::shared_ptr<arrow::Field>> fields = {schema->field(0)};
      auto gsch = GroupSchema(*pg);
      for (const auto& f : gsch->fields()) fields.push_back(f);
      st.chunks[k].groups[pg->GetPrefix()] = NewFile(
          vprefix + DirPrefix(pg->GetPrefix()), "chunk" + std::to_string(k),
          *Conform(chunk, arrow::schema(fields)));
    }
  }
  touched_.insert(type);
  ops_.insert("update");
  AddSummary("updated_vertices." + type, static_cast<int64_t>(ids.size()));
}

void Transaction::DeleteVertices(const std::string& type, const std::vector<int64_t>& ids) {
  if (ids.empty()) return;
  auto vi = work_.GetVertexInfo(type);
  auto& st = work_.vertices[type];
  auto cs = vi->GetChunkSize();
  std::map<int64_t, std::set<int64_t>> by_chunk;
  for (auto id : ids) by_chunk[id / cs].insert(id % cs);
  for (auto& [k, rows] : by_chunk) {
    auto& ch = st.chunks[k];
    for (auto r : ReadDv(*ds_, ch.dv)) rows.insert(r);
    std::vector<int64_t> v(rows.begin(), rows.end());
    ch.dv = NewFile(DirPrefix(vi->GetPrefix()) + "_dv", "chunk" + std::to_string(k), *DvTable(v));
    ch.dv_count = static_cast<int64_t>(v.size());
  }
  touched_.insert(type);
  ops_.insert("delete");
  AddSummary("deleted_vertices." + type, static_cast<int64_t>(ids.size()));
}

void Transaction::AppendEdges(const std::string& edge_key,
                              const std::shared_ptr<arrow::Table>& edges_in) {
  if (edges_in->num_rows() == 0) return;
  auto ei = work_.GetEdgeInfo(edge_key);
  auto schema = EdgeSchema(*ei);
  auto edges = Combine(Conform(edges_in, schema));
  auto& est = work_.edges[edge_key];
  auto ecs = ei->GetChunkSize();
  auto adj_schema = arrow::schema({schema->field(0), schema->field(1)});
  for (const auto& al : AdjLists(*ei)) {
    auto t = al->GetType();
    bool by_src = AlignedBySrc(t);
    auto key_col = by_src ? kSrcCol : kDstCol;
    auto cs = by_src ? ei->GetSrcChunkSize() : ei->GetDstChunkSize();
    auto aligned_type = by_src ? ei->GetSrcType() : ei->GetDstType();
    auto vc = work_.vertices.count(aligned_type) ? work_.vertices.at(aligned_type).vertex_count : 0;
    cp::SortOptions opts({cp::SortKey(key_col), cp::SortKey(by_src ? kDstCol : kSrcCol)});
    auto idx = Unwrap(cp::SortIndices(edges, opts));
    auto sorted = Combine(Unwrap(cp::Take(edges, idx)).table());
    auto keys = ToInt64Vector(sorted->GetColumnByName(key_col));
    auto& as = est.adj[AdjName(t)];
    auto eprefix = DirPrefix(ei->GetPrefix()) + DirPrefix(al->GetPrefix());
    int64_t a = 0;
    while (a < static_cast<int64_t>(keys.size())) {
      int64_t p = keys[a] / cs;
      int64_t b = a;
      while (b < static_cast<int64_t>(keys.size()) && keys[b] / cs == p) ++b;
      auto part = sorted->Slice(a, b - a);
      Level lv;
      int64_t max_seq = -1;
      for (const auto& l : as.parts[p]) max_seq = std::max(max_seq, l.seq);
      lv.seq = max_seq + 1;
      lv.rows = b - a;
      auto uid = "L" + NewUid();
      for (int64_t j = 0; j * ecs < lv.rows; ++j) {
        auto slice = part->Slice(j * ecs, std::min(ecs, lv.rows - j * ecs));
        lv.adj.push_back(NewFile(eprefix + "adj_list/part" + std::to_string(p) + "/" + uid,
                                 "chunk" + std::to_string(j), *Conform(slice, adj_schema)));
        for (const auto& pg : ei->GetPropertyGroups()) {
          lv.groups[pg->GetPrefix()].push_back(
              NewFile(eprefix + DirPrefix(pg->GetPrefix()) + "part" + std::to_string(p) + "/" + uid,
                      "chunk" + std::to_string(j), *Conform(slice, GroupSchema(*pg))));
        }
      }
      if (IsOrdered(t)) {
        auto width = ChunkWidth(vc, cs, p);
        std::vector<int64_t> offsets(width + 1, 0);
        for (int64_t i = a; i < b; ++i) {
          auto local = keys[i] - p * cs;
          if (local >= 0 && local < width) offsets[local + 1]++;
        }
        for (int64_t i = 0; i < width; ++i) offsets[i + 1] += offsets[i];
        auto ot = arrow::Table::Make(arrow::schema({arrow::field(kOffsetCol, arrow::int64())}),
                                     {Int64Array(offsets)});
        lv.offset = NewFile(eprefix + "offset", "chunk" + std::to_string(p), *ot);
      }
      as.parts[p].push_back(std::move(lv));
      a = b;
    }
  }
  touched_.insert(edge_key);
  ops_.insert("append");
  AddSummary("added_edges." + edge_key, edges->num_rows());
}

void Transaction::AppendEdgesByKey(const std::string& edge_key,
                                   const std::shared_ptr<arrow::Table>& edges_in) {
  auto ei = work_.GetEdgeInfo(edge_key);
  auto edges = Combine(edges_in);
  auto lookup = [&](const std::string& vtype) {
    auto vi = work_.GetVertexInfo(vtype);
    std::string pk;
    for (const auto& pg : vi->GetPropertyGroups()) {
      for (const auto& p : pg->GetProperties()) {
        if (p.is_primary && pk.empty()) pk = p.name;
      }
    }
    if (pk.empty()) throw Error("vertex type " + vtype + " has no primary key");
    auto vt = ReadVertices(*ds_, work_, vtype);
    std::unordered_map<std::string, int64_t> m;
    if (vt->num_rows() > 0) {
      auto keys = vt->GetColumnByName(pk)->chunk(0);
      auto ids = ToInt64Vector(vt->GetColumnByName(kVertexIdCol));
      m.reserve(ids.size());
      for (int64_t i = 0; i < vt->num_rows(); ++i) m[CellKey(keys, i)] = ids[i];
    }
    return std::make_pair(m, vi->GetPropertyType(pk).value());
  };
  auto [src_map, src_t] = lookup(ei->GetSrcType());
  auto [dst_map, dst_t] = lookup(ei->GetDstType());
  auto sk = Unwrap(cp::Cast(edges->column(0), DataType::DataTypeToArrowDataType(src_t)))
                .chunked_array();
  auto dk = Unwrap(cp::Cast(edges->column(1), DataType::DataTypeToArrowDataType(dst_t)))
                .chunked_array();
  auto flat = [](const std::shared_ptr<arrow::ChunkedArray>& c) {
    if (c->num_chunks() == 1) return c;
    if (c->num_chunks() == 0) {
      return std::make_shared<arrow::ChunkedArray>(Unwrap(arrow::MakeArrayOfNull(c->type(), 0)));
    }
    return std::make_shared<arrow::ChunkedArray>(Unwrap(arrow::Concatenate(c->chunks())));
  };
  sk = flat(sk);
  dk = flat(dk);
  std::vector<int64_t> s(edges->num_rows()), d(edges->num_rows());
  for (int64_t i = 0; i < edges->num_rows(); ++i) {
    auto ks = CellKey(sk->chunk(0), i), kd = CellKey(dk->chunk(0), i);
    auto is = src_map.find(ks);
    auto id = dst_map.find(kd);
    if (is == src_map.end()) throw Error("unknown source key " + ks + " for " + edge_key);
    if (id == dst_map.end()) throw Error("unknown destination key " + kd + " for " + edge_key);
    s[i] = is->second;
    d[i] = id->second;
  }
  std::vector<std::shared_ptr<arrow::Field>> fields = {arrow::field(kSrcCol, arrow::int64()),
                                                       arrow::field(kDstCol, arrow::int64())};
  std::vector<std::shared_ptr<arrow::ChunkedArray>> cols = {
      std::make_shared<arrow::ChunkedArray>(Int64Array(s)),
      std::make_shared<arrow::ChunkedArray>(Int64Array(d))};
  for (int c = 2; c < edges->num_columns(); ++c) {
    fields.push_back(edges->schema()->field(c));
    cols.push_back(edges->column(c));
  }
  AppendEdges(edge_key, arrow::Table::Make(arrow::schema(fields), cols, edges->num_rows()));
}

void Transaction::DeleteEdges(const std::string& edge_key,
                              const std::shared_ptr<arrow::Table>& targets_in) {
  if (targets_in->num_rows() == 0) return;
  auto ei = work_.GetEdgeInfo(edge_key);
  auto schema = EdgeSchema(*ei);
  auto targets = Combine(Conform(targets_in, schema));
  auto row_key = [&](const arrow::Table& t, int64_t i) {
    std::string k;
    for (int c = 0; c < t.num_columns(); ++c) {
      k += CellKey(t.column(c)->chunk(0), i);
      k += '\x1f';
    }
    return k;
  };
  auto tsrc = ToInt64Vector(targets->GetColumnByName(kSrcCol));
  auto tdst = ToInt64Vector(targets->GetColumnByName(kDstCol));
  auto& est = work_.edges[edge_key];
  for (auto& [adj, as] : est.adj) {
    auto t = AdjFromName(adj);
    bool by_src = AlignedBySrc(t);
    auto cs = by_src ? ei->GetSrcChunkSize() : ei->GetDstChunkSize();
    // part -> multiset of keys
    std::map<int64_t, std::unordered_map<std::string, int64_t>> wanted;
    for (int64_t i = 0; i < targets->num_rows(); ++i) {
      auto p = (by_src ? tsrc[i] : tdst[i]) / cs;
      wanted[p][row_key(*targets, i)]++;
    }
    for (auto& [p, keys] : wanted) {
      auto pit = as.parts.find(p);
      if (pit == as.parts.end()) continue;
      for (auto& lv : pit->second) {
        auto rows = Combine(ReadLevel(*ds_, *ei, lv));
        auto dv = ReadDv(*ds_, lv.dv);
        std::set<int64_t> dead(dv.begin(), dv.end());
        bool changed = false;
        for (int64_t r = 0; r < rows->num_rows(); ++r) {
          if (dead.count(r)) continue;
          auto it = keys.find(row_key(*rows, r));
          if (it == keys.end() || it->second == 0) continue;
          it->second--;
          dead.insert(r);
          changed = true;
        }
        if (changed) {
          std::vector<int64_t> v(dead.begin(), dead.end());
          auto eprefix = DirPrefix(ei->GetPrefix()) + DirPrefix(ei->GetAdjacentList(t)->GetPrefix());
          lv.dv = NewFile(eprefix + "_dv", "part" + std::to_string(p) + "-L" + std::to_string(lv.seq),
                          *DvTable(v));
          lv.dv_count = static_cast<int64_t>(v.size());
        }
      }
    }
  }
  touched_.insert(edge_key);
  ops_.insert("delete");
  AddSummary("deleted_edges." + edge_key, targets->num_rows());
}

int64_t Transaction::Commit(const std::string& operation, const std::string& writer) {
  if (done_) throw Error("transaction already finished");
  if (!HasChanges()) {
    done_ = true;
    return base_->id;
  }
  // manifests for touched types
  for (const auto& t : touched_) {
    if (work_.vertices.count(t) && work_.info->GetVertexInfo(t)) {
      auto& st = work_.vertices[t];
      st.manifest = "_graphar/manifests/" + NewUid() + ".parquet";
      WriteParquetAbs(ds_->Abs(st.manifest),
                      *ManifestTable(VertexRows(*ds_, *work_.GetVertexInfo(t), st)));
      written_.push_back(st.manifest);
    } else if (work_.edges.count(t)) {
      auto& st = work_.edges[t];
      st.manifest = "_graphar/manifests/" + NewUid() + ".parquet";
      WriteParquetAbs(ds_->Abs(st.manifest), *ManifestTable(EdgeRows(*ds_, *work_.GetEdgeInfo(t), st)));
      written_.push_back(st.manifest);
    }
  }
  if (schema_changed_) {
    work_.schema = "_graphar/schema/" + NewUid() + "/" + ds_->name() + ".graph.yml";
    SaveSchemaCopy(*ds_, *work_.info, fs::path(work_.schema).parent_path().string());
  }
  std::string op = operation;
  if (op.empty()) op = ops_.size() == 1 ? *ops_.begin() : "mixed";
  auto base = base_;
  for (int attempt = 0; attempt < 16; ++attempt) {
    Snapshot next = work_;
    next.id = base->id + 1;
    next.parent = base->id;
    next.timestamp_ms = NowMs();
    next.operation = op;
    next.writer = writer;
    next.archive = false;
    next.schema_changed = schema_changed_;
    next.changed.assign(touched_.begin(), touched_.end());
    next.summary.clear();
    for (const auto& [k, v] : summary_) next.summary[k] = std::to_string(v);
    if (PublishSnapshot(*ds_, next)) {
      done_ = true;
      written_.clear();
      return next.id;
    }
    // Lost the race: validate against every snapshot committed since `base`.
    auto latest = ds_->Latest();
    for (int64_t i = base->id + 1; i <= latest; ++i) {
      auto other = ds_->Load(i);
      if (other->schema_changed || schema_changed_) {
        Abort();
        throw ConflictError("conflict with snapshot " + std::to_string(i) + " (schema change)");
      }
      for (const auto& c : other->changed) {
        if (touched_.count(c)) {
          Abort();
          throw ConflictError("conflict with snapshot " + std::to_string(i) + " on type " + c);
        }
      }
    }
    // Rebase: take the newest snapshot, keep our versions of our types.
    auto newest = ds_->Load(latest);
    Snapshot rebased = *newest;
    for (const auto& t : touched_) {
      if (work_.vertices.count(t)) rebased.vertices[t] = work_.vertices[t];
      if (work_.edges.count(t)) rebased.edges[t] = work_.edges[t];
    }
    work_ = std::move(rebased);
    base = newest;
  }
  Abort();
  throw ConflictError("too many commit retries");
}

}  // namespace graphar::v2
