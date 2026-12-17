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

// GraphAr v2 proof of concept: snapshots, merge-on-read levels, deletion
// vectors and optimistic commits on a local file system.
// See docs/specification/v2-transactions.md.
//
// POC conventions: errors are reported with exceptions (graphar::v2::Error),
// only Parquet data files are supported, only the happy path is covered.

#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "graphar/fwd.h"
#include "graphar/graph_info.h"

namespace arrow {
class Table;
class Schema;
}  // namespace arrow

namespace graphar::v2 {

class Error : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

class ConflictError : public Error {
 public:
  using Error::Error;
};

constexpr const char* kVertexIdCol = "_graphArVertexIndex";
constexpr const char* kSrcCol = "_graphArSrcIndex";
constexpr const char* kDstCol = "_graphArDstIndex";
constexpr const char* kOffsetCol = "_graphArOffset";

std::string EdgeKey(const std::string& src, const std::string& edge,
                    const std::string& dst);

struct VertexChunk {
  std::map<std::string, std::string> groups;  // group prefix -> file
  std::string dv;                             // deletion vector, may be empty
  int64_t dv_count = 0;
};

struct VertexState {
  std::string manifest;
  int64_t vertex_count = 0;
  std::map<int64_t, VertexChunk> chunks;
  int64_t LiveCount() const;
};

struct Level {
  int64_t seq = 0;
  int64_t rows = 0;
  std::vector<std::string> adj;                             // edge chunks
  std::map<std::string, std::vector<std::string>> groups;  // group -> chunks
  std::string offset;                                       // ordered only
  std::string dv;
  int64_t dv_count = 0;
};

struct AdjState {
  std::map<int64_t, std::vector<Level>> parts;  // part -> levels
};

struct EdgeState {
  std::string manifest;
  std::map<std::string, AdjState> adj;  // adj list type name -> state
  int64_t LiveCount() const;            // from the first adj list
};

struct Snapshot {
  int64_t id = 0;
  int64_t parent = -1;
  int64_t timestamp_ms = 0;
  std::string operation;
  std::string writer;
  std::string schema;  // relative path of the schema copy graph yml
  bool archive = false;
  std::vector<std::string> changed;  // types changed by this commit
  bool schema_changed = false;
  std::map<std::string, std::string> summary;
  std::shared_ptr<GraphInfo> info;
  std::map<std::string, VertexState> vertices;  // vertex type -> state
  std::map<std::string, EdgeState> edges;       // EdgeKey -> state

  std::shared_ptr<VertexInfo> GetVertexInfo(const std::string& type) const;
  std::shared_ptr<EdgeInfo> GetEdgeInfo(const std::string& edge_key) const;
};

class Transaction;

class Dataset : public std::enable_shared_from_this<Dataset> {
 public:
  // `path` is the dataset root directory or its <name>.graph.yml.
  static std::shared_ptr<Dataset> Open(const std::string& path);
  // Adopt an existing v1 dataset as snapshot 0 without copying data.
  static std::shared_ptr<Dataset> InitFromV1(const std::string& graph_yml);
  // Create an empty v2 dataset (snapshot 0 has no types).
  static std::shared_ptr<Dataset> Create(const std::string& root,
                                         const std::string& name);
  // Open if it exists, otherwise create.
  static std::shared_ptr<Dataset> OpenOrCreate(const std::string& root,
                                               const std::string& name);

  const std::string& root() const { return root_; }
  const std::string& name() const { return name_; }
  std::string Abs(const std::string& rel) const;

  int64_t Latest() const;
  std::shared_ptr<const Snapshot> Load(int64_t id = -1) const;
  std::vector<std::shared_ptr<const Snapshot>> History() const;
  std::unique_ptr<Transaction> Begin(int64_t base = -1);
  // Rewrite every part that has more than one level or a deletion vector
  // into a single level. Returns the new snapshot id (or the latest one if
  // nothing had to be done).
  int64_t Compact(const std::string& writer = "libgraphar");

 private:
  std::string root_;
  std::string name_;
  mutable std::map<int64_t, std::shared_ptr<const Snapshot>> cache_;
  friend class Transaction;
};

// Logical reads (merge-on-read in the library).
// Vertices: _graphArVertexIndex + all properties in schema order.
// With include_deleted, deleted vertices are returned too (row i = id i) and
// their ids are stored in *deleted.
std::shared_ptr<arrow::Table> ReadVertices(const Dataset& ds,
                                           const Snapshot& snap,
                                           const std::string& type,
                                           bool include_deleted = false,
                                           std::vector<int64_t>* deleted = nullptr);
// Edges: _graphArSrcIndex, _graphArDstIndex + all edge properties.
// `adj_list` empty: ordered_by_source if present, otherwise the first one.
std::shared_ptr<arrow::Table> ReadEdges(const Dataset& ds,
                                        const Snapshot& snap,
                                        const std::string& edge_key,
                                        const std::string& adj_list = "");
std::shared_ptr<arrow::Schema> VertexSchema(const VertexInfo& info);
std::shared_ptr<arrow::Schema> EdgeSchema(const EdgeInfo& info);

class Transaction {
 public:
  Transaction(std::shared_ptr<Dataset> ds, std::shared_ptr<const Snapshot> base);
  ~Transaction();

  const Snapshot& base() const { return *base_; }
  // Working state: base + this transaction's changes (read your own writes).
  const Snapshot& state() const { return work_; }
  const Dataset& dataset() const { return *ds_; }
  bool HasChanges() const { return !touched_.empty() || schema_changed_; }

  void CreateVertexType(const std::string& type,
                        const std::vector<Property>& props,
                        int64_t chunk_size = 1024);
  void CreateEdgeType(const std::string& src, const std::string& edge,
                      const std::string& dst,
                      const std::vector<Property>& props,
                      int64_t chunk_size = 4096, bool directed = true);
  // Appends rows (columns matched by name; missing ones are null).
  // Returns the id of the first appended vertex.
  int64_t AppendVertices(const std::string& type,
                         const std::shared_ptr<arrow::Table>& rows);
  // Copy-on-write update: `values` has one row per id; its columns are the
  // properties to set.
  void UpdateVertices(const std::string& type, const std::vector<int64_t>& ids,
                      const std::shared_ptr<arrow::Table>& values);
  void DeleteVertices(const std::string& type, const std::vector<int64_t>& ids);
  // `edges`: _graphArSrcIndex, _graphArDstIndex + properties (by name).
  void AppendEdges(const std::string& edge_key,
                   const std::shared_ptr<arrow::Table>& edges);
  // `edges`: first column = source primary key, second = destination primary
  // key, the others are properties (by name).
  void AppendEdgesByKey(const std::string& edge_key,
                        const std::shared_ptr<arrow::Table>& edges);
  // Value-based delete: one matching live edge per row, in every adj list.
  void DeleteEdges(const std::string& edge_key,
                   const std::shared_ptr<arrow::Table>& edges);

  // Returns the new snapshot id. Throws ConflictError on a conflict.
  int64_t Commit(const std::string& operation = "",
                 const std::string& writer = "libgraphar");
  void Abort();

  void SetOperationHint(const std::string& op) { op_hint_ = op; }
  void AddSummary(const std::string& key, int64_t delta);

  // Internal helpers, public for the compaction code.
  void ReplaceParts(const std::string& edge_key, const std::string& adj,
                    const std::map<int64_t, std::vector<Level>>& parts);
  std::string NewFile(const std::string& rel_dir, const std::string& stem,
                      const arrow::Table& table);

 private:
  std::shared_ptr<Dataset> ds_;
  std::shared_ptr<const Snapshot> base_;
  Snapshot work_;
  std::set<std::string> touched_;
  bool schema_changed_ = false;
  bool done_ = false;
  std::vector<std::string> written_;
  std::string op_hint_;
  std::map<std::string, int64_t> summary_;
  std::set<std::string> ops_;
};

}  // namespace graphar::v2
