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

// Smoke test of the GraphAr v2 POC library: graphar_v2_smoke <empty dir>

#include <filesystem>
#include <iostream>

#include "arrow/api.h"
#include "graphar/v2/v2.h"

using namespace graphar::v2;

#define EXPECT(cond)                                                     \
  do {                                                                   \
    if (!(cond)) {                                                       \
      std::cerr << "FAILED: " #cond " at line " << __LINE__ << "\n";     \
      return 1;                                                          \
    }                                                                    \
  } while (0)

static std::shared_ptr<arrow::Table> People(int64_t from, int64_t n) {
  arrow::Int64Builder id;
  arrow::StringBuilder name;
  for (int64_t i = from; i < from + n; ++i) {
    (void)id.Append(i * 10);
    (void)name.Append("p" + std::to_string(i));
  }
  auto schema = arrow::schema({arrow::field("id", arrow::int64()),
                               arrow::field("name", arrow::utf8())});
  return arrow::Table::Make(schema, {id.Finish().ValueOrDie(), name.Finish().ValueOrDie()});
}

int main(int argc, char** argv) {
  if (argc < 2) return 2;
  std::filesystem::remove_all(argv[1]);
  auto ds = Dataset::Create(argv[1], "smoke");
  {
    auto txn = ds->Begin();
    txn->CreateVertexType("person",
                          {graphar::Property("id", graphar::int64(), true, false),
                           graphar::Property("name", graphar::string())},
                          4);
    txn->CreateEdgeType("person", "knows", "person",
                        {graphar::Property("w", graphar::int64())}, 3);
    txn->AppendVertices("person", People(0, 6));
    auto edges = [] {
      arrow::Int64Builder s, d, w;
      for (auto [a, b] : std::vector<std::pair<int, int>>{{0, 1}, {0, 2}, {1, 2}, {5, 0}, {4, 5}}) {
        (void)s.Append(a * 10);
        (void)d.Append(b * 10);
        (void)w.Append(a + b);
      }
      auto schema = arrow::schema({arrow::field("src", arrow::int64()),
                                   arrow::field("dst", arrow::int64()),
                                   arrow::field("w", arrow::int64())});
      return arrow::Table::Make(schema, {s.Finish().ValueOrDie(), d.Finish().ValueOrDie(),
                                         w.Finish().ValueOrDie()});
    }();
    txn->AppendEdgesByKey("person_knows_person", edges);
    std::cout << "commit -> " << txn->Commit() << "\n";
  }
  auto s1 = ds->Load();
  EXPECT(s1->id == 1);
  EXPECT(ReadVertices(*ds, *s1, "person")->num_rows() == 6);
  EXPECT(ReadEdges(*ds, *s1, "person_knows_person")->num_rows() == 5);
  EXPECT(ReadEdges(*ds, *s1, "person_knows_person", "ordered_by_dest")->num_rows() == 5);
  {
    auto txn = ds->Begin();
    txn->AppendVertices("person", People(6, 3));  // fills chunk 1, starts chunk 2
    auto vals = arrow::Table::Make(arrow::schema({arrow::field("name", arrow::utf8())}),
                                   {[] {
                                     arrow::StringBuilder b;
                                     (void)b.Append("renamed");
                                     return b.Finish().ValueOrDie();
                                   }()});
    txn->UpdateVertices("person", {1}, vals);
    txn->DeleteVertices("person", {3});
    auto del = ReadEdges(*ds, *s1, "person_knows_person")->Slice(0, 1);
    txn->DeleteEdges("person_knows_person", del);
    std::cout << "commit -> " << txn->Commit() << "\n";
  }
  auto s2 = ds->Load();
  auto v = ReadVertices(*ds, *s2, "person");
  EXPECT(v->num_rows() == 8);
  EXPECT(ReadEdges(*ds, *s2, "person_knows_person")->num_rows() == 4);
  EXPECT(ReadEdges(*ds, *s2, "person_knows_person", "ordered_by_dest")->num_rows() == 4);
  // time travel
  EXPECT(ReadVertices(*ds, *ds->Load(1), "person")->num_rows() == 6);
  // concurrent commits on different types rebase, on the same type conflict
  {
    auto a = ds->Begin();
    auto b = ds->Begin();
    a->AppendVertices("person", People(100, 1));
    b->AppendVertices("person", People(200, 1));
    a->Commit();
    bool conflict = false;
    try {
      b->Commit();
    } catch (const ConflictError& e) {
      conflict = true;
      std::cout << "expected conflict: " << e.what() << "\n";
    }
    EXPECT(conflict);
  }
  auto before = ReadEdges(*ds, *ds->Load(), "person_knows_person")->num_rows();
  auto c = ds->Compact();
  auto sc = ds->Load(c);
  EXPECT(ReadEdges(*ds, *sc, "person_knows_person")->num_rows() == before);
  for (const auto& [adj, as] : sc->edges.at("person_knows_person").adj) {
    for (const auto& [p, levels] : as.parts) EXPECT(levels.size() == 1 && levels[0].dv.empty());
  }
  std::cout << "OK, latest snapshot " << ds->Latest() << "\n";
  return 0;
}
