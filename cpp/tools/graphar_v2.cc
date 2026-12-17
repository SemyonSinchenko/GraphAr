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

// graphar-v2: inspect and maintain GraphAr v2 datasets (POC).

#include <iostream>
#include <string>

#include "arrow/api.h"
#include "arrow/pretty_print.h"
#include "graphar/v2/v2.h"

using namespace graphar::v2;

namespace {

void Usage() {
  std::cerr << R"(usage: graphar-v2 <command> ...

  init     <graph.yml>                 adopt a v1 dataset as snapshot 0 (no copy)
  log      <dataset>                   list snapshots
  show     <dataset> [snapshot]        types, counts, parts and levels of a snapshot
  files    <dataset> [snapshot]        every physical file referenced by a snapshot
  cat      <dataset> <type> [snapshot] [limit]
                                       logical rows of a vertex type or an edge type
                                       (edge type = <src>_<edge>_<dst>)
  compact  <dataset>                   merge levels and apply deletion vectors

<dataset> is the dataset root directory or its <name>.graph.yml.
)";
}

int64_t SnapArg(int argc, char** argv, int i) {
  return argc > i ? std::stoll(argv[i]) : -1;
}

void PrintTable(const arrow::Table& t, int64_t limit) {
  auto shown = t.Slice(0, std::min(limit, t.num_rows()));
  for (int c = 0; c < shown->num_columns(); ++c) {
    std::cout << (c ? "\t" : "") << shown->schema()->field(c)->name();
  }
  std::cout << "\n";
  auto combined = shown->CombineChunks().ValueOrDie();
  for (int64_t r = 0; r < combined->num_rows(); ++r) {
    for (int c = 0; c < combined->num_columns(); ++c) {
      auto col = combined->column(c);
      std::string v = "NULL";
      if (col->num_chunks() > 0 && !col->chunk(0)->IsNull(r)) {
        v = col->chunk(0)->GetScalar(r).ValueOrDie()->ToString();
      }
      std::cout << (c ? "\t" : "") << v;
    }
    std::cout << "\n";
  }
  std::cout << "(" << t.num_rows() << " rows";
  if (t.num_rows() > limit) std::cout << ", " << limit << " shown";
  std::cout << ")\n";
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    Usage();
    return 2;
  }
  std::string cmd = argv[1];
  try {
    if (cmd == "init") {
      auto ds = Dataset::InitFromV1(argv[2]);
      std::cout << "initialized " << ds->root() << " as GraphAr v2, snapshot 0\n";
      return 0;
    }
    auto ds = Dataset::Open(argv[2]);
    if (cmd == "log") {
      for (const auto& s : ds->History()) {
        std::cout << "snapshot " << s->id << "  parent " << s->parent << "  "
                  << s->operation << "  by " << s->writer << "  at " << s->timestamp_ms
                  << "\n";
        if (!s->changed.empty()) {
          std::cout << "    changed:";
          for (const auto& c : s->changed) std::cout << " " << c;
          std::cout << "\n";
        }
        for (const auto& [k, v] : s->summary) std::cout << "    " << k << ": " << v << "\n";
      }
    } else if (cmd == "show") {
      auto s = ds->Load(SnapArg(argc, argv, 3));
      std::cout << "snapshot " << s->id << " (" << s->operation << ", schema " << s->schema
                << ")\n";
      for (const auto& [t, st] : s->vertices) {
        std::cout << "vertex " << t << ": " << st.vertex_count << " ids, " << st.LiveCount()
                  << " live, " << st.chunks.size() << " chunks, manifest " << st.manifest
                  << "\n";
        for (const auto& [k, ch] : st.chunks) {
          std::cout << "  chunk " << k << ":";
          for (const auto& [g, p] : ch.groups) std::cout << " [" << g << "] " << p;
          if (!ch.dv.empty()) std::cout << "  dv(" << ch.dv_count << ") " << ch.dv;
          std::cout << "\n";
        }
      }
      for (const auto& [t, st] : s->edges) {
        std::cout << "edge " << t << ": " << st.LiveCount() << " live, manifest "
                  << st.manifest << "\n";
        for (const auto& [adj, as] : st.adj) {
          for (const auto& [p, levels] : as.parts) {
            std::cout << "  " << adj << " part " << p << ": " << levels.size() << " level(s)";
            for (const auto& lv : levels) {
              std::cout << "  [L" << lv.seq << " " << lv.rows << " rows";
              if (!lv.dv.empty()) std::cout << ", dv " << lv.dv_count;
              std::cout << "]";
            }
            std::cout << "\n";
          }
        }
      }
    } else if (cmd == "files") {
      auto s = ds->Load(SnapArg(argc, argv, 3));
      std::cout << "_graphar/snapshots/ (snapshot " << s->id << ")\n" << s->schema << "\n";
      for (const auto& [t, st] : s->vertices) {
        std::cout << st.manifest << "\n";
        for (const auto& [k, ch] : st.chunks) {
          for (const auto& [g, p] : ch.groups) std::cout << p << "\n";
          if (!ch.dv.empty()) std::cout << ch.dv << "\n";
        }
      }
      for (const auto& [t, st] : s->edges) {
        std::cout << st.manifest << "\n";
        for (const auto& [adj, as] : st.adj) {
          for (const auto& [p, levels] : as.parts) {
            for (const auto& lv : levels) {
              for (const auto& f : lv.adj) std::cout << f << "\n";
              for (const auto& [g, fs] : lv.groups) {
                for (const auto& f : fs) std::cout << f << "\n";
              }
              if (!lv.offset.empty()) std::cout << lv.offset << "\n";
              if (!lv.dv.empty()) std::cout << lv.dv << "\n";
            }
          }
        }
      }
    } else if (cmd == "cat") {
      if (argc < 4) {
        Usage();
        return 2;
      }
      std::string type = argv[3];
      auto s = ds->Load(SnapArg(argc, argv, 4));
      int64_t limit = argc > 5 ? std::stoll(argv[5]) : 20;
      std::shared_ptr<arrow::Table> t;
      if (s->vertices.count(type) || s->info->GetVertexInfo(type)) {
        t = ReadVertices(*ds, *s, type);
      } else {
        t = ReadEdges(*ds, *s, type);
      }
      PrintTable(*t, limit);
    } else if (cmd == "compact") {
      auto id = ds->Compact("graphar-v2 cli");
      std::cout << "latest snapshot after compaction: " << id << "\n";
    } else {
      Usage();
      return 2;
    }
  } catch (const std::exception& e) {
    std::cerr << "error: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
