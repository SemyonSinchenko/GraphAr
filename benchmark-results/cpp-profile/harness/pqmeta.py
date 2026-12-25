#!/usr/bin/env python3
"""Parquet schema, encodings and sizes of one chunk file of each kind.
Usage: pqmeta.py GRAPH_PREFIX   (needs pyarrow; on Ubuntu 24.04 use a venv)"""
import pyarrow.parquet as pq, sys
base = sys.argv[1]
for f in ["edge/person_knows_person/ordered_by_source/adj_list/part0/chunk0",
          "edge/person_knows_person/ordered_by_source/since/part0/chunk0",
          "edge/person_knows_person/ordered_by_source/offset/chunk0",
          "vertex/person/properties/chunk0"]:
    m = pq.ParquetFile(base + f).metadata
    print("==", f, "rows", m.num_rows, "row_groups", m.num_row_groups, "created_by", m.created_by,
          "footer bytes", m.serialized_size)
    print(str(m.schema).strip())
    rg = m.row_group(0)
    for i in range(rg.num_columns):
        c = rg.column(i)
        print("  ", c.path_in_schema, c.compression, c.encodings, "comp", c.total_compressed_size,
              "uncomp", c.total_uncompressed_size, "dict_page", c.dictionary_page_offset is not None)
