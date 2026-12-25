#!/usr/bin/env python3
# How much do the column encodings/nullability the C++ writer picks cost?
# Rewrites one adjacency chunk, one offset chunk and one vertex chunk in a few
# variants and times single-threaded read and write (pyarrow, same Parquet C++).
# Usage: taskset -c 8-15 python enc_exp.py   (reads /data/sf1/reference/)
import pyarrow as pa, pyarrow.parquet as pq, time, io, statistics
base = "/data/sf1/reference/"
def bench(fn, n=15):
    ts = []
    for _ in range(n):
        t = time.perf_counter(); fn(); ts.append(time.perf_counter() - t)
    return statistics.median(ts) * 1e3
def required(t):
    return t.cast(pa.schema([f.with_nullable(False) for f in t.schema]))
files = {"adj": "edge/person_knows_person/ordered_by_source/adj_list/part0/chunk0",
         "offset": "edge/person_knows_person/ordered_by_source/offset/chunk0",
         "vertex": "vertex/person/properties/chunk0"}
for name, f in files.items():
    t = pq.read_table(base + f, use_threads=False)
    cols = list(t.column_names)
    ints = {c: "DELTA_BINARY_PACKED" for c in cols if pa.types.is_integer(t.schema.field(c).type)}
    variants = {
        "as written (C++ default: dict, nullable)": (t, dict(use_dictionary=True)),
        "required (non-null)": (required(t), dict(use_dictionary=True)),
        "required + no dict": (required(t), dict(use_dictionary=False)),
        "required + DELTA_BINARY_PACKED ints, no dict": (required(t), dict(use_dictionary=False, column_encoding=ints)),
    }
    if name == "adj":
        variants["required + DELTA src, no-dict dst"] = (required(t), dict(use_dictionary=False, column_encoding={"_graphArSrcIndex": "DELTA_BINARY_PACKED"}))
        variants["read dst column only (as written)"] = None
    print("==", name, t.num_rows, "rows")
    for vname, v in variants.items():
        if v is None:
            buf = open(base + f, "rb").read()
            r = bench(lambda: pq.read_table(io.BytesIO(buf), columns=["_graphArDstIndex"], use_threads=False))
            print(f"  {vname:48s} read {r:7.2f} ms")
            continue
        tt, kw = v
        sink = io.BytesIO()
        w = bench(lambda: pq.write_table(tt, io.BytesIO(), compression="zstd", **kw), 7)
        pq.write_table(tt, sink, compression="zstd", **kw); buf = sink.getvalue()
        r = bench(lambda: pq.read_table(io.BytesIO(buf), use_threads=False))
        print(f"  {vname:48s} size {len(buf)/1e6:6.2f} MB  write {w:7.2f} ms  read {r:7.2f} ms")
