# C++ performance: the issues

Each issue below has the same parts: what was seen (numbers from
`results/report.md`, with the files they come from), the cause in the code, a
proposal, and the effect we can expect. Every issue can be checked again with the
harness in this folder (`README.md`). The numbers are for scale factor 1 on an AWS
c7i.4xlarge, single process, local disk, Arrow 22.0.0, library at 97da70d.

The issues are ordered by the gain we can expect. #0 is the umbrella issue that
links them.

---

## #0 [C++] Performance: the C++ library is 1.1–9× behind the Rust one in the #389 benchmark (umbrella)

The benchmark of #1098, rerun on a c7i.4xlarge with profilers (flamegraphs, heaptrack,
bpftrace on memcpy/memset, strace, RSS over time). The full report and the harness:
<link to the gist or branch with benchmark-results/cpp-profile>.

| sf1, local disk | C++ now | C++ with the writer options of #1 | Rust (posted) |
|---|---:|---:|---:|
| write vertices, M/s | 3.33 | 7.14 | 10.0 |
| write edges, M/s | 2.85 | 4.14 | 11.5 |
| read all edges, M/s | 28.9 | 67.8 | 33.0 |
| build CSR, M edges/s | 39.4 | 82.7 | 359 (8 threads) |
| neighbors, vertices/s | 98 | 253 | 671 |
| neighbors through `util::GetVertexNeighbors`, vertices/s | 166 | 618 | – |
| count, counts/s | 27 200 | 27 200 | 18 294 |

(The Rust reads are of the files C++ wrote with its default options, so the
"with #1" column is not like for like with Rust. It shows how much of the gap comes
from the file format choices of the writer.)

Where the time goes:
- **Writing**: the Parquet dictionary encoder on unique columns (45% of
  write_vertices, 18% of write_edges) and the generic two-key Arrow sort (44% of
  write_edges).
- **Reading**: ZSTD decompression is 50–80% of every read. How much there is to
  decompress depends on the encodings the writer chose (#1), on columns that are
  read but not needed (#5), and on whole files read to get a few rows (#7).
- **Per file**: the Dataset API on every single-file read (#4) and re-reading the
  count files (#6).

Issues:
- #1 writer: no dictionary and DELTA_BINARY_PACKED for the GraphAr index columns
- #2 writer: write the index columns as required (non-null)
- #3 writer: an O(n) counting sort instead of the generic Arrow sort for the edges
- #4 reader: no Dataset scanner for plain single-file reads
- #5 reader: read only the columns asked for (CSR, neighbors)
- #6 metadata: do not re-read the count files and rebuild the FileSystem on every call
- #7 neighbors/seek: do not decode whole offset and adjacency files for one vertex
- #8 vertex writer: AddIndexColumn reserves the wrong size and materializes the whole index
- #9 readers: no parallel or prefetched decoding of chunks

---

## #1 [C++][Writer] Default Parquet options: turn off the dictionary and use DELTA_BINARY_PACKED for the GraphAr index columns

**Seen**
- write_vertices: **44.5% of CPU in the dictionary encoder** (`DictEncoderImpl::Put`,
  `ScalarMemoTable`, `HashTable::Lookup/CompareEntry`), 26.5% in ZSTD. Each write of
  1M vertices clears 332 MiB with memset, and 97.6% of that is
  `DictEncoderImpl::Put → HashTable::Insert` growing the memo table. The Arrow pool hands out 511 bytes per vertex; a vertex is about 25 bytes
  of data. Files: `sf1/write_vertices/cpu.svg`, `memcpy.set_bytes.svg`.
- write_edges: 17.8% of CPU in the dictionary encoder, and 98.7% of the 1.6 GiB
  cleared by memset per write of 10M edges is the encoder's hash table.
- The files (`results/reference-parquet-meta.txt`, made with `harness/pqmeta.py`): every column has
  `RLE_DICTIONARY` with a fallback to `PLAIN`, including the unique or monotonic
  ones: `_graphArVertexIndex`, `id` (the primary key), `_graphArSrcIndex` (sorted),
  `_graphArDstIndex`, `_graphArOffset` (monotonic).
- One chunk written in other encodings (`encoding-experiment.txt`, pyarrow, one
  thread):

  | adjacency chunk, 524 288 edges | size | write | read |
  |---|---:|---:|---:|
  | as C++ writes it (dictionary, nullable) | 2.34 MB | 31.9 ms | 9.0 ms |
  | no dictionary | 1.83 MB | 16.9 ms | 8.5 ms |
  | no dictionary, DELTA_BINARY_PACKED for the integers | **1.40 MB** | **8.4 ms** | **3.0 ms** |

- The whole benchmark with options that **exist already** (`enable_dictionary(false)`,
  `column_encoding` DELTA_BINARY_PACKED for the integer columns; `results/tuned-sf1`):
  write_vertices 2.14×, write_edges 1.45×, read_vertices 1.74×, read_edges 2.35×,
  csr 2.10×, neighbors 2.58×, neighbors_api 3.73×. The data is 40% smaller
  (99.7 → 60.3 MB).

**Cause**
`WriterOptions::getParquetWriterProperties()` (`cpp/src/graphar/writer_util.cc:39`)
only sets ZSTD. Everything else is Parquet's default, which tries a dictionary for
every column. For unique values this builds and grows a hash table, then gives up
after `dictionary_pagesize_limit` and falls back to PLAIN.

**Proposal**
The library knows what its own columns are, so it can choose for them, unless the
user has set the column explicitly:
- `_graphArVertexIndex`, `_graphArSrcIndex`, `_graphArDstIndex`, `_graphArOffset`:
  `disable_dictionary(col)` and `encoding(col, DELTA_BINARY_PACKED)`.
- The primary key property (`is_primary: true`): `disable_dictionary(col)`.
- All other properties keep the dictionary (low cardinality is common there).

DELTA_BINARY_PACKED is a standard Parquet encoding, and parquet-mr, arrow-rs and
Spark read it. Add a round-trip test, and a cross-language check with the readers
of #1098.

**Expected**: the measured 1.5–3.7×, smaller files, and far less memory churn on
writes.

---

## #2 [C++][Writer] Write `_graphArSrcIndex`, `_graphArDstIndex` and `_graphArOffset` as required (non-null) columns

**Seen**
- The Parquet schema has `optional int64 _graphArSrcIndex/_graphArDstIndex/_graphArOffset`
  (only `_graphArVertexIndex` is `required`). The writer encodes definition levels
  that are all 1, and every reader decodes them.
- read_edges: `LevelsToBitmap` 4.3% and `RunGetSpaced` 1.8% of CPU; 22.5% of the
  large copies are in `TypedRecordReader::ReadSpacedForOptional`. csr: 3.9% and 2.5%.

**Cause**
`getOffsetTable` builds the offset field with the default `nullable=true`
(`cpp/src/graphar/arrow/chunk_writer.cc:932`). The src/dst fields keep the
nullability of the input table, and Arrow tables are nullable unless declared
otherwise.

**Proposal**: write these columns with non-nullable fields. A non-zero `null_count()`
on them is already an error, and checking it is O(1). Readers are not affected,
since the logical type stays int64.

**Expected**: small on its own (pyarrow measures ≤5% per chunk). It removes the
spaced decode path, and it goes with #1.

---

## #3 [C++][Writer] EdgeChunkWriter::sortTable: an O(n) counting sort instead of the generic two-key Arrow table sort

**Seen** (write_edges, 10M edges in 16 vertex chunks)
- **44% of CPU** in `arrow::compute::SortIndices → TableSorter → RadixRecordBatchSorter`
  (stable `std::__move_merge` on two keys), plus 4% in `Take`.
- **2.93M of the 3.42M allocation calls** are temporary, and 99.4% of those come
  from `EdgeChunkWriter::sortTable` (heaptrack, system pool). The Arrow pool hands
  out 2.6 GiB per write of 10M edges (272 bytes per edge).
- 11.7% of the large copies are inside the sorter.
- The bench itself splits the input by vertex chunk first, because
  `SortAndWriteTable` takes one vertex chunk at a time. That costs one more full
  copy of the input and +240 MB RSS (VmHWM 578 MiB for 240 MB of edges).

**Cause**
`sortTable` (`cpp/src/graphar/arrow/chunk_writer.cc:971`) sorts by (src, dst) with
the generic `SortIndices`, then `Take`s every column. `getOffsetTable` (:911) then
scans the sorted column once more to build the offsets.

**Proposal**
Inside one vertex chunk the sort key is in a known range
`[chunk * size, (chunk + 1) * size)`, so:
1. Histogram of `src - chunk_start` (one pass). Its prefix sum **is** the offset
   table, so `getOffsetTable` is no longer needed.
2. One stable scatter of the row indices (or of the columns themselves).
3. To keep the order of #1059 (rows with the same src ordered by dst, so separately
   written adjacency and property tables agree): sort each bucket by dst. Buckets
   are small (10 edges on average here); a radix sort can handle the heavy ones.

Optional: accept a table that is not split by vertex chunk and do the split in the
same counting pass. That saves callers (and the bench) a copy of the input.

**Expected**: if the sort gets ~10× cheaper, write_edges gets ~1.7× faster on its own
(Amdahl). Together with #1 it would reach about 3×. The temporary allocations go
away almost entirely.

---

## #4 [C++][Reader] FileSystem::ReadFileToTable: no Dataset scanner for plain single-file reads

**Seen**
- strace: **every chunk file is opened twice and its footer read twice**: once by
  `FileSystemDatasetFactory::Make/Finish` (inspect), once by the scan
  (`results/sf1/read_edges/strace-files.txt.gz`).
- read_edges: `ReadFileToTable → AsyncScanner::ToTable` and `DatasetFactory::Finish`
  make 50% of all allocation calls. Every decode is handed to Arrow's thread pool,
  even though the read is sequential (thread switches, and stacks without a GraphAr
  frame).
- The scanner returns each 524 288-row chunk as ~128K-row batches. A user who wants
  contiguous arrays (the bench does `CombineChunks`) has to copy: **50% of the large
  memcpy bytes of read_edges** (~200 MB per pass over 10M edges) are this
  concatenation.
- Strings are cast to `large_utf8` with a copy of the offsets and a `ValidateFull()`
  on each chunk (`CastToLargeOffsetArray`, `cpp/src/graphar/filesystem.cc:204`).

**Cause**
`FileSystem::ReadFileToTable(path, type, FilterOptions)`
(`cpp/src/graphar/filesystem.cc:162`) is used by the adjacency, offset and edge
property readers. It always builds a `FileSystemDatasetFactory` and a `Scanner`,
even with no filter and no projection. The other overload (:116), which the vertex
reader V2 uses, already reads through `parquet::arrow::FileReader` directly.

**Proposal**
- With no filter, read Parquet with `parquet::arrow::FileReader` (columns projected,
  one chunk per row group, `use_threads` configurable), as the overload at :116
  already does. Keep the Dataset path only for filter pushdown, CSV and JSON.
- Open the file once: build the reader on the `RandomAccessFile`, reuse the
  metadata.
- Make the `large_utf8` cast opt-in, or do it only where vineyard needs it. Without
  a cast, the offsets are not copied.

**Expected**: less overhead per file (one open, one footer, no scanner, about half
the allocations), and a contiguous result, so users do not copy. On sf1 reads that
is 5–10% of CPU plus the user-side concatenation; for small chunks and object
stores (two GETs for the footer) it is much more.

---

## #5 [C++][Reader] Adjacency readers: read only the columns asked for (CSR, neighbors)

**Seen**
- `AdjListArrowChunkReader::GetChunk` always decodes `_graphArSrcIndex` and
  `_graphArDstIndex`. A CSR (and `seek_src` + neighbors) needs only the destination
  column and the offsets.
- Reading only the dst column of an adjacency chunk takes 6.9 ms against 9.0 ms for
  the whole chunk (pyarrow, `encoding-experiment.txt`).
- csr: 51.6% of CPU in ZSTD, part of it for the src column, which is thrown away.
- There is no library call for CSR/CSC: users put it together chunk by chunk and copy
  every chunk into their own arrays. That is the bench's `indices->insert`:
  160 MB of memmove per two CSR builds.

**Cause**: `AdjListArrowChunkReader::GetChunk` (`cpp/src/graphar/arrow/chunk_reader.cc:666`)
calls `ReadFileToTable(path, file_type)` with no projection.

**Proposal**
- A column selection on `AdjListArrowChunkReader` (for example "neighbors only"),
  passed down as a projection (with #4).
- A bulk call such as `util::ReadCsr(edge_info, prefix, adj_list_type, …)` that
  fills caller-provided offset and neighbor buffers chunk by chunk. No Arrow table
  per chunk and no extra copy, and it can be parallel (#9).

**Expected**: ~25% less decoding for CSR and neighbors, and no user-side copy. With
#9 the CSR build can scale with cores, as the Rust one does.

---

## #6 [C++][Reader] Do not re-read the count files, and do not rebuild the FileSystem on every helper call

**Seen**
- count (vertex count plus 16 edge counts): the CPU is syscalls and malloc. For
  each count file: `FileSystemFromUriOrPath` (URI parse plus a new
  `LocalFileSystem`), `openat`, 2× `fstat`, `read`, `close`, and ~20 heap
  allocations (708k allocation calls for 35.7k files). At sf10 it drops to 3 000
  counts/s, linear in the number of vertex chunks.
- read_edges: an `edge_countN` file is opened 1.5 times for each chunk file that is read.
  `AdjListArrowChunkReader::GetChunk` calls `util::GetEdgeNum` on every chunk load
  (`cpp/src/graphar/arrow/chunk_reader.cc:670`, `:1062` for properties).
  `next_chunk → initOrUpdateEdgeChunkNum` (:763) reads the same file again.
- neighbors: two `edge_count` reads per vertex.

**Cause**: every `util::` helper (`cpp/src/graphar/reader_util.cc:578–654`, also :186,
:420, :468) does `FileSystemFromUriOrPath(prefix)` and reads the file anew. The
readers hold an `fs_` but do not pass it, and they do not keep the counts they have
read.

**Proposal**
- Overloads of the helpers that take a `FileSystem` (the readers pass `fs_`).
- Readers keep the vertex count and the edge count of each vertex chunk once read
  (the files do not change while a reader reads them). `GetChunk` uses the
  `chunk_num_` it has already.
- `util::GetEdgeNums(prefix, edge_info, adj_list_type)` returns all the vertex
  chunks in one call.

**Expected**: count does about 10× fewer allocations and does nothing but the read
syscalls; ~5% less on reads with many small chunks. On object stores this saves one
request per chunk.

---

## #7 [C++][Reader] seek_src and GetVertexNeighbors decode whole offset and adjacency files to answer one vertex

**Seen**
- neighbors (100 vertices per run, from few edges to very many): 98 vertices/s, Rust
  671. The Arrow pool hands out **16 MB per vertex**. strace: each vertex opens its
  offset chunk twice, its adjacency chunk twice and its `edge_count` twice. 61% of
  CPU is ZSTD of whole chunks.
- The batched `util::GetVertexNeighbors` (neighbors_api) gives 166/s: it groups by
  vertex chunk, but **95% of its large copies** (724 MB per 2×100 vertices) come
  from reading the whole neighbor column of a chunk and then slicing a few rows.
  80% of its CPU is ZSTD.

**Cause**
- `AdjListArrowChunkReader::seek_src` (`cpp/src/graphar/arrow/chunk_reader.cc:581`)
  calls `util::GetAdjListOffsetOfVertex` (`reader_util.cc:393`) on every seek. That
  reads and decodes the **whole offset file** (65 537 values) through the Dataset
  path to get two values, even when the previous seek was in the same vertex chunk.
- `ReadOffsetArray`/`ReadNeighborArray` (`reader_util.cc:46`, `:82`) read the whole
  file or column and then `Slice`.

**Proposal**
- Keep the decoded offset array of the current vertex chunk in
  `AdjListArrowChunkReader` (and in the batched path), and seek in memory.
- Read only the pages that hold the rows asked for: write the Parquet page index
  (`enable_write_page_index`) with moderate page sizes. On read, use the
  OffsetIndex to choose pages (or row ranges, where the Arrow version allows it).
  Fallback: smaller row groups for adjacency chunks.
- Document `GetNeighbors`/`util::GetVertexNeighbors` as the way to look up
  neighbors, rather than `seek_src` + `GetChunk`.

**Expected**: with #1 neighbors_api already reaches 618/s (Rust 671). Reading pages
instead of whole files should give another large factor for vertices with few edges.

---

## #8 [C++][Writer] VertexPropertyWriter::AddIndexColumn reserves the chunk size but appends the whole table

**Seen**: write_vertices: 80% of the page faults (first touch) in the measured run
are in `AddIndexColumn`. The index column of the whole input (8 MB at sf1, 80 MB at
sf10) is built by appending one value at a time into a builder that keeps growing.

**Cause**: `cpp/src/graphar/arrow/chunk_writer.cc:404` does
`array_builder.Reserve(chunk_size)` and then appends `table->num_rows()` values. The
column is made for the whole table before the table is cut into chunks.

**Proposal**: make the index per chunk, while writing, with an `Int64Array` filled in
one go (`iota` into a buffer of exactly the chunk length, or one per-chunk slice of
a buffer). At least reserve `num_rows`.

**Expected**: small CPU gain (~1%), fewer page faults, and a peak memory that no
longer grows with the input.

---

## #9 [C++][Reader] No parallel or prefetched decoding of chunks

**Seen**: every read operation runs at 93–99% of one core (`/usr/bin/time`, CPU
utilization), and 50–80% of it is ZSTD. Chunks are decoded one after another. The
decode runs on Arrow's thread pool but is always waited for at once
(`offcpu.svg`).

**Proposal**: an opt-in `ExecContext`/thread count for the chunk readers and for the
bulk calls of #5. Prefetch the next chunk (or the next N) while the user works on
the current one. Decode CSR chunks in parallel into disjoint ranges of the output,
since the offsets give the positions.

**Expected**: reads, CSR and full-graph scans scale with cores (the Rust CSR uses
8 threads for its 359 M edges/s).
