# C++ profiling harness for the #389 / #1098 benchmark

This harness runs the C++ part of the benchmark from apache/incubator-graphar#1098
(the same graph, the same operations and the same answer checks) under profilers,
to find out why the C++ library is slower than the Rust one. It was run on
2026-12-25 on an AWS `c7i.4xlarge` (Xeon 8488C, 16 vCPU, 32 GiB, gp3 disk,
Ubuntu 24.04, kernel 7.0). The library code is commit 97da70d (`main`).

- `ISSUES.md`: the findings as a series of issues, ready to file.
- `results/report.md`: the generated report with every number, table and link.
- `results/sf1/<op>/`, `results/sf10/<op>/`, `results/tuned-sf1/`: the raw data.

## What it measures

The six operations of #1098 (`write_vertices`, `write_edges`, `read_edges`, `csr`,
`neighbors`, `count`), plus two more:
- `read_vertices` reads all vertex properties, including strings.
- `neighbors_api` answers the same question as `neighbors` with the batched library
  call `util::GetVertexNeighbors`.

The data is on the local disk, at scale factors 1 (1M vertices, 10M edges) and 10.
The library runs on cores 0-7, as in the posted numbers.

| what | tool | files in `results/sf1/<op>/` |
|---|---|---|
| throughput, two builds, 3 repeats | the bench in time mode (13 s, the first 3 s not counted), `/usr/bin/time -v` | `throughput.{stock,prof}.N.csv`, `time.*.txt` |
| CPU flamegraph | `perf record -F 2999 -g` (frame pointers), only the measured runs (`--control` fifo) | `cpu.svg`, `cpu.folded`, `perf-report-*.txt`, `perf.data` |
| counters | `perf stat` (c7i.4xlarge has no LLC events) | `perf-stat*.txt` |
| first touch of memory | `perf record -e page-faults -c 1 -g` | `faults.svg/.folded` |
| context switches | `perf record -e sched:sched_switch -g` | `offcpu.svg/.folded` |
| heap | heaptrack, once with `ARROW_DEFAULT_MEMORY_POOL=system` (so Arrow buffers show up) and once with the default pool (mimalloc) | `heaptrack.*.zst` (open with `heaptrack_gui`), `heaptrack.*.txt`, `heap-{allocations,temporary,peak}.*.svg` |
| Arrow pool | `total_bytes_allocated`/`num_allocations` delta of each measured run | `arrow_pool` lines in `perf.out` |
| copies | bpftrace on glibc `__memmove_*`/`__memset_*` inside the measured runs: a size histogram, and stacks for the calls of 4 KiB or more | `memcpy.{copy_bytes,set_bytes}.svg/.folded`, `memcpy.summary.json` |
| syscalls, files | `strace -c` and `strace -e trace=file,desc` | `strace-summary.txt`, `strace-files.txt.gz` |
| RSS over time | `/proc/pid/status` every 10 ms, with the measured windows marked | `rss.png`, `rss.{default,system}.csv` |

There are two builds of the same library:
- **stock**: Arrow 22.0.0 from the Apache apt repository, GraphAr `Release`. This is
  the build of the posted numbers.
- **prof**: Arrow 22.0.0 built from source, everything compiled with
  `-g -fno-omit-frame-pointer`. All the profiles come from this build.

The two builds are within 3% of each other on every operation except
`read_vertices` (-20%), so the profiles are representative. The stock build also
reproduces the posted C++ numbers.

Two experiments go beyond profiling:
- `results/encoding-experiment.txt` (`harness/enc_exp.py`) rewrites one chunk file
  of each kind with pyarrow in several encodings and times one-thread reads and
  writes. `harness/pqmeta.py` dumps the schema and encodings of the files
  (`results/reference-parquet-meta.txt`).
- `results/tuned-sf1/` repeats all the operations with files written with the
  writer options GraphAr already has (`enable_dictionary(false)` and
  DELTA_BINARY_PACKED for the integer columns). The bench takes them from
  `BENCH_PARQUET=tuned`.

## Run it

On a fresh Ubuntu 24.04 machine, with this folder at `~/harness` and the GraphAr
sources at `~/graphar`:

```bash
bash ~/harness/setup.sh          # profilers, Arrow 22 from source (prof), Apache apt repo
bash ~/harness/build.sh          # GraphAr + bench, prof and stock
bash ~/harness/profile.sh 1      # sf1, all operations and all stages (~40 min)
REPEATS=1 STAGES="throughput stat rss perf" bash ~/harness/profile.sh 10
bash ~/harness/tuned.sh 1        # the writer-options experiment (pqmeta.py needs pyarrow in ~/venv)
taskset -c 8-15 ~/venv/bin/python ~/harness/enc_exp.py > ~/results/encoding-experiment.txt
python3 ~/harness/analyze.py ~/results   # report.md and rss.png (needs matplotlib)
```

Other forms: `profile.sh SF op1 op2`, and `STAGES="perf heaptrack"` to run only
some of the stages.

## Changes to the #1098 bench (`harness/bench/bench.cc`)

- `ITERS`/`WARMUP_ITERS`: a fixed number of runs instead of a time.
- The measured runs are the "window". Around it the bench enables perf through
  `PERF_CTL_FD`/`PERF_ACK_FD`, calls `graphar_bench_window(on)` for bpftrace, and
  prints `mark` lines with the RSS. The answer checks run outside the window.
- `graphar_bench_exit()`: bpftrace prints its maps there; `BENCH_MAPS_OUT` saves
  `/proc/self/maps`, so the raw stacks can be symbolized afterwards with addr2line.
- New operations `read_vertices` and `neighbors_api`; `BENCH_PARQUET=tuned`.

## Caveats

- Rust and Java are not measured here. The Rust numbers in the tables are the posted
  ones, from the same instance type and the same files (written by C++ with its
  default options).
- One machine and the local disk only: S3 and HDFS are out of scope (the C++ read
  path fails there, see #1000).
- heaptrack and bpftrace use a small N (2 runs, `count` 20). Their totals are for
  the whole process, but the tables in the report are restricted to the stacks
  under the measured operation.
- Parquet decoding runs on Arrow's thread pool, so those stacks have no GraphAr
  frame. The report lists them as "(no GraphAr frame: thread pool / runtime)".
- `count` gives 27k/s here against 16.8k/s posted, probably the page cache or the
  kernel; the profile is dominated by syscalls either way.
