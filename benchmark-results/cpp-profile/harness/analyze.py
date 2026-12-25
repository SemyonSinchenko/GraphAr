#!/usr/bin/env python3
"""Offline analysis of the cpp-profile results.

Usage: analyze.py RESULTS_DIR   (e.g. results/, containing sf1/, sf10/)
Writes RESULTS_DIR/report.md and RESULTS_DIR/<sf>/<op>/rss.png.
"""
import collections
import glob
import gzip
import json
import os
import re
import statistics
import sys

ROOT = sys.argv[1]
OPS = ["write_vertices", "write_edges", "read_vertices", "read_edges", "csr", "neighbors", "neighbors_api", "count"]
UNIT = {"write_vertices": "M vertices/s", "write_edges": "M edges/s", "read_edges": "M edges/s", "read_vertices": "M vertices/s",
        "csr": "M edges/s", "neighbors": "vertices/s", "neighbors_api": "vertices/s", "count": "counts/s"}
# posted in apache/incubator-graphar#389 (c7i.4xlarge, local disk, sf1)
POSTED = {"write_vertices": (3.35, 10.0), "write_edges": (2.96, 11.5), "read_edges": (29.2, 33.0),
          "csr": (40.1, 359), "neighbors": (102, 671), "count": (16775, 18294)}
WARMUP_S = 3.0


def scale(op, per_s):
    return per_s / 1e6 if UNIT[op].startswith("M") else per_s


def runs(path):
    out = []
    for line in open(path):
        p = line.strip().split(",")
        if p[0] == "run":
            out.append((int(p[2]), int(p[3]), p[4] == "1"))
    return out


def throughput(path, op):
    """Median rate over the runs that start after the warm-up."""
    t, rates = 0.0, []
    for took, items, ok in runs(path):
        if t >= WARMUP_S * 1e6 and ok:
            rates.append(items / (took / 1e6))
        t += took
    if not rates:  # long runs: take all but the first
        rr = [items / (took / 1e6) for took, items, ok in runs(path)][1:]
        rates = rr
    return scale(op, statistics.median(rates)) if rates else None


def time_v(path):
    d = {}
    for line in open(path):
        k, _, v = line.strip().rpartition(": ")
        d[k] = v
    return d


def perf_stat(path):
    d = {}
    if not os.path.exists(path):
        return d
    for line in open(path):
        m = re.match(r"\s*([\d,.]+|<not supported>)\s+(msec )?([\w-]+)", line)
        if m and m.group(1)[0].isdigit():
            d[m.group(3)] = float(m.group(1).replace(",", ""))
        m = re.match(r"\s*([\d.]+) seconds (time elapsed|user|sys)", line)
        if m:
            d[m.group(2)] = float(m.group(1))
    return d


def pool_lines(path):
    out = []
    if os.path.exists(path):
        for line in open(path):
            p = line.strip().split(",")
            if p[0] == "arrow_pool":
                out.append({"backend": p[1], "bytes": int(p[3]), "allocs": int(p[5]), "max": int(p[7])})
    return out


def short(sym):
    """Strip template and argument lists from a demangled frame."""
    s = sym
    for _ in range(10):
        n = re.sub(r"<[^<>]*>", "", s)
        n = re.sub(r"\([^()]*\)", "", n)
        if n == s:
            break
        s = n
    s = s.replace("[clone .constprop.0]", "").replace("[clone .isra.0]", "")
    s = re.sub(r"\s+", " ", s).strip()
    return s[:120]


def folded(path):
    rows = []
    if os.path.exists(path):
        for line in open(path):
            stack, _, n = line.rstrip("\n").rpartition(" ")
            try:
                rows.append((stack.split(";"), float(n)))
            except ValueError:
                pass
    return rows


def top_self(rows, n=15):
    tot = sum(c for _, c in rows) or 1
    agg = collections.Counter()
    for frames, c in rows:
        agg[short(frames[-1])] += c
    return [(k, v / tot) for k, v in agg.most_common(n)], tot


def top_incl(rows, pattern, n=25):
    """Inclusive share of frames whose name matches pattern (counted once per stack)."""
    tot = sum(c for _, c in rows) or 1
    agg = collections.Counter()
    rx = re.compile(pattern)
    for frames, c in rows:
        seen = set()
        for f in frames:
            s = short(f)
            if rx.search(s) and s not in seen:
                seen.add(s)
                agg[s] += c
    return [(k, v / tot) for k, v in agg.most_common(n)]


OPFRAME = {"write_vertices": r"Bench::WriteVertices", "write_edges": r"Bench::WriteEdges",
           "read_edges": r"Bench::ReadEdges", "read_vertices": r"Bench::ReadVertices", "csr": r"Bench::Csr", "neighbors": r"Bench::Neighbors$",
           "neighbors_api": r"Bench::NeighborsApi", "count": r"Bench::CountOnce"}
# bytes of raw data one item stands for (see the README of #1098)
ITEM_BYTES = {"read_vertices": 25, "write_vertices": 25, "write_edges": 24, "read_edges": 24, "csr": 16}


def in_op(rows, op):
    """Only the stacks under the measured operation (no setup, no checks).
    Work done on Arrow's thread pool has no Bench frame: it is kept when the
    stack holds no Bench frame at all."""
    rx = re.compile(OPFRAME[op])
    out = []
    for frames, c in rows:
        names = [short(f) for f in frames]
        has_bench = any(n.startswith("Bench::") for n in names)
        if any(rx.search(n) for n in names) or not has_bench:
            if op not in ("read_edges", "read_vertices") and any(
                    n.endswith("Right") or "Right " in n for n in names if n.startswith("Bench::")):
                continue
            out.append((frames, c))
    return out


def by_api_frame(rows, n=12):
    """Attribute every stack to (innermost graphar:: frame, the frame right below it)."""
    tot = sum(c for _, c in rows) or 1
    agg = collections.Counter()
    for frames, c in rows:
        names = [short(f) for f in frames]
        idx = None
        for i in range(len(names) - 1, -1, -1):
            if names[i].startswith("graphar::") and not re.search(r"Status|GenericToStatus|Result", names[i]):
                idx = i
                break
        if idx is None:
            for i in range(len(names) - 1, -1, -1):
                if names[i].startswith("Bench::"):
                    idx = i
                    break
        if idx is None:
            key = "(no GraphAr frame: thread pool / runtime) -> " + (names[-1] if names else "?")
        else:
            below = next((x for x in names[idx + 1:] if not re.search(r"Status|GenericToStatus|operator$|^std::", x)), "(self)")
            key = f"{names[idx]} -> {below}"
        agg[key[:160]] += c
    return [(k, v / tot, v) for k, v in agg.most_common(n)]


def categories(rows):
    """Coarse buckets of CPU time by the innermost recognizable frame."""
    rules = [
        ("zstd (de)compress", r"ZSTD|zstd"),
        ("memcpy/memmove", r"__memmove|__memcpy|memcpy"),
        ("memset / page zeroing", r"__memset|clear_page|memset"),
        ("page faults (kernel)", r"asm_exc_page_fault|do_user_addr_fault|handle_mm_fault"),
        ("malloc/free", r"^malloc|^free|_int_malloc|_int_free|mi_|je_|cfree|operator new|operator delete"),
        ("parquet dictionary encoder", r"DictEncoder|ScalarMemoTable|HashTable"),
        ("parquet encode", r"parquet::.*Encoder|PutValue|RleBitPackedEncoder|BitWriter|WriteBatch|ColumnWriter"),
        ("parquet decode", r"parquet::.*Decoder|DecodeArrow|RleBitPackedDecoder|BitReader|ReadRecord|RecordReader"),
        ("arrow sort/take", r"SortIndices|Take|Sort|radix|std::__introsort|std::__insertion"),
        ("arrow dataset/acero scan", r"arrow::dataset|arrow::acero|Scanner|ExecPlan"),
        ("thread pool / futex", r"futex|ThreadPool|pthread_cond|condition_variable|SerialExecutor"),
        ("filesystem syscalls", r"openat|__libc_open|read$|pread|fsync|__libc_write|sys_write|sys_read|statx|getdents|fstat|__close|entry_SYSCALL|do_syscall_64|syscall_exit|exit_to_user_mode|__x64_sys"),
        ("yaml/info parsing", r"Yaml|yaml|GraphInfo::Load|VertexInfo::Load|EdgeInfo::Load"),
        ("bench harness", r"^Bench::|edge_term|csr_term|vertex_term"),
    ]
    tot = sum(c for _, c in rows) or 1
    agg = collections.Counter()
    for frames, c in rows:
        cat = "other"
        for depth, f in enumerate(reversed(frames)):  # innermost first
            s = short(f)
            for name, rx in rules:
                if name == "bench harness" and depth > 0:
                    continue  # only the bench's own (self) time
                if name == "filesystem syscalls" and depth > 6:
                    continue
                if re.search(rx, s):
                    cat = name
                    break
            if cat != "other":
                break
        agg[cat] += c
    return [(k, v / tot) for k, v in agg.most_common()]


def heaptrack_summary(path):
    d = {}
    if os.path.exists(path):
        for line in open(path):
            for key in ("calls to allocation functions", "temporary memory allocations",
                        "peak heap memory consumption", "peak RSS (including heaptrack overhead)",
                        "total memory leaked"):
                if line.startswith(key + ":"):
                    d[key] = line.split(":", 1)[1].strip()
    return d


def strace_summary(path, n=8):
    rows = []
    if os.path.exists(path):
        for line in open(path):
            p = line.split()
            if len(p) >= 5 and re.match(r"^[\d.]+$", p[0]) and p[-1] != "total":
                calls = int(p[3])
                rows.append((p[-1], calls))
    rows.sort(key=lambda r: -r[1])
    return rows[:n]


def strace_files(path):
    """Per-window file statistics from strace -f -tt: opens per distinct path, bytes read."""
    opens = collections.Counter()
    reads = collections.Counter()
    if not os.path.exists(path):
        return {}
    with gzip.open(path, "rt") as f:
        for line in f:
            m = re.search(r'openat\(AT_FDCWD, "([^"]+)"', line)
            if m and "/data/" in m.group(1):
                opens[m.group(1)] += 1
            m = re.search(r"(pread64|read)\((\d+), .*\) = (\d+)$", line)
            if m:
                reads[m.group(1)] += int(m.group(3))
    return {"opens_data": sum(opens.values()), "distinct_data_paths": len(opens),
            "max_open_same_path": max(opens.values()) if opens else 0,
            "most_opened": opens.most_common(3), "read_bytes": dict(reads)}


def rss_plot(d, op, sf):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return None
    fig, ax = plt.subplots(figsize=(10, 3.2))
    any_ = False
    for pool, color in (("default", "#1f77b4"), ("system", "#d62728")):
        csv = os.path.join(d, f"rss.{pool}.csv")
        if not os.path.exists(csv):
            continue
        rows = [l.strip().split(",") for l in open(csv)][1:]
        if not rows:
            continue
        t0 = float(rows[0][0])
        ax.plot([float(r[0]) - t0 for r in rows], [int(r[1]) / 1024 for r in rows],
                color=color, lw=1, label=f"RSS, {pool} pool")
        marks = [l.strip().split(",") for l in open(os.path.join(d, f"rss.{pool}.marks"))]
        start = None
        for m in marks:
            if m[1] == "start":
                start = float(m[2]) - t0
            elif start is not None:
                ax.axvspan(start, float(m[2]) - t0, color=color, alpha=0.08)
                start = None
        any_ = True
    if not any_:
        return None
    ax.set_xlabel("seconds since start (shaded: measured window)")
    ax.set_ylabel("MiB")
    ax.set_title(f"C++ {op}, sf{sf}: RSS over time")
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    out = os.path.join(d, "rss.png")
    fig.savefig(out, dpi=110)
    plt.close(fig)
    return out


def mib(x):
    return f"{x / 2**20:.1f}"


def main():
    rep = ["# C++ profiling report\n",
           "Generated by `harness/analyze.py` from the raw files next to this report.\n"]
    tuned = os.path.join(ROOT, "tuned-sf1")
    if os.path.isdir(tuned):
        rep.append("\n## Experiment: existing writer options (no dictionary, DELTA_BINARY_PACKED ints), sf1\n")
        rep.append("Same bench (stock build), files written with `BENCH_PARQUET=tuned`; the reads read a copy "
                   "of the graph written that way. Sizes: " + "; ".join(
                       f"{l.split()[1].rstrip('/').split('/')[-1]} {int(l.split()[0]) / 1e6:.1f} MB"
                       for l in open(os.path.join(tuned, "sizes.txt"))) + "\n")
        rep.append("| op | unit | default options | tuned options | speed-up |\n|---|---|---:|---:|---:|")
        for op in OPS:
            base = [throughput(p, op) for p in sorted(glob.glob(f"{ROOT}/sf1/{op}/throughput.stock.*.csv"))]
            new = [throughput(p, op) for p in sorted(glob.glob(f"{tuned}/{op}.*.csv"))]
            base = [x for x in base if x]
            new = [x for x in new if x]
            if base and new:
                b, n = statistics.median(base), statistics.median(new)
                rep.append(f"| {op} | {UNIT[op]} | {b:.3g} | {n:.3g} | {n / b:.2f}x |")
    enc = os.path.join(ROOT, "encoding-experiment.txt")
    if os.path.exists(enc):
        rep.append("\n## Experiment: encodings of single chunk files (pyarrow, single thread)\n\n```\n"
                   + open(enc).read() + "```\n")
    for sfdir in sorted(glob.glob(os.path.join(ROOT, "sf*"))):
        sf = os.path.basename(sfdir)[2:]
        rep.append(f"\n## Scale factor {sf}\n")
        # ---- throughput
        rep.append("\n### Throughput (median of repeats; runs after 3 s of warm-up)\n")
        rep.append("| op | unit | stock (apt Arrow) | prof (FP build) | posted C++ | posted Rust | max RSS MiB (stock) | CPU util (stock) |")
        rep.append("|---|---|---:|---:|---:|---:|---:|---:|")
        for op in OPS:
            d = os.path.join(sfdir, op)
            if not os.path.isdir(d):
                continue
            vals = {}
            for b in ("stock", "prof"):
                v = [throughput(p, op) for p in sorted(glob.glob(f"{d}/throughput.{b}.*.csv"))]
                v = [x for x in v if x]
                vals[b] = f"{statistics.median(v):.3g}" if v else ""
            tv = [time_v(p) for p in sorted(glob.glob(f"{d}/time.stock.*.txt"))]
            rss = max((int(t.get("Maximum resident set size (kbytes)", 0)) for t in tv), default=0)
            cpu = tv[0].get("Percent of CPU this job got", "") if tv else ""
            posted = POSTED.get(op, ("", "")) if sf == "1" else ("", "")
            rep.append(f"| {op} | {UNIT[op]} | {vals['stock']} | {vals['prof']} | {posted[0]} | {posted[1]} | {rss / 1024:.0f} | {cpu} |")
        # ---- per op details
        for op in OPS:
            d = os.path.join(sfdir, op)
            if not os.path.isdir(d):
                continue
            rep.append(f"\n### {op} (sf{sf})\n")
            ps = perf_stat(f"{d}/perf-stat.txt")
            hw = perf_stat(f"{d}/perf-stat-hw.txt")
            pools = pool_lines(f"{d}/perf.out") or pool_lines(f"{d}/perf-stat.out") or pool_lines(f"{d}/rss.default.out")
            if ps:
                ipc = hw.get("instructions", 0) / hw["cycles"] if hw.get("cycles") else 0
                rep.append(f"- perf stat (whole process, incl. setup): task-clock {ps.get('task-clock', 0):.0f} ms, "
                           f"elapsed {ps.get('time elapsed', 0):.2f} s, ctx-switches {ps.get('context-switches', 0):.0f}, "
                           f"page-faults {ps.get('page-faults', 0):.0f}, IPC {ipc:.2f}")
            if pools:
                p = pools[-1]
                items = {"read_vertices": 1e6, "write_vertices": 1e6, "write_edges": 1e7, "read_edges": 1e7, "csr": 1e7}.get(op)
                if items:
                    items *= float(sf)
                    rep.append(f"- Arrow pool bytes allocated per item: {p['bytes'] / items:.1f} B "
                               f"(raw item size ~{ITEM_BYTES[op]} B)")
                rep.append(f"- Arrow pool ({p['backend']}) per measured run: {mib(p['bytes'])} MiB allocated in "
                           f"{p['allocs']} allocations; pool high-water mark {mib(p['max'])} MiB")
            rp = f"{d}/rss.default.marks"
            if os.path.exists(rp):
                ms = [l.strip().split(",") for l in open(rp)]
                if ms:
                    rep.append(f"- RSS at window start {int(ms[0][4]) / 1024:.0f} MiB; process VmHWM at last window end "
                               f"{int(ms[-1][6]) / 1024:.0f} MiB (default pool)")
            ms = f"{d}/rss.system.marks"
            if os.path.exists(ms):
                m2 = [l.strip().split(",") for l in open(ms)]
                if m2:
                    rep.append(f"- same with ARROW_DEFAULT_MEMORY_POOL=system: start {int(m2[0][4]) / 1024:.0f} MiB, "
                               f"VmHWM {int(m2[-1][6]) / 1024:.0f} MiB")
            for pool in ("system", "default"):
                h = heaptrack_summary(f"{d}/heaptrack.{pool}.txt")
                if h:
                    rep.append(f"- heaptrack ({pool} pool, whole process): " + "; ".join(f"{k} {v}" for k, v in h.items()))
            mj = f"{d}/memcpy.summary.json"
            if os.path.exists(mj):
                s = json.load(open(mj))
                rep.append(f"- libc memcpy/memmove in window: {s.get('copy_n', 0)} calls, {mib(s.get('copy_total', 0))} MiB; "
                           f"memset: {s.get('set_n', 0)} calls, {mib(s.get('set_total', 0))} MiB")
            st = strace_summary(f"{d}/strace-summary.txt")
            if st:
                rep.append("- syscalls (whole process, small N): " + ", ".join(f"{k} {v}" for k, v in st))
            sf_ = strace_files(f"{d}/strace-files.txt.gz")
            if sf_:
                rep.append(f"- file access (whole process, small N): {sf_['opens_data']} opens of data files, "
                           f"{sf_['distinct_data_paths']} distinct, most opened: "
                           + ", ".join(f"`{os.path.relpath(p, '/data')}` x{n}" for p, n in sf_["most_opened"]))
            cpu = folded(f"{d}/cpu.folded")
            if cpu:
                rep.append("\nCPU by category (innermost recognizable frame):\n")
                rep.append("| category | share |\n|---|---:|")
                for k, v in categories(cpu):
                    if v >= 0.005:
                        rep.append(f"| {k} | {v:.1%} |")
                top, _ = top_self(cpu)
                rep.append("\nTop self functions:\n")
                rep.append("| function | self |\n|---|---:|")
                for k, v in top:
                    rep.append(f"| `{k}` | {v:.1%} |")
                inc = top_incl(cpu, r"^graphar::|^Bench::")
                rep.append("\nInclusive time of GraphAr (and bench) frames:\n")
                rep.append("| frame | inclusive |\n|---|---:|")
                for k, v in inc[:20]:
                    rep.append(f"| `{k}` | {v:.1%} |")
            for name, title, unit in (("cpu", "CPU samples", "samples"),
                                      ("memcpy.copy_bytes", "memcpy/memmove bytes (calls >= 4 KiB)", "bytes"),
                                      ("memcpy.set_bytes", "memset bytes (calls >= 4 KiB)", "bytes"),
                                      ("faults", "page faults (first touch of memory)", "faults"),
                                      ("heap-allocations.system", "heap allocation calls (system pool)", "calls"),
                                      ("heap-peak.system", "heap bytes at the peak (system pool)", "bytes"),
                                      ("heap-temporary.system", "temporary allocations (system pool)", "calls"),
                                      ("offcpu", "context switches", "switches")):
                rows = folded(f"{d}/{name}.folded")
                rows = in_op(rows, op)
                if rows:
                    tot = sum(c for _, c in rows)
                    rep.append(f"\n{title}, only the measured operation (total {tot:,.0f} {unit}), "
                               f"by innermost GraphAr frame -> callee:\n")
                    rep.append("| GraphAr frame -> callee | share | " + unit + " |\n|---|---:|---:|")
                    for k, v, c in by_api_frame(rows):
                        rep.append(f"| `{k}` | {v:.1%} | {c:,.0f} |")
            png = rss_plot(d, op, sf)
            if png:
                rep.append(f"\n![RSS]({os.path.relpath(png, ROOT)})\n")
            rep.append("\nFlamegraphs: " + ", ".join(
                f"[{os.path.basename(p)}]({os.path.relpath(p, ROOT)})" for p in sorted(glob.glob(f"{d}/*.svg"))))
    open(os.path.join(ROOT, "report.md"), "w").write("\n".join(rep) + "\n")
    print("wrote", os.path.join(ROOT, "report.md"))


main()
