#!/usr/bin/env python3
"""bpftrace -f json output -> folded stacks (one file per stack map) + summary.
Usage: bt_fold.py JSON OUT_PREFIX [MAPS]
With MAPS (a copy of /proc/<pid>/maps), frames bpftrace could not symbolize are
resolved with addr2line against the mapped files (which must have symbols)."""
import json, sys, re, subprocess, collections
src, prefix = sys.argv[1], sys.argv[2]
maps_file = sys.argv[3] if len(sys.argv) > 3 else None

regions = []
if maps_file:
    for line in open(maps_file):
        p = line.split()
        if len(p) >= 6 and p[5].startswith("/"):
            lo, hi = (int(x, 16) for x in p[0].split("-"))
            regions.append((lo, hi, int(p[2], 16), p[5]))


def locate(addr):
    for lo, hi, off, path in regions:
        if lo <= addr < hi:
            return path, addr - lo + off
    return None, None


maps = {}
for line in open(src):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try:
        o = json.loads(line)
    except ValueError:
        continue
    if o.get("type") in ("map", "hist", "stats", "value"):
        for k, v in o["data"].items():
            if v not in ({}, [], None, 0) or k not in maps:
                maps[k] = v

# collect unresolved addresses per file
FRAME = re.compile(r"^([0-9a-f]+)\s+(.*?)(\+\d+)?\s+\(([^()]*)\)$")
need = collections.defaultdict(set)
parsed = {}
for name, val in maps.items():
    if isinstance(val, dict) and val and any("\n" in k for k in val):
        for stack in val:
            frames = []
            for fr in stack.strip("\n").split("\n"):
                fr = fr.strip()
                if not fr:
                    continue
                m = FRAME.match(fr)
                if not m:
                    frames.append(("sym", fr))
                    continue
                addr, sym = int(m.group(1), 16), m.group(2)
                if sym.startswith("0x") or sym.startswith("[unknown]") or not sym:
                    path, off = locate(addr)
                    if path:
                        # return addresses point after the call: -1 for the call site
                        need[path].add(max(off - 1, 0))
                        frames.append(("off", path, max(off - 1, 0)))
                    else:
                        frames.append(("sym", hex(addr)))
                else:
                    frames.append(("sym", sym))
            parsed[stack] = frames

# resolve file offsets: ELF virtual address = file offset for these PIE/.so
# files only if the segment is mapped at its offset; use the ELF program
# headers to translate offset -> vaddr.
def load_segments(path):
    segs = []
    try:
        out = subprocess.run(["readelf", "-lW", path], capture_output=True, text=True).stdout
    except FileNotFoundError:
        return segs
    for line in out.splitlines():
        p = line.split()
        if p and p[0] == "LOAD":
            off, vaddr, filesz = int(p[1], 16), int(p[2], 16), int(p[4], 16)
            segs.append((off, vaddr, filesz))
    return segs


resolved = {}
for path, offs in need.items():
    segs = load_segments(path)
    offs = sorted(offs)
    vaddrs = []
    for o in offs:
        va = o
        for off, vaddr, filesz in segs:
            if off <= o < off + filesz:
                va = o - off + vaddr
                break
        vaddrs.append(va)
    try:
        out = subprocess.run(["addr2line", "-f", "-C", "-e", path] + [hex(v) for v in vaddrs],
                             capture_output=True, text=True).stdout.splitlines()
    except FileNotFoundError:
        out = []
    for i, o in enumerate(offs):
        fn = out[2 * i] if 2 * i < len(out) else "??"
        resolved[(path, o)] = fn if fn != "??" else f"[{path.split('/')[-1]}+{o:#x}]"

summary = {}
for name, val in maps.items():
    n = name.lstrip("@")
    if isinstance(val, dict) and val and any("\n" in k for k in val):
        with open(f"{prefix}.{n}.folded", "w") as f:
            for stack, v in val.items():
                names = []
                for fr in parsed[stack]:
                    s = fr[1] if fr[0] == "sym" else resolved.get((fr[1], fr[2]), "?")
                    names.append(s.replace(";", ":"))
                f.write(";".join(reversed(names)) + f" {v}\n")
    else:
        summary[n] = val
json.dump(summary, open(f"{prefix}.summary.json", "w"), indent=1)
