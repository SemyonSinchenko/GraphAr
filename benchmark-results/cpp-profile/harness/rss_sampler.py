#!/usr/bin/env python3
"""Runs a command and samples its RSS (VmRSS, RssAnon, RssFile) every 10 ms.
Writes <out>.csv (t, rss_kb, anon_kb, file_kb, threads) and copies the command's
stderr "mark" lines (window start/stop, CLOCK_MONOTONIC) to <out>.marks."""
import subprocess, sys, time, threading, os
out, cmd = sys.argv[1], sys.argv[2:]
marks = open(out + ".marks", "w")
p = subprocess.Popen(cmd, stderr=subprocess.PIPE, text=True)
def pump():
    for line in p.stderr:
        if line.startswith("mark,"):
            marks.write(line); marks.flush()
        else:
            sys.stderr.write(line)
t = threading.Thread(target=pump); t.start()
with open(out + ".csv", "w") as f:
    f.write("t,rss_kb,anon_kb,file_kb,threads\n")
    while p.poll() is None:
        now = time.monotonic()
        try:
            v = {}
            for line in open(f"/proc/{p.pid}/status"):
                k, _, rest = line.partition(":")
                if k in ("VmRSS", "RssAnon", "RssFile", "Threads"):
                    v[k] = rest.split()[0]
            f.write(f"{now:.4f},{v.get('VmRSS',0)},{v.get('RssAnon',0)},{v.get('RssFile',0)},{v.get('Threads',0)}\n")
        except (FileNotFoundError, ProcessLookupError):
            break
        time.sleep(0.01)
t.join()
sys.exit(p.wait())
