#!/bin/bash
# Collects, for every operation of the C++ bench:
#   throughput (both builds, time mode, as in the posted numbers) + /usr/bin/time -v
#   perf stat, perf record (CPU flamegraph), page-fault flamegraph, off-CPU (sched) flamegraph
#   heaptrack (system pool, so Arrow buffers are seen too), Arrow pool counters
#   bpftrace: bytes copied by memcpy/memmove and memset, by stack
#   strace: syscall counts and file accesses
#   RSS timeline
# Usage: profile.sh SF [ops...]   (results in ~/results/sf$SF)
set -uo pipefail
SF=${1:-1}; shift || true
OPS=${*:-"write_vertices write_edges read_edges csr neighbors neighbors_api count"}
H=$HOME/harness; FG=$HOME/FlameGraph
R=$HOME/results/sf$SF; mkdir -p $R
D=/data/sf$SF
CPUS=${CPUS:-0-7}
REPEATS=${REPEATS:-3}
SECONDS_TOTAL=${SECONDS_TOTAL:-13}
STAGES=${STAGES:-"throughput stat perf faults offcpu heaptrack memcpy strace rss"}
LIBC=$(ldconfig -p | awk '/libc.so.6 .*x86-64/{print $NF; exit}')
VERTICES=$(python3 -c "print(int(float('$SF')*1000000))")
export VERTICES GRAPH=$H/graph DATA=$D/reference/ OUT=$D/out/
log() { echo "== $(date +%T) $*" | tee -a $R/progress.log; }
# iterations inside the profiling window, per op (sf1); scaled down for big sf
iters() {
  local n
  case $1 in
    write_vertices) n=10;; write_edges) n=3;; read_edges) n=10;; read_vertices) n=10;; csr) n=10;;
    neighbors) n=3;; neighbors_api) n=10;; count) n=300;;
  esac
  [ "$2" = small ] && case $1 in count) n=20;; neighbors) n=1;; *) n=2;; esac
  python3 -c "import math;print(max(1, int($n / max(1.0, float('$SF')))))"
}
B() { echo /opt/graphar-$1/bin/bench; }

sudo sysctl -q kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
sudo mkdir -p $D && sudo chown $USER $D
if [ ! -f $D/reference/vertex/person/vertex_count ]; then
  log "generate reference sf$SF"
  OUT=$D/reference/ /usr/bin/time -v $(B prof) generate > $R/generate.out 2> $R/generate.time
fi
log check; $(B prof) check | tee $R/check.out

for op in $OPS; do
  O=$R/$op; mkdir -p $O; rm -rf $D/out; mkdir -p $D/out
  N=$(iters $op big); NS=$(iters $op small)
  for st in $STAGES; do case $st in
  throughput)
    for build in stock prof; do for rep in $(seq 1 $REPEATS); do
      log "$op throughput $build #$rep"
      SECONDS_TOTAL=$SECONDS_TOTAL /usr/bin/time -v -o $O/time.$build.$rep.txt taskset -c $CPUS $(B $build) $op \
        > $O/throughput.$build.$rep.csv 2> $O/throughput.$build.$rep.err
    done; done;;
  stat)
    log "$op perf stat (N=$N)"
    ITERS=$N perf stat -d -d -e task-clock,context-switches,cpu-migrations,page-faults,major-faults,minor-faults \
      -o $O/perf-stat.txt -- taskset -c $CPUS $(B prof) $op > $O/perf-stat.out 2>&1
    ITERS=$N perf stat -e cycles,instructions,branches,branch-misses,cache-references,cache-misses,L1-dcache-load-misses,LLC-load-misses,dTLB-load-misses \
      -o $O/perf-stat-hw.txt -- taskset -c $CPUS $(B prof) $op > /dev/null 2>&1 ;;
  perf)
    log "$op perf record (N=$N)"
    rm -f $HOME/.ctl $HOME/.ack; mkfifo $HOME/.ctl $HOME/.ack
    exec {CTL}<>$HOME/.ctl {ACK}<>$HOME/.ack
    ITERS=$N PERF_CTL_FD=$CTL PERF_ACK_FD=$ACK perf record -F 2999 -g -D -1 --control fd:$CTL,$ACK \
      -o $O/perf.data -- taskset -c $CPUS $(B prof) $op > $O/perf.out 2> $O/perf.err
    exec {CTL}>&- {ACK}>&-
    perf script -i $O/perf.data 2>/dev/null | $FG/stackcollapse-perf.pl > $O/cpu.folded
    $FG/flamegraph.pl --title "C++ $op sf$SF: CPU" --width 1800 $O/cpu.folded > $O/cpu.svg
    perf report -i $O/perf.data --no-children --stdio --percent-limit 0.3 2>/dev/null | grep -v '^$' | head -400 > $O/perf-report-self.txt
    perf report -i $O/perf.data --children --stdio -g none --percent-limit 1 2>/dev/null | grep -v '^$' | head -300 > $O/perf-report-children.txt
    perf report -i $O/perf.data --no-children --stdio --sort dso -g none 2>/dev/null | grep -v '^$' | head -60 > $O/perf-report-dso.txt
    perf report -i $O/perf.data --no-children --stdio --sort comm,tid -g none 2>/dev/null | grep -v '^$' | head -60 > $O/perf-report-threads.txt ;;
  faults)
    log "$op page faults (N=$N)"
    rm -f $HOME/.ctl $HOME/.ack; mkfifo $HOME/.ctl $HOME/.ack
    exec {CTL}<>$HOME/.ctl {ACK}<>$HOME/.ack
    ITERS=$N PERF_CTL_FD=$CTL PERF_ACK_FD=$ACK perf record -e page-faults -c 1 -g -D -1 --control fd:$CTL,$ACK \
      -o $O/faults.data -- taskset -c $CPUS $(B prof) $op > /dev/null 2>&1
    exec {CTL}>&- {ACK}>&-
    perf script -i $O/faults.data 2>/dev/null | $FG/stackcollapse-perf.pl > $O/faults.folded
    $FG/flamegraph.pl --title "C++ $op sf$SF: page faults (first touch of memory)" --countname faults --colors mem --width 1800 $O/faults.folded > $O/faults.svg
    rm -f $O/faults.data ;;
  offcpu)
    log "$op off-cpu (N=$N)"
    # as root (tracepoint), with the control fifos opened inside the root shell
    ITERS=$N sudo -E bash -c 'rm -f /tmp/rctl /tmp/rack; mkfifo /tmp/rctl /tmp/rack; exec {CTL}<>/tmp/rctl {ACK}<>/tmp/rack;
      PERF_CTL_FD=$CTL PERF_ACK_FD=$ACK perf record -e sched:sched_switch -g -D -1 --control fd:$CTL,$ACK \
      -o '$O'/offcpu.data -- taskset -c '$CPUS' '$(B prof)' '$op'' > /dev/null 2>&1
    sudo chown $USER $O/offcpu.data
    perf script -i $O/offcpu.data 2>/dev/null | $FG/stackcollapse-perf.pl > $O/offcpu.folded
    $FG/flamegraph.pl --title "C++ $op sf$SF: context switches (count)" --countname switches --colors io --width 1800 $O/offcpu.folded > $O/offcpu.svg
    rm -f $O/offcpu.data ;;
  heaptrack)
    log "$op heaptrack (N=$NS)"
    for pool in system default; do
      ( [ $pool = system ] && export ARROW_DEFAULT_MEMORY_POOL=system
        ITERS=$NS taskset -c $CPUS heaptrack -o $O/heaptrack.$pool $(B prof) $op > $O/heaptrack.$pool.out 2>&1 )
      f=$(ls $O/heaptrack.$pool.*zst 2>/dev/null | head -1); [ -z "$f" ] && f=$(ls $O/heaptrack.$pool.* | grep -v out | head -1)
      heaptrack_print -f $f --print-peaks --print-allocators --print-temporary --print-leaks -n 40 -s 15 > $O/heaptrack.$pool.txt 2>&1
      for c in allocations temporary peak; do
        heaptrack_print -f $f --print-flamegraph $O/heap-$c.$pool.folded --flamegraph-cost-type $c > /dev/null 2>&1
        $FG/flamegraph.pl --title "C++ $op sf$SF: heap $c ($pool pool)" --colors mem --width 1800 \
          --countname $([ $c = peak ] && echo bytes || echo allocs) $O/heap-$c.$pool.folded > $O/heap-$c.$pool.svg
      done
    done ;;
  memcpy)
    log "$op memcpy bpftrace (N=$NS)"
    sed -e "s#BENCH#$(B prof)#" -e "s#LIBC#$LIBC#g" -e "s#MINSIZE#4096#g" $H/memcpy.bt > /tmp/memcpy.bt
    ITERS=$NS BENCH_EXIT_SLEEP=3000 BENCH_MAPS_OUT=$O/memcpy.maps sudo -E BPFTRACE_MAX_STRLEN=200 bpftrace -f json -o $O/memcpy.json /tmp/memcpy.bt -c "taskset -c $CPUS $(B prof) $op" > $O/memcpy.log 2>&1
    sudo chown $USER $O/memcpy.json $O/memcpy.maps
    python3 $H/bt_fold.py $O/memcpy.json $O/memcpy $O/memcpy.maps
    for m in copy_bytes set_bytes; do [ -s $O/memcpy.$m.folded ] && $FG/flamegraph.pl --title "C++ $op sf$SF: $m (calls >= 4 KiB)" --countname bytes --colors mem --width 1800 $O/memcpy.$m.folded > $O/memcpy.$m.svg; done ;;
  strace)
    log "$op strace (N=$NS)"
    ITERS=$NS strace -f -c -o $O/strace-summary.txt taskset -c $CPUS $(B prof) $op > /dev/null 2>&1
    ITERS=$NS strace -f -tt -e trace=openat,close,read,pread64,lseek,newfstatat,statx,fstat,mmap,munmap,madvise,write,pwrite64,fsync,getdents64,mkdir \
      -o $O/strace-files.txt taskset -c $CPUS $(B prof) $op > /dev/null 2>&1
    gzip -f $O/strace-files.txt ;;
  rss)
    log "$op rss (N=$N)"
    ITERS=$N python3 $H/rss_sampler.py $O/rss.default taskset -c $CPUS $(B prof) $op > $O/rss.default.out
    ITERS=$N ARROW_DEFAULT_MEMORY_POOL=system python3 $H/rss_sampler.py $O/rss.system taskset -c $CPUS $(B prof) $op > $O/rss.system.out ;;
  esac; done
  rm -rf $D/out
done
log DONE
