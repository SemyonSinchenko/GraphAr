#!/bin/bash
# Experiment: the same ops with the files written with BENCH_PARQUET=tuned
# (no dictionary, DELTA_BINARY_PACKED ints) -- options GraphAr already exposes.
set -uo pipefail
SF=${1:-1}; H=$HOME/harness; R=$HOME/results/tuned-sf$SF; mkdir -p $R
D=/data/sf$SF; CPUS=0-7
VERTICES=$(python3 -c "print(int(float('$SF')*1000000))")
export VERTICES GRAPH=$H/graph
B=/opt/graphar-stock/bin/bench
if [ ! -f $D/tuned/vertex/person/vertex_count ]; then
  BENCH_PARQUET=tuned DATA=$D/reference/ OUT=$D/tuned/ $B generate > /dev/null
fi
DATA=$D/tuned/ $B check | tee $R/check.out
du -sb $D/reference $D/tuned > $R/sizes.txt
for op in write_vertices write_edges; do for rep in 1 2; do
  rm -rf $D/out; mkdir -p $D/out
  BENCH_PARQUET=tuned DATA=$D/reference/ OUT=$D/out/ SECONDS_TOTAL=13 /usr/bin/time -v -o $R/time.$op.$rep.txt taskset -c $CPUS $B $op > $R/$op.$rep.csv 2>&1
done; done
for op in read_vertices read_edges csr neighbors neighbors_api count; do for rep in 1 2; do
  DATA=$D/tuned/ SECONDS_TOTAL=13 /usr/bin/time -v -o $R/time.$op.$rep.txt taskset -c $CPUS $B $op > $R/$op.$rep.csv 2>&1
done; done
rm -rf $D/out
~/venv/bin/python $H/pqmeta.py $D/tuned/ > $R/parquet-meta.txt 2>&1
echo DONE
