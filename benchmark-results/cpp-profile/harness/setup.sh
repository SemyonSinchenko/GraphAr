#!/bin/bash
# Prepares a fresh Ubuntu 24.04 machine: profilers, Arrow 22 from source with
# frame pointers and debug info (the "prof" build), and Arrow 22 from the Apache
# apt repository (the "stock" build, what the posted numbers used).
set -euxo pipefail
export DEBIAN_FRONTEND=noninteractive
ARROW_VERSION=22.0.0
sudo apt-get update
sudo apt-get install -y --no-install-recommends ca-certificates wget curl git tmux \
  cmake make g++ ninja-build pkg-config python3 python3-pip time strace ltrace \
  linux-tools-common linux-tools-generic "linux-tools-$(uname -r)" \
  heaptrack bpftrace valgrind sysstat numactl python3-matplotlib python3-venv \
  libssl-dev libcurl4-openssl-dev libzstd-dev liblz4-dev libsnappy-dev zlib1g-dev libbz2-dev \
  libthrift-dev rapidjson-dev libre2-dev libutf8proc-dev libboost-dev libjemalloc-dev \
  libgflags-dev libbrotli-dev libxsimd-dev elfutils libdw-dev || true
# heaptrack_print and perf must be there
which heaptrack heaptrack_print perf bpftrace
# The Apache apt repository, for the stock build
wget -q -O /tmp/arrow-apt.deb https://packages.apache.org/artifactory/arrow/ubuntu/apache-arrow-apt-source-latest-noble.deb
sudo apt-get install -y /tmp/arrow-apt.deb
sudo apt-get update
mkdir -p ~/stock && cd ~/stock
apt-get download libarrow-dev=${ARROW_VERSION}-1 libarrow-dataset-dev=${ARROW_VERSION}-1 \
  libarrow-acero-dev=${ARROW_VERSION}-1 libarrow-compute-dev=${ARROW_VERSION}-1 libparquet-dev=${ARROW_VERSION}-1 \
  libarrow2200=${ARROW_VERSION}-1 libarrow-dataset2200=${ARROW_VERSION}-1 libarrow-acero2200=${ARROW_VERSION}-1 \
  libarrow-compute2200=${ARROW_VERSION}-1 libparquet2200=${ARROW_VERSION}-1
for f in *.deb; do dpkg-deb -x "$f" ~/stock/root; done
# FlameGraph scripts
[ -d ~/FlameGraph ] || git clone -q --depth 1 https://github.com/brendangregg/FlameGraph ~/FlameGraph
# Arrow from source, with frame pointers and debug info
cd ~
[ -d arrow-src ] || { wget -q https://archive.apache.org/dist/arrow/arrow-${ARROW_VERSION}/apache-arrow-${ARROW_VERSION}.tar.gz; tar xzf apache-arrow-${ARROW_VERSION}.tar.gz; mv apache-arrow-${ARROW_VERSION} arrow-src; }
FP="-g -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer"
sudo rm -rf arrow-build
cmake -G Ninja -S arrow-src/cpp -B arrow-build \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_C_FLAGS="$FP" -DCMAKE_CXX_FLAGS="$FP" \
  -DCMAKE_INSTALL_PREFIX=/opt/arrow-prof -DARROW_DEPENDENCY_SOURCE=AUTO \
  -DARROW_PARQUET=ON -DARROW_DATASET=ON -DARROW_ACERO=ON -DARROW_COMPUTE=ON \
  -DARROW_FILESYSTEM=ON -DARROW_CSV=ON -DARROW_JSON=ON -DARROW_ORC=OFF -DARROW_S3=OFF \
  -DARROW_WITH_ZSTD=ON -DARROW_WITH_SNAPPY=ON -DARROW_WITH_LZ4=ON -DARROW_WITH_ZLIB=ON \
  -DARROW_WITH_BROTLI=ON -DARROW_WITH_BZ2=ON -DARROW_JEMALLOC=ON -DARROW_MIMALLOC=ON \
  -DARROW_BUILD_TESTS=OFF -DARROW_BUILD_STATIC=OFF -DPARQUET_REQUIRE_ENCRYPTION=OFF
ninja -C arrow-build && sudo ninja -C arrow-build install
# pyarrow for pqmeta.py and enc_exp.py (the system numpy is too old for it)
[ -d ~/venv ] || { python3 -m venv ~/venv && ~/venv/bin/pip install -q pyarrow; }
echo SETUP_DONE
