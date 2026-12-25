#!/bin/bash
# Builds GraphAr C++ and the bench twice:
#   prof : Arrow 22 from source (/opt/arrow-prof), everything -O2/-O3 + -g + frame pointers
#   stock: Arrow 22 from the Apache apt repo, GraphAr Release, as in the posted numbers
set -euxo pipefail
H=$HOME/harness
FP="-g -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer"
# prof
cmake -G Ninja -S $HOME/graphar/cpp -B $HOME/build/graphar-prof -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_FLAGS="$FP" -DCMAKE_PREFIX_PATH=/opt/arrow-prof -DCMAKE_INSTALL_PREFIX=/opt/graphar-prof \
  -DGRAPHAR_ENABLE_WERROR=OFF -DCMAKE_INSTALL_RPATH=/opt/arrow-prof/lib \
  -DCMAKE_SHARED_LINKER_FLAGS="-Wl,--disable-new-dtags"
ninja -C $HOME/build/graphar-prof && sudo ninja -C $HOME/build/graphar-prof install
cmake -G Ninja -S $H/bench -B $HOME/build/bench-prof -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS="$FP" \
  -DCMAKE_PREFIX_PATH="/opt/graphar-prof;/opt/arrow-prof" -DCMAKE_INSTALL_PREFIX=/opt/graphar-prof \
  -DCMAKE_INSTALL_RPATH="/opt/graphar-prof/lib;/opt/arrow-prof/lib" -DCMAKE_BUILD_WITH_INSTALL_RPATH=ON \
  -DCMAKE_EXE_LINKER_FLAGS="-Wl,--disable-new-dtags"
ninja -C $HOME/build/bench-prof && sudo ninja -C $HOME/build/bench-prof install
# stock: the apt packages, installed system-wide (prof uses /opt/arrow-prof)
V=22.0.0-1
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends libarrow-dev=$V libarrow-dataset-dev=$V \
  libarrow-acero-dev=$V libarrow-compute-dev=$V libparquet-dev=$V libarrow2200=$V libarrow-dataset2200=$V \
  libarrow-acero2200=$V libarrow-compute2200=$V libparquet2200=$V
S=/usr
cmake -G Ninja -S $HOME/graphar/cpp -B $HOME/build/graphar-stock -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH=$S -DCMAKE_INSTALL_PREFIX=/opt/graphar-stock -DGRAPHAR_ENABLE_WERROR=OFF
ninja -C $HOME/build/graphar-stock && sudo ninja -C $HOME/build/graphar-stock install
cmake -G Ninja -S $H/bench -B $HOME/build/bench-stock -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH="/opt/graphar-stock;$S" -DCMAKE_INSTALL_PREFIX=/opt/graphar-stock \
  -DCMAKE_INSTALL_RPATH="/opt/graphar-stock/lib" -DCMAKE_BUILD_WITH_INSTALL_RPATH=ON
ninja -C $HOME/build/bench-stock && sudo ninja -C $HOME/build/bench-stock install
ldd /opt/graphar-prof/bin/bench | grep -E 'arrow|parquet|graphar'
ldd /opt/graphar-stock/bin/bench | grep -E 'arrow|parquet|graphar'
echo BUILD_DONE
