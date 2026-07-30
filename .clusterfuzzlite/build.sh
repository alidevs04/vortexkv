#!/bin/bash -eu

mkdir -p build && cd build

cmake .. \
    -DCMAKE_CXX_COMPILER=$CXX \
    -DCMAKE_CXX_FLAGS="$CXXFLAGS" \
    -DFUZZING=ON \
    -DSANITIZE=OFF \
    -DCMAKE_BUILD_TYPE=Release

make -j$(nproc) \
    store_fuzzer \
    btree_fuzzer \
    compaction_fuzzer \
    cursor_fuzzer \
    wal_fuzzer \
    bloom_fuzzer

cp store_fuzzer       $OUT/
cp btree_fuzzer       $OUT/
cp compaction_fuzzer  $OUT/
cp cursor_fuzzer      $OUT/
cp wal_fuzzer         $OUT/
cp bloom_fuzzer       $OUT/
