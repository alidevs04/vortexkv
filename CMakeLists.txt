cmake_minimum_required(VERSION 3.16)
project(NexusDB CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(SANITIZE "Build with AddressSanitizer" OFF)
option(FUZZING  "Build fuzz targets" OFF)

if(SANITIZE OR FUZZING)
    add_compile_options(-fsanitize=address -g -O1 -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)
endif()

if(FUZZING)
    add_compile_options(-fsanitize=fuzzer-no-link)
endif()

set(NEXUS_SOURCES
    # core
    src/core/types.cpp
    src/core/util.cpp
    src/core/util_v2.cpp
    src/core/encoding.cpp
    src/core/encoding_v2.cpp

    # storage (buffers, cache, WAL, on-disk segments)
    src/storage/buffer.cpp
    src/storage/buffer_v2.cpp
    src/storage/cache.cpp
    src/storage/cache_v2.cpp
    src/storage/wal.cpp
    src/storage/wal_v2.cpp
    src/storage/wal_extra.cpp
    src/storage/segment.cpp

    # index (btree, bloom filters, memtable)
    src/index/index.cpp
    src/index/index_v2.cpp
    src/index/btree.cpp
    src/index/btree_extra.cpp
    src/index/bloom.cpp
    src/index/bloom_extra.cpp
    src/index/memtable2.cpp
    src/index/memtable_extra.cpp

    # engine (store, compaction, policy, statistics)
    src/engine/store.cpp
    src/engine/store_v2.cpp
    src/engine/store_v3.cpp
    src/engine/compaction.cpp
    src/engine/compaction_v2.cpp
    src/engine/compaction_v3.cpp
    src/engine/policy.cpp
    src/engine/statistics.cpp
    src/engine/statistics_v2.cpp
)

add_library(nexusdb STATIC ${NEXUS_SOURCES})
target_include_directories(nexusdb PUBLIC include)
target_compile_options(nexusdb PRIVATE -Wall -Wextra -Wpedantic)

if(FUZZING)
    foreach(TARGET store_fuzzer btree_fuzzer compaction_fuzzer cursor_fuzzer wal_fuzzer bloom_fuzzer)
        add_executable(${TARGET} fuzz/${TARGET}.cpp)
        target_link_libraries(${TARGET} nexusdb -fsanitize=fuzzer)
        target_include_directories(${TARGET} PRIVATE include)
    endforeach()
endif()

add_executable(nexusdb_test tests/main_test.cpp)
target_link_libraries(nexusdb_test nexusdb)
target_include_directories(nexusdb_test PRIVATE include)

add_executable(nexusdb_integration_test tests/integration_test.cpp)
target_link_libraries(nexusdb_integration_test nexusdb)
target_include_directories(nexusdb_integration_test PRIVATE include)

add_executable(nexusdb_bench benchmark/benchmark.cpp)
target_link_libraries(nexusdb_bench nexusdb)
target_include_directories(nexusdb_bench PRIVATE include)

add_executable(crash_verify tests/crash_verify.cpp)
target_link_libraries(crash_verify nexusdb)
target_include_directories(crash_verify PRIVATE include)
