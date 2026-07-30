# VortexKV

VortexKV is a C++17 embedded key-value store built around a log-structured merge-tree (LSM-tree) design. It provides a simple put/get/delete/scan interface on top of a layered storage pipeline that includes a write-ahead log, an in-memory skip-list memtable, a buffer pool, B+ tree indexing, prefix-compressed block encoding, and a multi-level compaction engine.

## Architecture

```
┌─────────────────────────────────┐
│           Store API             │  put / get / delete / scan
├─────────────────────────────────┤
│  MemTable (Skip-List)           │  in-memory write buffer
├────────────────┬────────────────┤
│  Write-Ahead   │  Buffer Pool   │  durability + page cache
│  Log (WAL)     │  (LRU)        │
├────────────────┴────────────────┤
│  Level Manifest + Compaction    │  L0 → L6 sorted runs
├─────────────────────────────────┤
│  B+ Tree Index                  │  point-lookup acceleration
├─────────────────────────────────┤
│  Prefix-Compressed Block Enc.   │  key compression across blocks
├─────────────────────────────────┤
│  Bloom Filter (epoch-aware)     │  probabilistic key filtering
└─────────────────────────────────┘
```

## Components

**`src/engine/store.cpp`** — Top-level `Store` class. Coordinates memtable flushes, WAL rotation, bloom filter updates, and compaction scheduling. Exposes the primary `put`, `get`, `del`, `scan`, `flush`, and `compact_level` operations.

**`src/storage/wal.cpp`** — Append-only write-ahead log. Records are written to an active `WalSegment` (heap-backed byte buffer). Segments are sealed and rotated on flush; checkpointing prunes old sealed segments.

**`src/storage/buffer.cpp`** — Fixed-capacity LRU buffer pool. Pages are pinned/unpinned by callers; eviction follows a least-recently-used policy. A clock-hand replacement variant (`ClockReplacer`) is also implemented.

**`src/index/btree.cpp`** — In-memory B+ tree for point-lookup acceleration. Supports insert, lookup, and remove with configurable fanout. Internal splits promote the median key to the parent.

**`src/engine/compaction.cpp`** — Tiered compaction engine. Merges L0 sorted runs into L1, and so on up to L6. Each level holds a `LevelManifest` tracking run metadata. `compact()` merges a source level; `merge_finalize()` accounts for cross-level output tracking.

**`src/index/bloom.cpp`** — Double-hashing bloom filter with epoch-aware word partitioning. Supports insert and probabilistic membership queries; used to skip unnecessary level scans on get.

**`src/core/encoding.cpp`** — Prefix-compressed key encoder/decoder. The `PrefixEncoder` accumulates keys with shared-prefix compression into a compact byte sequence; `PrefixDecoder` reconstructs them sequentially or with seek.

**`src/storage/cache.cpp`** — Two-level LRU block cache (`TieredCache`) and a sharded partitioned variant (`CachePartition`) for concurrent access patterns.

**`src/index/memtable2.cpp`** — Alternative memtable implementation backed by a probabilistic skip-list (`SkipList`) with configurable max height and random level promotion.

## Building

```bash
# Standard build
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
make -j$(nproc) nexusdb_test

# With AddressSanitizer
cmake .. -DSANITIZE=ON
make -j$(nproc) nexusdb_test

# Fuzz targets (requires clang with libFuzzer)
cmake .. -DFUZZING=ON -DCMAKE_CXX_COMPILER=clang++
make -j$(nproc) store_fuzzer btree_fuzzer compaction_fuzzer cursor_fuzzer wal_fuzzer bloom_fuzzer
```

## Fuzz Targets

| Target | Exercises |
|--------|-----------|
| `store_fuzzer` | Full store lifecycle: put/get/delete/scan/flush/compact |
| `btree_fuzzer` | B+ tree insert/lookup/remove with variable fanout |
| `compaction_fuzzer` | Level manifest construction and multi-level compaction |
| `cursor_fuzzer` | Prefix encoder/decoder under mixed key distributions |
| `wal_fuzzer` | WAL append/rotate/checkpoint/sync/recover sequences |
| `bloom_fuzzer` | Bloom filter insert and query under varying epoch values |

## Running Tests

```bash
cd build
./nexusdb_test
./nexusdb_integration_test
./nexusdb_bench --perf
```

## Dependencies

C++17 standard library only. No external dependencies. Build system: CMake 3.16+.
