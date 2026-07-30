#include "engine/store.h"
#include "index/memtable2.h"
#include "core/util.h"
#include "index/btree.h"
#include "index/bloom.h"
#include "core/encoding.h"
#include "storage/cache.h"
#include "engine/statistics.h"
#include <chrono>
#include <random>
#include <vector>
#include <string>
#include <cstdio>
#include <algorithm>
#include <numeric>
#include <sstream>
#include <functional>

using namespace nexus;
using Clock = std::chrono::steady_clock;

struct BenchResult {
    std::string name;
    size_t      ops;
    uint64_t    duration_us;
    double      ops_per_sec;
    double      us_per_op;
    size_t      bytes_written = 0;

    std::string report() const {
        std::ostringstream ss;
        ss << name << ": " << ops << " ops in " << duration_us << "us"
           << " = " << (uint64_t)ops_per_sec << " ops/s"
           << " = " << us_per_op << " us/op";
        return ss.str();
    }
};

static BenchResult run_bench(const std::string& name,
                              size_t n_ops,
                              std::function<void()> setup,
                              std::function<void(size_t)> fn) {
    setup();
    auto t0 = Clock::now();
    for (size_t i = 0; i < n_ops; i++) fn(i);
    auto t1 = Clock::now();
    uint64_t us = (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(t1-t0).count();
    BenchResult r;
    r.name = name; r.ops = n_ops; r.duration_us = us;
    r.ops_per_sec = us > 0 ? (double)n_ops / us * 1e6 : 0;
    r.us_per_op   = us > 0 ? (double)us / n_ops : 0;
    return r;
}

static void bench_store_sequential_put(size_t n = 10000) {
    Store s;
    auto r = run_bench("store_seq_put", n, [](){},
        [&](size_t i) {
            std::string k = "seq:" + std::to_string(i);
            std::string v(32, 'x');
            s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                  Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
            if (i % 1000 == 999) s.flush();
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_store_random_get(size_t n = 10000) {
    Store s;
    std::vector<std::string> keys;
    for (size_t i = 0; i < n; i++) {
        std::string k = "rnd:" + std::to_string(i);
        keys.push_back(k);
        std::string v(16, 'v');
        s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
              Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        if (i % 500 == 499) s.flush();
    }
    std::mt19937 rng(42);
    std::string v;
    auto r = run_bench("store_rnd_get", n, [](){},
        [&](size_t) {
            const auto& k = keys[rng() % keys.size()];
            s.fetch_kv_with_page_hint(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), v);
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_btree_insert(size_t n = 5000) {
    BTree t(32);
    auto r = run_bench("btree_insert", n, [](){},
        [&](size_t i) {
            std::string k = "bk:" + std::to_string(i);
            t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
        });
    printf("  %s (depth=%zu)\n", r.report().c_str(), t.depth());
}

static void bench_btree_lookup(size_t n = 5000) {
    BTree t(32);
    for (size_t i = 0; i < n; i++) {
        std::string k = "bk:" + std::to_string(i);
        t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
    }
    std::mt19937 rng(42);
    std::string v;
    auto r = run_bench("btree_lookup", n, [](){},
        [&](size_t) {
            std::string k = "bk:" + std::to_string(rng() % n);
            t.btree_lookup_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), v);
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_bloom_insert(size_t n = 100000) {
    BloomFilter bf(n, 0.01);
    auto r = run_bench("bloom_insert", n, [](){},
        [&](size_t i) {
            std::string k = "bk:" + std::to_string(i);
            bf.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_bloom_query(size_t n = 100000) {
    BloomFilter bf(n, 0.01);
    for (size_t i = 0; i < n; i++) {
        std::string k = "bk:" + std::to_string(i);
        bf.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
    }
    auto r = run_bench("bloom_query", n, [](){},
        [&](size_t i) {
            std::string k = "bk:" + std::to_string(i);
            bf.might_contain(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_prefix_encoding(size_t n = 10000) {
    std::vector<std::string> keys;
    keys.reserve(n);
    for (size_t i = 0; i < n; i++) keys.push_back("prefix:group" + std::to_string(i/100) + ":item" + std::to_string(i));
    std::sort(keys.begin(), keys.end());

    auto r = run_bench("prefix_encode", n, [](){},
        [&](size_t i) {
            if (i % 100 == 0) {
                PrefixEncoder enc;
                size_t end = std::min(i + 100, n);
                for (size_t j = i; j < end; j++)
                    enc.encode_prefix_key(Slice(reinterpret_cast<const uint8_t*>(keys[j].data()), keys[j].size()));
                enc.emit_compressed_block();
            }
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_lru_cache_ops(size_t n = 100000) {
    LRUCache cache(4 * 1024 * 1024);
    std::mt19937 rng(42);
    std::string v;
    auto r = run_bench("lru_cache_mixed", n, [](){},
        [&](size_t i) {
            std::string k = "k" + std::to_string(rng() % (n/10));
            if (i % 4 == 0) {
                cache.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                             Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
            } else {
                cache.btree_lookup_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), v);
            }
        });
    printf("  %s (hit_rate=%.2f)\n", r.report().c_str(), cache.hit_rate());
}

static void bench_wal_append(size_t n = 10000) {
    WriteAheadLog wal;
    auto r = run_bench("wal_append", n, [](){},
        [&](size_t i) {
            std::string k = "wk:" + std::to_string(i), v = "wv";
            wal.append(WalRecordType::Put, (SeqNum)i,
                       Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                       Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
            if (i % 500 == 499) { wal.rotate(); wal.compact_sealed_log(); }
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_skiplist_ops(size_t n = 50000) {
    Options opts;
    MemTable2 m(opts);
    std::mt19937 rng(42);
    std::string v;
    auto r = run_bench("skiplist_mixed", n, [](){},
        [&](size_t i) {
            std::string k = "k" + std::to_string(rng() % (n/5));
            Slice ks(reinterpret_cast<const uint8_t*>(k.data()),k.size());
            if (i % 3 == 0) m.put(ks, Slice("v"), (SeqNum)i);
            else m.get(ks, v);
        });
    printf("  %s\n", r.report().c_str());
}

static void bench_compaction(size_t n_runs = 6) {
    LevelManifest m;
    for (size_t r = 0; r < n_runs; r++) {
        SortedRun run;
        run.min_key = "a"; run.max_key = "z"; run.entry_count = 1000;
        for (int i = 0; i < 1000; i++) {
            KeyValue kv; kv.key = "k" + std::to_string(r*1000+i); kv.value = "v";
            run.entries.push_back(kv);
        }
        m.push_run(0, run);
    }

    auto t0 = Clock::now();
    auto stats = nexus::nexus_compact_sorted_runs(m, 0, 1);
    auto t1 = Clock::now();
    uint64_t us = (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(t1-t0).count();
    printf("  compact_%zu_runs: %zu->%zu entries in %llduus\n",
           n_runs, (size_t)(n_runs*1000), stats.output_entries, (long long)us);
}

int main(int argc, char** argv) {
    size_t scale = 1;
    if (argc > 1) scale = std::stoul(argv[1]);

    printf("NexusDB Benchmarks (scale=%zu):\n", scale);
    bench_store_sequential_put(10000 * scale);
    bench_store_random_get(5000 * scale);
    bench_btree_insert(5000 * scale);
    bench_btree_lookup(5000 * scale);
    bench_bloom_insert(100000 * scale);
    bench_bloom_query(100000 * scale);
    bench_prefix_encoding(10000 * scale);
    bench_lru_cache_ops(50000 * scale);
    bench_wal_append(10000 * scale);
    bench_skiplist_ops(20000 * scale);
    bench_compaction(6);
    printf("\nDone.\n");
    return 0;
}

namespace nexus {

class BenchmarkSuite {
public:
    struct Config {
        size_t   n_ops         = 10000;
        size_t   key_length    = 16;
        size_t   value_length  = 64;
        size_t   cache_size_mb = 64;
        size_t   n_threads     = 1;
        double   read_ratio    = 0.7;
        bool     enable_bloom  = true;
        bool     warm_cache    = false;
        Config() = default;
    };

    BenchmarkSuite() : cfg_() {}
explicit BenchmarkSuite(Config cfg) : cfg_(cfg) {}

    void run_ycsb_a() {
        Store s;
        size_t n = cfg_.n_ops;
        size_t reads  = (size_t)(n * cfg_.read_ratio);
        size_t writes = n - reads;
        std::mt19937 rng(42);
        std::vector<std::string> keys;
        for (size_t i = 0; i < n; i++) keys.push_back("ycsb_a_" + std::to_string(i));
        for (auto& k : keys) {
            std::string v(cfg_.value_length, 'x');
            s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                  Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        }
        s.flush();
        size_t hits = 0;
        std::string v;
        for (size_t i = 0; i < reads; i++) {
            auto& k = keys[rng() % keys.size()];
            if (s.fetch_kv_with_page_hint(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), v).ok()) hits++;
        }
        printf("  YCSB-A: %zu ops, %zu reads (%zu hits), %zu writes\\n",
               n, reads, hits, writes);
    }

    void run_ycsb_b() {
        Store s;
        size_t n = cfg_.n_ops;
        std::mt19937 rng(43);
        std::vector<std::string> keys;
        for (size_t i = 0; i < n; i++) {
            std::string k = "ycsb_b_" + std::to_string(i), v(16,'y');
            keys.push_back(k);
            s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                  Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        }
        s.flush();
        size_t rds = (size_t)(n * 0.95), wrs = n - rds;
        size_t ok = 0; std::string v;
        for (size_t i = 0; i < rds; i++) {
            auto& k = keys[rng() % keys.size()];
            if (s.fetch_kv_with_page_hint(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), v).ok()) ok++;
        }
        printf("  YCSB-B: %zu ops, %zu reads (%zu hits), %zu writes\\n",
               n, rds, ok, wrs);
    }

    void run_ycsb_c() {
        Store s;
        size_t n = cfg_.n_ops;
        std::mt19937 rng(44);
        std::vector<std::string> keys;
        for (size_t i = 0; i < n; i++) {
            std::string k = "ycsb_c_" + std::to_string(i), v(8,'c');
            keys.push_back(k);
            s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                  Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        }
        s.flush();
        size_t ok = 0; std::string v;
        for (size_t i = 0; i < n; i++) {
            auto& k = keys[rng() % keys.size()];
            if (s.fetch_kv_with_page_hint(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), v).ok()) ok++;
        }
        printf("  YCSB-C: %zu reads, %zu hits\\n", n, ok);
    }

    void run_all_ycsb() {
        printf("YCSB Workloads:\\n");
        run_ycsb_a();
        run_ycsb_b();
        run_ycsb_c();
    }

private:
    Config cfg_;
};

} // namespace nexus
