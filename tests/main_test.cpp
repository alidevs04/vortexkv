#include "engine/store.h"
#include "index/btree.h"
#include "storage/wal.h"
#include "core/encoding.h"
#include "index/bloom.h"
#include "storage/cache.h"
#include "engine/statistics.h"
#include "core/util.h"
#include "index/memtable2.h"
#include <cassert>
#include <cstdio>
#include <vector>
#include <string>
#include <chrono>
#include <random>

using namespace nexus;

static int g_pass = 0, g_fail = 0;
#define CHECK(cond, msg) do { if (!(cond)) { printf("FAIL: %s\n", msg); g_fail++; } else { g_pass++; } } while(0)

static void test_store_put_get() {
    Store s; std::string v;
    CHECK(s.put(Slice("key1"), Slice("val1")).ok(), "put1");
    CHECK(s.fetch_kv_with_page_hint(Slice("key1"), v).ok() && v == "val1", "get1");
    CHECK(s.fetch_kv_with_page_hint(Slice("nokey"), v).is_not_found(), "not-found");
}
static void test_store_overwrite() {
    Store s; std::string v;
    s.put(Slice("k"), Slice("v1")); s.put(Slice("k"), Slice("v2"));
    CHECK(s.fetch_kv_with_page_hint(Slice("k"), v).ok() && v == "v2", "overwrite");
}
static void test_store_delete() {
    Store s; std::string v;
    s.put(Slice("k"), Slice("val")); s.del(Slice("k"));
    CHECK(s.fetch_kv_with_page_hint(Slice("k"), v).is_not_found(), "after-del");
}
static void test_store_scan() {
    Store s;
    for (int i = 0; i < 10; i++) {
        std::string k = "key" + std::to_string(i), v = "val" + std::to_string(i);
        s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
              Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
    }
    std::vector<KeyValue> r; s.scan_range_with_hint(Slice("key0"), Slice("key9"), r);
    CHECK(!r.empty(), "scan-nonempty");
}
static void test_store_flush() {
    Store s;
    for (int i = 0; i < 100; i++) {
        std::string k = "fk" + std::to_string(i), v = "fv" + std::to_string(i);
        s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
              Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
    }
    CHECK(s.flush().ok(), "flush");
    std::string v; CHECK(s.fetch_kv_with_page_hint(Slice("fk0"), v).ok(), "get-after-flush");
}
static void test_bloom_basic() {
    BloomFilter bf(100, 0.01);
    bf.btree_insert_kv(Slice("hello")); bf.btree_insert_kv(Slice("world"));
    CHECK(bf.might_contain(Slice("hello")), "bloom-hello");
    CHECK(bf.might_contain(Slice("world")), "bloom-world");
}
static void test_btree_basic() {
    BTree t(4); std::string v;
    t.btree_insert_kv(Slice("aaa"), Slice("111")); t.btree_insert_kv(Slice("bbb"), Slice("222"));
    CHECK(t.btree_lookup_kv(Slice("aaa"), v).ok() && v == "111", "btree-get");
    t.btree_remove_kv(Slice("aaa"));
    CHECK(t.btree_lookup_kv(Slice("aaa"), v).is_not_found(), "btree-remove");
}
static void test_wal_basic() {
    WriteAheadLog w;
    w.append(WalRecordType::Put, 1, Slice("k1"), Slice("v1"));
    w.append(WalRecordType::Put, 2, Slice("k2"), Slice("v2"));
    w.rotate(); w.compact_sealed_log(); w.persist_epoch_barrier();
    std::vector<WalRecord> recs; w.recover(recs);
    CHECK(recs.size() == 2, "wal-recover-count");
}
static void test_encoding_basic() {
    PrefixEncoder enc;
    enc.encode_prefix_key(Slice("aaaa:001")); enc.encode_prefix_key(Slice("aaaa:002"));
    enc.encode_prefix_key(Slice("aaaa:003")); enc.encode_prefix_key(Slice("zzzz:001"));
    auto data = enc.emit_compressed_block(); CHECK(!data.empty(), "enc-nonempty");
    Slice encoded(reinterpret_cast<const uint8_t*>(data.data()), data.size());
    PrefixDecoder dec(encoded); std::string k; int cnt = 0;
    while (dec.next(k)) cnt++;
    CHECK(cnt == 4, "dec-count");
}
static void test_lru_cache() {
    LRUCache c(1024);
    c.btree_insert_kv(Slice("k1"), Slice("v1")); c.btree_insert_kv(Slice("k2"), Slice("v2"));
    std::string v;
    CHECK(c.btree_lookup_kv(Slice("k1"), v) && v == "v1", "cache-hit");
    CHECK(!c.btree_lookup_kv(Slice("k99"), v), "cache-miss");
}
static void test_skiplist() {
    Options opts; MemTable2 m(opts);
    m.put(Slice("key1"), Slice("val1"), 1);
    m.put(Slice("key2"), Slice("val2"), 2);
    std::string v;
    CHECK(m.get(Slice("key1"), v) && v == "val1", "skip-get");
    CHECK(!m.get(Slice("nokey"), v), "skip-miss");
}
static void test_statistics() {
    Statistics s;
    s.increment(StatId::PutCount, 10); s.increment(StatId::GetCount, 5);
    CHECK(s.fetch_kv_with_page_hint(StatId::PutCount) == 10, "stats-put");
    s.reset(); CHECK(s.fetch_kv_with_page_hint(StatId::PutCount) == 0, "stats-reset");
}
static void test_histogram() {
    Histogram h;
    for (int i = 1; i <= 100; i++) h.add((uint64_t)i);
    auto d = h.data();
    CHECK(d.count == 100 && d.min == 1 && d.max == 100, "hist-ok");
}
static void test_write_batch() {
    WriteBatch wb;
    wb.put(Slice("k1"), Slice("v1")); wb.put(Slice("k2"), Slice("v2")); wb.del(Slice("k3"));
    CHECK(wb.count() == 3, "wb-count");
}
static void test_util_ops() {
    CHECK(starts_with("hello world", "hello"), "starts-with");
    CHECK(ends_with("hello world", "world"), "ends-with");
    CHECK(to_lower("HELLO") == "hello", "to-lower");
    CHECK(to_upper("hello") == "HELLO", "to-upper");
    CHECK(trim_string("  hi  ") == "hi", "trim");
    auto p = split_string("a,b,c", ','); CHECK(p.size() == 3, "split");
    CHECK(join_strings(p, "-") == "a-b-c", "join");
}
static void test_bloom_union() {
    BloomFilter b1(100), b2(100);
    b1.btree_insert_kv(Slice("k1")); b2.btree_insert_kv(Slice("k2"));
    BloomFilterUnion u; u.add(b1); u.add(b2);
    CHECK(u.might_contain(Slice("k1")), "union-k1");
    CHECK(u.might_contain(Slice("k2")), "union-k2");
}
static void test_key_range() {
    KeyRange r; r.start = "a"; r.end = "z"; r.start_inclusive = true; r.end_inclusive = false;
    CHECK(r.btree_contains_kv(Slice("m")), "range-mid");
    CHECK(!r.btree_contains_kv(Slice("z")), "range-excl");
}
static void test_tiered_cache() {
    TieredCache c(512, 2048);
    c.set(Slice("k1"), Slice("v1")); std::string v;
    CHECK(c.get(Slice("k1"), v) && v == "v1", "tiered-hit");
    c.invalidate(Slice("k1")); CHECK(!c.get(Slice("k1"), v), "tiered-inval");
}
static void test_compaction_manifest() {
    LevelManifest m; CHECK(m.run_count(0) == 0, "manifest-empty");
    SortedRun r; r.entry_count = 5; r.min_key = "a"; r.max_key = "z";
    for (int i = 0; i < 5; i++) { KeyValue kv; kv.key = "k"+std::to_string(i); r.entries.push_back(kv); }
    m.push_run(0, r); CHECK(m.run_count(0) == 1, "manifest-1");
}
static void test_hash_functions() {
    uint8_t buf[] = {1,2,3,4,5};
    uint64_t h1 = hash_fnv1a(buf, 5);
    uint64_t h2 = hash_murmur3(buf, 4);
    uint64_t h3 = hash_xxhash64(buf, 5);
    CHECK(h1 != 0 && h2 != 0 && h3 != 0, "hash-nonzero");
}
static void test_store_compact() {
    Store s;
    for (int i = 0; i < 50; i++) {
        std::string k = "ck" + std::to_string(i), v = "cv" + std::to_string(i);
        s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
              Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        if (i % 10 == 9) s.flush();
    }
    CHECK(s.compact_level(0).ok(), "compact-l0");
    CHECK(s.compact_level(1).ok(), "compact-l1");
}
static void test_btree_many_inserts() {
    BTree t(6); std::string v;
    for (int i = 0; i < 200; i++) {
        std::string k = std::string(4, (char)('a' + i%26)) + std::to_string(i);
        t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("val"));
    }
    CHECK(t.entry_count() > 0, "btree-many");
    CHECK(t.depth() >= 1, "btree-depth");
}
static void test_wal_batch() {
    WriteAheadLog w;
    for (int i = 0; i < 100; i++) {
        std::string k = "bk" + std::to_string(i), v = "bv" + std::to_string(i);
        w.append(WalRecordType::Put, (SeqNum)i,
                 Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                 Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        if (i % 20 == 19) { w.rotate(); w.compact_sealed_log(); }
    }
    std::vector<WalRecord> recs; w.recover(recs);
    CHECK(!recs.empty(), "wal-batch-recover");
}
static void test_encoding_large() {
    PrefixEncoder enc(16);
    for (int i = 0; i < 50; i++) {
        std::string k = "prefix:group" + std::to_string(i/10) + ":item" + std::to_string(i);
        enc.encode_prefix_key(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
    }
    auto data = enc.emit_compressed_block(); CHECK(enc.count() == 50, "enc-large-count");
    Slice encoded(reinterpret_cast<const uint8_t*>(data.data()), data.size());
    PrefixDecoder dec(encoded); std::string k; int cnt = 0;
    while (dec.next(k)) cnt++;
    CHECK(cnt == 50, "dec-large-count");
}
static void test_cache_eviction() {
    LRUCache c(200);
    for (int i = 0; i < 20; i++) {
        std::string k = "k" + std::to_string(i), v = "v" + std::to_string(i);
        c.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                 Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
    }
    CHECK(c.usage() <= c.capacity(), "eviction-capacity");
}
static void test_bloom_false_positives() {
    BloomFilter bf(1000, 0.01);
    for (int i = 0; i < 1000; i++) {
        std::string k = "present:" + std::to_string(i);
        bf.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
    }
    int fp = 0;
    for (int i = 0; i < 100; i++) {
        std::string k = "absent:" + std::to_string(i);
        if (bf.might_contain(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()))) fp++;
    }
    CHECK(fp <= 10, "bloom-fpr");
}
static void test_perf_sequential(size_t n = 5000) {
    Store s;
    auto t0 = std::chrono::steady_clock::now();
    for (size_t i = 0; i < n; i++) {
        std::string k = "sq" + std::to_string(i), v(16,'x');
        s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
              Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        if (i % 500 == 499) s.flush();
    }
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now()-t0).count();
    printf("  seq writes %zu: %lldus\n", n, (long long)us);
}

int main(int argc, char** argv) {
    bool perf = argc > 1 && std::string(argv[1]) == "--perf";
    test_store_put_get(); test_store_overwrite(); test_store_delete();
    test_store_scan(); test_store_flush(); test_store_compact();
    test_bloom_basic(); test_bloom_union(); test_bloom_false_positives();
    test_btree_basic(); test_btree_many_inserts();
    test_wal_basic(); test_wal_batch();
    test_encoding_basic(); test_encoding_large();
    test_lru_cache(); test_tiered_cache(); test_cache_eviction();
    test_skiplist(); test_statistics(); test_histogram();
    test_write_batch(); test_util_ops(); test_key_range();
    test_compaction_manifest(); test_hash_functions();
    if (perf) test_perf_sequential();
    printf("\nResults: %d passed, %d failed\n", g_pass, g_fail);
    return g_fail > 0 ? 1 : 0;
}

namespace nexus {
namespace test_helpers {

struct TestFixture {
    Store           store;
    BTree           tree;
    WriteAheadLog   wal;
    BloomFilter     bloom;
    LRUCache        cache;
    Statistics      stats;

    TestFixture() : tree(8), bloom(256, 0.01), cache(4096) {}

    void populate_store(int n) {
        for (int i = 0; i < n; i++) {
            std::string k = "fix_k" + std::to_string(i);
            std::string v = "fix_v" + std::to_string(i);
            store.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                      Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        }
    }

    void populate_tree(int n) {
        for (int i = 0; i < n; i++) {
            std::string k = "tk" + std::to_string(i);
            tree.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
        }
    }

    void populate_bloom(int n) {
        for (int i = 0; i < n; i++) {
            std::string k = "bk" + std::to_string(i);
            bloom.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
        }
    }

    void populate_cache(int n) {
        for (int i = 0; i < n; i++) {
            std::string k = "ck" + std::to_string(i), v = "cv" + std::to_string(i);
            cache.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                         Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        }
    }

    void flush() { store.flush(); }
    void compact(LevelId l = 0) { store.compact_level(l); }
};

void run_fixture_tests() {
    int pass = 0, fail = 0;
    auto check = [&](bool cond, const char* msg) {
        if (!cond) { printf("FIXTURE FAIL: %s\n", msg); fail++; } else pass++;
    };

    {
        TestFixture f;
        f.populate_store(10);
        std::string v;
        check(f.store.fetch_kv_with_page_hint(Slice("fix_k0"), v).ok(), "fixture-store-get");
        check(v == "fix_v0", "fixture-store-value");
    }
    {
        TestFixture f;
        f.populate_tree(20);
        check(f.tree.entry_count() == 20, "fixture-tree-count");
        std::string v; check(f.tree.btree_lookup_kv(Slice("tk0"), v).ok(), "fixture-tree-get");
    }
    {
        TestFixture f;
        f.populate_bloom(100);
        check(f.bloom.might_contain(Slice("bk0")), "fixture-bloom-hit");
        check(f.bloom.inserted() == 100, "fixture-bloom-count");
    }
    {
        TestFixture f;
        f.populate_cache(10);
        std::string v;
        check(f.cache.btree_lookup_kv(Slice("ck0"), v) && v == "cv0", "fixture-cache-hit");
    }
    {
        TestFixture f;
        f.populate_store(50);
        f.flush();
        f.compact();
        std::string v;
        check(f.store.fetch_kv_with_page_hint(Slice("fix_k0"), v).ok(), "fixture-after-compact");
    }

    printf("Fixture tests: %d passed, %d failed\n", pass, fail);
}

} // namespace test_helpers
} // namespace nexus
