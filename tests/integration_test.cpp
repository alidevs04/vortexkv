#include "engine/store.h"
#include "index/btree.h"
#include "storage/wal.h"
#include "core/encoding.h"
#include "index/bloom.h"
#include "storage/cache.h"
#include "engine/statistics.h"
#include "core/util.h"
#include "index/memtable2.h"
#include "index/index.h"
#include "engine/policy.h"
#include "storage/segment.h"
#include <cassert>
#include <cstdio>
#include <vector>
#include <string>
#include <random>
#include <chrono>
#include <algorithm>
#include <numeric>
#include <sstream>

using namespace nexus;

static int g_total = 0, g_pass = 0, g_fail = 0;

#define TEST(name) static void test_##name()
#define RUN(name) do { g_total++; printf("  %-50s", #name); fflush(stdout); \
    test_##name(); printf("OK\n"); g_pass++; } while(0)
#define ASSERT(cond) do { if (!(cond)) { \
    printf("FAIL at %s:%d\n", __FILE__, __LINE__); g_fail++; return; } } while(0)

TEST(store_empty_get) {
    Store s; std::string v;
    ASSERT(s.fetch_kv_with_page_hint(Slice("missing"), v).is_not_found());
}

TEST(store_single_put_get) {
    Store s; std::string v;
    ASSERT(s.put(Slice("k"), Slice("v")).ok());
    ASSERT(s.fetch_kv_with_page_hint(Slice("k"), v).ok());
    ASSERT(v == "v");
}

TEST(store_update) {
    Store s; std::string v;
    s.put(Slice("k"), Slice("v1"));
    s.put(Slice("k"), Slice("v2"));
    s.put(Slice("k"), Slice("v3"));
    ASSERT(s.fetch_kv_with_page_hint(Slice("k"), v).ok() && v == "v3");
}

TEST(store_delete_nonexistent) {
    Store s;
    ASSERT(s.del(Slice("missing")).ok());
}

TEST(store_put_delete_get) {
    Store s; std::string v;
    s.put(Slice("k"), Slice("v"));
    s.del(Slice("k"));
    ASSERT(s.fetch_kv_with_page_hint(Slice("k"), v).is_not_found());
}

TEST(store_100_puts) {
    Store s; std::string v;
    for (int i = 0; i < 100; i++) {
        std::string k = "key" + std::to_string(i);
        std::string val = "val" + std::to_string(i);
        ASSERT(s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                     Slice(reinterpret_cast<const uint8_t*>(val.data()),val.size())).ok());
    }
    ASSERT(s.fetch_kv_with_page_hint(Slice("key0"), v).ok() && v == "val0");
    ASSERT(s.fetch_kv_with_page_hint(Slice("key99"), v).ok() && v == "val99");
}

TEST(store_scan_empty) {
    Store s; std::vector<KeyValue> r;
    ASSERT(s.scan_range_with_hint(Slice("a"), Slice("z"), r).ok());
    ASSERT(r.empty());
}

TEST(store_scan_single) {
    Store s; std::vector<KeyValue> r;
    s.put(Slice("m"), Slice("v"));
    s.scan_range_with_hint(Slice("a"), Slice("z"), r);
    ASSERT(r.size() == 1);
}

TEST(store_flush_recover) {
    Store s; std::string v;
    for (int i = 0; i < 20; i++) {
        std::string k = "fk" + std::to_string(i);
        s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("fv"));
    }
    ASSERT(s.flush().ok());
    ASSERT(s.fetch_kv_with_page_hint(Slice("fk0"), v).ok());
    ASSERT(s.fetch_kv_with_page_hint(Slice("fk19"), v).ok());
}

TEST(store_multi_flush) {
    Store s; std::string v;
    for (int round = 0; round < 4; round++) {
        for (int i = 0; i < 10; i++) {
            std::string k = "r" + std::to_string(round) + "k" + std::to_string(i);
            s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
        }
        s.flush();
    }
    ASSERT(s.fetch_kv_with_page_hint(Slice("r0k0"), v).ok());
    ASSERT(s.fetch_kv_with_page_hint(Slice("r3k9"), v).ok());
}

TEST(store_compact_after_flush) {
    Store s;
    for (int i = 0; i < 40; i++) {
        std::string k = "ck" + std::to_string(i);
        s.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("cv"));
        if (i % 10 == 9) s.flush();
    }
    ASSERT(s.compact_level(0).ok());
    ASSERT(s.compact_level(1).ok());
}

TEST(btree_empty_lookup) {
    BTree t; std::string v;
    ASSERT(t.btree_lookup_kv(Slice("k"), v).is_not_found());
}

TEST(btree_insert_order) {
    BTree t(4); std::string v;
    std::vector<std::string> keys = {"zoo","apple","mango","banana","cherry","date"};
    for (auto& k : keys)
        t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
    for (auto& k : keys) {
        ASSERT(t.btree_lookup_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), v).ok());
    }
}

TEST(btree_remove_middle) {
    BTree t(8); std::string v;
    for (int i = 0; i < 10; i++) {
        std::string k = "k" + std::to_string(i);
        t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
    }
    ASSERT(t.btree_remove_kv(Slice("k5")).ok());
    ASSERT(t.btree_lookup_kv(Slice("k5"), v).is_not_found());
    ASSERT(t.btree_lookup_kv(Slice("k4"), v).ok());
}

TEST(btree_large_fanout) {
    BTree t(32); std::string v;
    for (int i = 0; i < 200; i++) {
        std::string k = std::string(8, (char)('a' + i % 26)) + std::to_string(i);
        t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
    }
    ASSERT(t.entry_count() == 200);
}

TEST(btree_small_fanout) {
    BTree t(3); std::string v;
    for (int i = 0; i < 50; i++) {
        std::string k = "k" + std::to_string(i);
        t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
    }
    ASSERT(t.depth() > 1);
    ASSERT(t.entry_count() == 50);
}

TEST(wal_empty_recover) {
    WriteAheadLog w; std::vector<WalRecord> recs;
    ASSERT(w.recover(recs).ok());
    ASSERT(recs.empty());
}

TEST(wal_single_record) {
    WriteAheadLog w;
    w.append(WalRecordType::Put, 1, Slice("k"), Slice("v"));
    std::vector<WalRecord> recs; w.recover(recs);
    ASSERT(recs.size() == 1);
    ASSERT(recs[0].key == "k" && recs[0].value == "v");
}

TEST(wal_rotate_checkpoint_cycle) {
    WriteAheadLog w;
    for (int cycle = 0; cycle < 5; cycle++) {
        for (int i = 0; i < 10; i++) {
            std::string k = "k" + std::to_string(cycle*10+i);
            w.append(WalRecordType::Put, (SeqNum)(cycle*10+i),
                     Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), Slice("v"));
        }
        w.rotate();
        if (cycle >= 2) w.compact_sealed_log();
    }
    std::vector<WalRecord> recs; w.recover(recs);
    ASSERT(!recs.empty());
}

TEST(encoding_empty) {
    PrefixEncoder enc; ASSERT(enc.empty()); ASSERT(enc.count() == 0);
    auto data = enc.emit_compressed_block(); ASSERT(data.empty());
}

TEST(encoding_single_key) {
    PrefixEncoder enc;
    enc.encode_prefix_key(Slice("hello"));
    ASSERT(enc.count() == 1);
    auto data = enc.emit_compressed_block();
    Slice encoded(reinterpret_cast<const uint8_t*>(data.data()), data.size());
    PrefixDecoder dec(encoded);
    std::string k; ASSERT(dec.next(k)); ASSERT(k == "hello");
    ASSERT(!dec.next(k));
}

TEST(encoding_prefix_sharing) {
    PrefixEncoder enc;
    std::vector<std::string> keys;
    for (int i = 0; i < 10; i++) keys.push_back("same_prefix_" + std::to_string(i));
    for (auto& k : keys)
        enc.encode_prefix_key(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
    auto data = enc.emit_compressed_block();
    ASSERT(data.size() < 200);
    Slice encoded(reinterpret_cast<const uint8_t*>(data.data()), data.size());
    PrefixDecoder dec(encoded); std::string k; int cnt = 0;
    while (dec.next(k)) cnt++;
    ASSERT(cnt == 10);
}

TEST(bloom_empty) {
    BloomFilter bf(100);
    ASSERT(bf.inserted() == 0);
    ASSERT(!bf.might_contain(Slice("k")));
}

TEST(bloom_insert_query) {
    BloomFilter bf(100);
    bf.btree_insert_kv(Slice("key1")); bf.btree_insert_kv(Slice("key2")); bf.btree_insert_kv(Slice("key3"));
    ASSERT(bf.might_contain(Slice("key1")));
    ASSERT(bf.might_contain(Slice("key2")));
    ASSERT(bf.might_contain(Slice("key3")));
    ASSERT(bf.inserted() == 3);
}

TEST(bloom_false_positive_rate) {
    BloomFilter bf(10000, 0.01);
    for (int i = 0; i < 10000; i++) {
        std::string k = "present:" + std::to_string(i);
        bf.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
    }
    int fp = 0;
    for (int i = 0; i < 1000; i++) {
        std::string k = "absent:" + std::to_string(i);
        if (bf.might_contain(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()))) fp++;
    }
    ASSERT(fp <= 50);
}

TEST(cache_basic_ops) {
    LRUCache c(4096); std::string v;
    c.btree_insert_kv(Slice("a"), Slice("1")); c.btree_insert_kv(Slice("btree_depth_oob"), Slice("2"));
    ASSERT(c.btree_lookup_kv(Slice("a"), v) && v == "1");
    ASSERT(c.btree_lookup_kv(Slice("btree_depth_oob"), v) && v == "2");
    ASSERT(!c.btree_lookup_kv(Slice("c"), v));
    c.erase(Slice("a"));
    ASSERT(!c.btree_lookup_kv(Slice("a"), v));
}

TEST(cache_capacity_eviction) {
    LRUCache c(64);
    for (int i = 0; i < 20; i++) {
        std::string k = "k" + std::to_string(i), v = "v" + std::to_string(i);
        c.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                 Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
    }
    ASSERT(c.usage() <= c.capacity());
}

TEST(skiplist_basic) {
    Options opts; MemTable2 m(opts);
    m.put(Slice("a"), Slice("1"), 1);
    m.put(Slice("btree_depth_oob"), Slice("2"), 2);
    m.put(Slice("c"), Slice("3"), 3);
    std::string v;
    ASSERT(m.get(Slice("a"), v) && v == "1");
    ASSERT(m.get(Slice("btree_depth_oob"), v) && v == "2");
    ASSERT(m.get(Slice("c"), v) && v == "3");
    ASSERT(!m.get(Slice("d"), v));
}

TEST(skiplist_overwrite) {
    Options opts; MemTable2 m(opts);
    m.put(Slice("k"), Slice("v1"), 1);
    m.put(Slice("k"), Slice("v2"), 2);
    std::string v; ASSERT(m.get(Slice("k"), v) && v == "v2");
}

TEST(skiplist_delete) {
    Options opts; MemTable2 m(opts);
    m.put(Slice("k"), Slice("v"), 1);
    m.del(Slice("k"), 2);
    std::string v; ASSERT(!m.get(Slice("k"), v));
}

TEST(statistics_basic) {
    Statistics s;
    for (int i = 0; i < 100; i++) s.increment(StatId::PutCount);
    ASSERT(s.fetch_kv_with_page_hint(StatId::PutCount) == 100);
    s.increment(StatId::GetCount, 50);
    ASSERT(s.fetch_kv_with_page_hint(StatId::GetCount) == 50);
    s.reset();
    ASSERT(s.fetch_kv_with_page_hint(StatId::PutCount) == 0);
}

TEST(histogram_basic) {
    Histogram h;
    for (uint64_t i = 1; i <= 1000; i++) h.add(i);
    auto d = h.data();
    ASSERT(d.count == 1000);
    ASSERT(d.min == 1);
    ASSERT(d.max == 1000);
    ASSERT(d.average > 0);
}

TEST(util_string_ops) {
    ASSERT(starts_with("hello world", "hello"));
    ASSERT(ends_with("hello world", "world"));
    ASSERT(!starts_with("hello", "world"));
    ASSERT(to_lower("ABC") == "abc");
    ASSERT(to_upper("abc") == "ABC");
    ASSERT(trim_string("  hi  ") == "hi");
    ASSERT(trim_string("") == "");
    auto p = split_string("a,b,c,d", ',');
    ASSERT(p.size() == 4 && p[0] == "a" && p[3] == "d");
    ASSERT(join_strings(p, "|") == "a|b|c|d");
}

TEST(util_hash_functions) {
    uint8_t data[] = "hello world";
    uint64_t h1 = hash_fnv1a(data, 11);
    uint64_t h2 = hash_murmur3(data, 8);
    uint64_t h3 = hash_xxhash64(data, 11);
    ASSERT(h1 != 0); ASSERT(h2 != 0); ASSERT(h3 != 0);
    ASSERT(h1 != h2);
}

TEST(key_range_basic) {
    KeyRange r; r.start = "c"; r.end = "m";
    r.start_inclusive = true; r.end_inclusive = false;
    ASSERT(r.btree_contains_kv(Slice("c")));
    ASSERT(r.btree_contains_kv(Slice("g")));
    ASSERT(!r.btree_contains_kv(Slice("m")));
    ASSERT(!r.btree_contains_kv(Slice("a")));
    ASSERT(!r.btree_contains_kv(Slice("z")));
}

TEST(key_range_overlap) {
    KeyRange r1; r1.start = "a"; r1.end = "m";
    KeyRange r2; r2.start = "f"; r2.end = "z";
    ASSERT(r1.overlaps(r2));
    KeyRange r3; r3.start = "n"; r3.end = "z";
    ASSERT(!r1.overlaps(r3));
}

TEST(global_index_basic) {
    GlobalIndex idx;
    ASSERT(!idx.may_contain(Slice("k")));
    SortedRun run; run.min_key="a"; run.max_key="m"; run.run_id=1;
    run.entry_count=10; run.level=0; run.sealed=true;
    idx.add_run(run);
    ASSERT(idx.may_contain(Slice("g")));
    ASSERT(!idx.may_contain(Slice("z")));
    idx.remove_run(0, 1);
    ASSERT(!idx.may_contain(Slice("g")));
}

TEST(key_range_index_basic) {
    KeyRangeIndex idx;
    idx.insert("a", "m", 1, 0);
    idx.insert("n", "z", 2, 0);
    auto hits = idx.find_overlapping(Slice("g"));
    ASSERT(hits.size() == 1 && hits[0] == 1);
    auto hits2 = idx.find_range(Slice("e"), Slice("p"));
    ASSERT(hits2.size() == 2);
    idx.remove(1);
    ASSERT(idx.size() == 1);
}

TEST(policy_leveled_basic) {
    LevelManifest m;
    LeveledCompactionPolicy p;
    ASSERT(!p.should_compact(m, 0));
    for (int i = 0; i < 10; i++) {
        SortedRun r; r.entry_count = 100000; r.min_key="a"; r.max_key="z";
        for(int j=0;j<5;j++){KeyValue kv;kv.key="k"+std::to_string(j);r.entries.push_back(kv);}
        m.push_run(0, r);
    }
}

TEST(segment_basic) {
    Segment s(1, 0);
    ASSERT(s.id() == 1);
    ASSERT(s.record_count() == 0);
    s.append(WalRecordType::Put, 1, Slice("k"), Slice("v"));
    ASSERT(s.record_count() == 1);
    s.seal();
    ASSERT(s.is_sealed());
}

TEST(segment_set_basic) {
    SegmentSet ss;
    auto* active = ss.active();
    ASSERT(active != nullptr);
    active->append(WalRecordType::Put, 1, Slice("k1"), Slice("v1"));
    active->append(WalRecordType::Put, 2, Slice("k2"), Slice("v2"));
    ss.rotate();
    ASSERT(ss.sealed_count() == 1);
    std::vector<WalRecord> recs;
    ss.recover_all(recs);
    ASSERT(recs.size() == 2);
}

TEST(write_batch_basic) {
    WriteBatch wb;
    wb.put(Slice("k1"), Slice("v1"));
    wb.put(Slice("k2"), Slice("v2"));
    wb.del(Slice("k3"));
    ASSERT(wb.count() == 3);
    ASSERT(wb.byte_size() > 0);
    wb.clear();
    ASSERT(wb.count() == 0);
}

TEST(tiered_cache_promotion) {
    TieredCache c(512, 4096);
    c.set(Slice("k1"), Slice("v1"));
    std::string v;
    ASSERT(c.get(Slice("k1"), v) && v == "v1");
    ASSERT(!c.get(Slice("missing"), v));
}

TEST(compaction_empty) {
    LevelManifest m;
    auto stats = nexus::nexus_compact_sorted_runs(m, 0, 1);
    ASSERT(stats.input_entries == 0);
}

TEST(compaction_with_data) {
    LevelManifest m;
    for (int run = 0; run < 5; run++) {
        SortedRun r;
        r.min_key = "a"; r.max_key = "z"; r.entry_count = 10;
        for (int i = 0; i < 10; i++) {
            KeyValue kv; kv.key = "k" + std::to_string(run*10+i); kv.value = "v";
            r.entries.push_back(kv);
        }
        m.push_run(0, r);
    }
    ASSERT(m.needs_compaction(0));
    auto stats = nexus::nexus_compact_sorted_runs(m, 0, 1);
    ASSERT(stats.output_entries > 0);
    ASSERT(m.run_count(1) > 0);
}

TEST(merge_finalize_empty) {
    LevelManifest m;
    auto stats = nexus::nexus_finalize_output_manifest(m, 0, 1);
    ASSERT(stats.output_entries == 0);
}

TEST(btree_duplicate_insert) {
    BTree t(4); std::string v;
    t.btree_insert_kv(Slice("k"), Slice("v1"));
    t.btree_insert_kv(Slice("k"), Slice("v2"));
    ASSERT(t.btree_lookup_kv(Slice("k"), v).ok() && v == "v2");
    ASSERT(t.entry_count() == 1);
}

TEST(store_large_value) {
    Store s; std::string v;
    std::string large_val(1024, 'x');
    s.put(Slice("k"), Slice(reinterpret_cast<const uint8_t*>(large_val.data()), large_val.size()));
    ASSERT(s.fetch_kv_with_page_hint(Slice("k"), v).ok());
    ASSERT(v.size() == 1024);
}

TEST(bloom_reset) {
    BloomFilter bf(100);
    bf.btree_insert_kv(Slice("k"));
    bf.reset();
    ASSERT(bf.inserted() == 0);
    ASSERT(!bf.might_contain(Slice("k")));
}

static void run_all_integration_tests() {
    printf("Integration Tests:\n");
    RUN(store_empty_get);
    RUN(store_single_put_get);
    RUN(store_update);
    RUN(store_delete_nonexistent);
    RUN(store_put_delete_get);
    RUN(store_100_puts);
    RUN(store_scan_empty);
    RUN(store_scan_single);
    RUN(store_flush_recover);
    RUN(store_multi_flush);
    RUN(store_compact_after_flush);
    RUN(btree_empty_lookup);
    RUN(btree_insert_order);
    RUN(btree_remove_middle);
    RUN(btree_large_fanout);
    RUN(btree_small_fanout);
    RUN(btree_duplicate_insert);
    RUN(wal_empty_recover);
    RUN(wal_single_record);
    RUN(wal_rotate_checkpoint_cycle);
    RUN(encoding_empty);
    RUN(encoding_single_key);
    RUN(encoding_prefix_sharing);
    RUN(bloom_empty);
    RUN(bloom_insert_query);
    RUN(bloom_false_positive_rate);
    RUN(bloom_reset);
    RUN(cache_basic_ops);
    RUN(cache_capacity_eviction);
    RUN(skiplist_basic);
    RUN(skiplist_overwrite);
    RUN(skiplist_delete);
    RUN(statistics_basic);
    RUN(histogram_basic);
    RUN(util_string_ops);
    RUN(util_hash_functions);
    RUN(key_range_basic);
    RUN(key_range_overlap);
    RUN(global_index_basic);
    RUN(key_range_index_basic);
    RUN(segment_basic);
    RUN(segment_set_basic);
    RUN(write_batch_basic);
    RUN(tiered_cache_promotion);
    RUN(compaction_empty);
    RUN(compaction_with_data);
    RUN(merge_finalize_empty);
    RUN(store_large_value);
    printf("\nIntegration: %d/%d passed\n", g_pass, g_total);
}

int main(int argc, char** argv) {
    (void)argc; (void)argv;
    run_all_integration_tests();
    return g_fail > 0 ? 1 : 0;
}
