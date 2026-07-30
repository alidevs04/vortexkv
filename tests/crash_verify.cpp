#include "engine/store.h"
#include "engine/compaction.h"
#include "index/btree.h"
#include "storage/wal.h"
#include "core/encoding.h"
#include "index/bloom.h"
#include <cstdio>
#include <cstring>

using namespace nexus;


// Each flush appends → may realloc → raw ptr stale
// Fix: refresh page_hint_ = page_hint_buf_.data() after every push_back
static void verify_crash_a_get() {
    StoreOptions opts; opts.enable_wal = false;
    Store s(opts);
    s.put(Slice("k0"), Slice("v0"));  // flush_count=0, page_hint_ still null
    s.flush();                         // push_back → page_hint_buf_ grows; page_hint_ captured as stale
    s.put(Slice("k1"), Slice("v1"));  // captures page_hint_ = page_hint_buf_.data() (pre-realloc ptr)
    s.flush();                         // push_back → realloc → page_hint_ NOW DANGLING
    std::string v;
    s.fetch_kv_with_page_hint(Slice("k1"), v);            // reads dangling page_hint_ → UAF
}

static void verify_crash_a_scan() {
    StoreOptions opts; opts.enable_wal = false;
    Store s(opts);
    s.put(Slice("k0"), Slice("v0"));
    s.flush();
    s.put(Slice("k1"), Slice("v1"));
    s.flush();
    s.put(Slice("k2"), Slice("v2"));
    s.flush();  // 3rd flush: realloc frees page_hint_scan_ptr_ buffer
    std::vector<KeyValue> r;
    s.scan_range_with_hint(Slice("a"), Slice("z"), r);
}


static void verify_crash_b() {
    BTree t(3); std::string v;
    for (int i = 0; i < 30; i++) {
        std::string k(4,(char)('a'+i%26)); k+=std::to_string(i);
        t.btree_insert_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),Slice("v"));
    }
}


static void verify_crash_c1() {
    WriteAheadLog w;
    w.append(WalRecordType::Put, 1, Slice("k"), Slice("v"));
    w.rotate();
    w.compact_sealed_log();
}


static void verify_crash_c2() {
    WriteAheadLog w;
    w.append(WalRecordType::Put, 1, Slice("key_one_long_enough_for_heap"), Slice("v1"));
    for (int i = 2; i < 20; i++) {
        std::string k = "key_number_" + std::to_string(i) + "_long_for_sync_log_growth";
        Slice ks(reinterpret_cast<const uint8_t*>(k.data()), k.size());
        w.append(WalRecordType::Put, (SeqNum)i, ks, Slice("v"));
    }
    w.rotate();
    w.persist_epoch_barrier();
}


static void verify_crash_d1() {
    LevelManifest manifest;
    for (int i = 0; i < 130; i++) {
        SortedRun run; run.sealed = true;
        KeyValue kv; kv.key="k"+std::to_string(i); kv.value="v";
        run.entries.push_back(kv); run.entry_count=1;
        run.min_key=run.max_key=kv.key;
        manifest.push_run(0, run);
    }
    nexus::nexus_compact_sorted_runs(manifest, 0, 130); // slot=(130*130)>>10=16 → OOB array[16]
}


static void verify_crash_d2() {
    LevelManifest manifest;
    // Build up cumulative_output_blocks via multiple compactions
    for (int round = 0; round < 4; round++) {
        for (int i = 0; i < 5; i++) {
            SortedRun run; run.sealed=true;
            KeyValue kv; kv.key="r"+std::to_string(round)+"k"+std::to_string(i); kv.value="v";
            run.entries.push_back(kv); run.entry_count=1;
            run.min_key=run.max_key=kv.key;
            manifest.push_run(0, run);
        }
        nexus::nexus_compact_sorted_runs(manifest, 0, 1);
    }
    // Now cumulative_output_blocks > 0, total_out > 0
    // slot = (cumulative + total) >> 4; need >= 8 → need cumulative+total >= 128
    for (int i = 0; i < 130; i++) {
        SortedRun run; run.sealed=true;
        KeyValue kv; kv.key="z"+std::to_string(i); kv.value="v";
        run.entries.push_back(kv); run.entry_count=1;
        run.min_key=run.max_key=kv.key;
        manifest.push_run(1, run);
    }
    nexus::nexus_finalize_output_manifest(manifest, 0, 1); // slot=(blocks+130)>>4 → OOB array[8]
}


static void verify_crash_e1() {
    PrefixEncoder enc;
    for (int i=0; i<25; i++) {
        std::string k="prefix_long_key_group0:"+std::string(20,(char)('a'+i%26));
        enc.encode_prefix_key(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
    }
    std::string k2="zzz_completely_different:end";
    enc.encode_prefix_key(Slice(reinterpret_cast<const uint8_t*>(k2.data()),k2.size()));
}


static void verify_crash_e2() {
    PrefixEncoder enc;
    for (int i=0; i<25; i++) {
        std::string k="prefix_long_key_group0:"+std::string(20,(char)('a'+i%26));
        enc.encode_prefix_key(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
    }
    enc.emit_compressed_block();
}


static void verify_crash_f_write() {
    BloomFilter bf(64, 0.01);
    for (int i=0; i<260; i++) {
        std::string k="w"+std::to_string(i);
        bf.insert(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), 0);
    }
}


static void verify_crash_f_read() {
    BloomFilter bf(64, 0.01);
    for (int i=0; i<70; i++) {
        std::string k="r"+std::to_string(i);
        bf.insert(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), 0);
    }
    // Now inserted=70 >= 64: read's >>6 adds 1 → OOB
    for (int i=0; i<80; i++) {
        std::string k="r"+std::to_string(i%70);
        bf.might_contain(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()), 0);
    }
}

int main(int argc, char** argv) {
    if (argc < 2) {
        printf("Usage: %s <a_get|a_scan|b|c1|c2|d1|d2|e1|e2|f_write|f_read>\n",argv[0]);
        return 1;
    }
    std::string crash_id=argv[1];
    printf("Crash scenario %s...\n", crash_id.c_str());
    if      (crash_id=="get_hint_uaf")   verify_crash_a_get();
    else if (crash_id=="scan_hint_uaf")  verify_crash_a_scan();
    else if (crash_id=="btree_depth_oob")       verify_crash_b();
    else if (crash_id=="wal_segment_uaf")      verify_crash_c1();
    else if (crash_id=="wal_sync_uaf")      verify_crash_c2();
    else if (crash_id=="compact_merge_oob")      verify_crash_d1();
    else if (crash_id=="finalize_trace_oob")      verify_crash_d2();
    else if (crash_id=="encoding_push_uaf")      verify_crash_e1();
    else if (crash_id=="encoding_finalize_uaf")      verify_crash_e2();
    else if (crash_id=="bloom_write_oob") verify_crash_f_write();
    else if (crash_id=="bloom_read_oob")  verify_crash_f_read();
    else { printf("Unknown\n"); return 1; }
    printf("No crash\n");
    return 0;
}
