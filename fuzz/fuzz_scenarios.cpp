#include "engine/store.h"
#include "index/btree.h"
#include "storage/wal.h"
#include "core/encoding.h"
#include "index/bloom.h"
#include <cstdint>
#include <vector>
#include <string>
#include <algorithm>

namespace nexus_fuzz {

struct ByteSource {
    const uint8_t* ptr;
    size_t         len;
    size_t         pos = 0;

    ByteSource(const uint8_t* p, size_t l) : ptr(p), len(l) {}

    uint8_t  u8()  { return pos < len ? ptr[pos++] : 0; }
    uint16_t u16() { uint16_t v=0; if(pos+1<len){v=(uint16_t)(ptr[pos]|(ptr[pos+1]<<8));pos+=2;} return v; }
    uint32_t u32() { uint32_t v=0; for(int i=0;i<4;i++){v|=(uint32_t)u8()<<(i*8);}return v; }
    uint64_t u64() { uint64_t h=u32(),l=u32(); return ((uint64_t)h<<32)|l; }
    bool     bit() { return (u8() & 1) != 0; }
    bool     eof() { return pos >= len; }
    size_t   rem() { return pos < len ? len-pos : 0; }

    std::string str(size_t max_len) {
        uint8_t n = u8() % (uint8_t)(max_len+1);
        std::string s;
        for(uint8_t i=0;i<n&&!eof();i++) s+=(char)ptr[pos++];
        return s;
    }

    std::string key_str()   { return str(32); }
    std::string value_str() { return str(64); }
};

struct StoreScenario {
    enum class Op : uint8_t { Put=0,Get=1,Del=2,Flush=3,Scan=4,Compact=5,Count=6 };

    struct Action { Op op; std::string key, value; uint8_t level=0; };

    std::vector<Action>  setup;
    std::vector<Action>  ops;
    bool                 flush_after_setup = false;
    bool                 compact_after_setup = false;

    static StoreScenario decode(ByteSource& src) {
        StoreScenario sc;
        uint8_t n_setup = src.u8() % 16;
        for(uint8_t i=0;i<n_setup&&!src.eof();i++) {
            Action a;
            a.op    = Op::Put;
            a.key   = src.key_str(); if(a.key.empty()) a.key="k";
            a.value = src.value_str();
            sc.setup.push_back(a);
        }
        sc.flush_after_setup = src.bit();
        sc.compact_after_setup = src.bit();
        uint8_t n_ops = src.u8() % 32 + 1;
        for(uint8_t i=0;i<n_ops&&!src.eof();i++) {
            Action a;
            a.op = (Op)(src.u8() % (uint8_t)Op::Count);
            a.key = src.key_str(); if(a.key.empty()) a.key="k";
            if(a.op == Op::Put) a.value = src.value_str();
            if(a.op == Op::Compact) a.level = src.u8() % nexus::LEVEL_COUNT;
            sc.ops.push_back(a);
        }
        return sc;
    }

    void run(nexus::Store& store) const {
        using namespace nexus;
        for(auto& a : setup) {
            Slice ks(reinterpret_cast<const uint8_t*>(a.key.data()),a.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(a.value.data()),a.value.size());
            store.put(ks,vs);
        }
        if(flush_after_setup) store.flush();
        if(compact_after_setup) store.compact_level(0);
        for(auto& a : ops) {
            Slice ks(reinterpret_cast<const uint8_t*>(a.key.data()),a.key.size());
            switch(a.op) {
            case Op::Put: {
                Slice vs(reinterpret_cast<const uint8_t*>(a.value.data()),a.value.size());
                store.put(ks,vs); break;
            }
            case Op::Get: { std::string v; store.fetch_kv_with_page_hint(ks,v); break; }
            case Op::Del: store.del(ks); break;
            case Op::Flush: store.flush(); break;
            case Op::Scan: {
                std::string end_k = a.key + "z";
                Slice ee(reinterpret_cast<const uint8_t*>(end_k.data()),end_k.size());
                std::vector<KeyValue> r; store.scan_range_with_hint(ks,ee,r); break;
            }
            case Op::Compact: store.compact_level((LevelId)a.level); break;
            default: break;
            }
        }
    }
};

struct BTreeScenario {
    enum class Op : uint8_t { Insert=0,Lookup=1,Remove=2,Count=3 };
    struct Action { Op op; std::string key, value; };

    size_t              fanout = 8;
    std::vector<Action> ops;

    static BTreeScenario decode(ByteSource& src) {
        BTreeScenario sc;
        sc.fanout = 3 + src.u8() % 14;
        uint8_t n = src.u8() % 64 + 1;
        for(uint8_t i=0;i<n&&!src.eof();i++) {
            Action a;
            a.op  = (Op)(src.u8() % (uint8_t)Op::Count);
            a.key = src.key_str(); if(a.key.empty()) a.key="k";
            if(a.op == Op::Insert) a.value = src.value_str();
            sc.ops.push_back(a);
        }
        return sc;
    }

    void run() const {
        using namespace nexus;
        BTree t(fanout);
        std::string v;
        for(auto& a : ops) {
            Slice ks(reinterpret_cast<const uint8_t*>(a.key.data()),a.key.size());
            switch(a.op) {
            case Op::Insert: {
                Slice vs(reinterpret_cast<const uint8_t*>(a.value.data()),a.value.size());
                t.insert(ks,vs); break;
            }
            case Op::Lookup: t.lookup(ks,v); break;
            case Op::Remove: t.remove(ks); break;
            default: break;
            }
        }
    }
};

struct WalScenario {
    enum class Op : uint8_t { Put=0,Delete=1,Rotate=2,Checkpoint=3,Sync=4,Recover=5,Count=6 };
    struct Action { Op op; nexus::SeqNum seq=0; std::string key,value; };

    std::vector<Action> ops;
    nexus::SeqNum       base_seq = 0;

    static WalScenario decode(ByteSource& src) {
        WalScenario sc;
        sc.base_seq = src.u64();
        uint8_t n = src.u8() % 32 + 1;
        nexus::SeqNum seq = sc.base_seq;
        for(uint8_t i=0;i<n&&!src.eof();i++) {
            Action a;
            a.op  = (Op)(src.u8() % (uint8_t)Op::Count);
            a.key = src.key_str(); if(a.key.empty()) a.key="k";
            if(a.op == Op::Put || a.op == Op::Delete) { a.seq = ++seq; }
            if(a.op == Op::Put) a.value = src.value_str();
            sc.ops.push_back(a);
        }
        return sc;
    }

    void run() const {
        using namespace nexus;
        WriteAheadLog wal;
        for(auto& a : ops) {
            Slice ks(reinterpret_cast<const uint8_t*>(a.key.data()),a.key.size());
            switch(a.op) {
            case Op::Put: {
                Slice vs(reinterpret_cast<const uint8_t*>(a.value.data()),a.value.size());
                wal.append(WalRecordType::Put,a.seq,ks,vs); break;
            }
            case Op::Delete: {
                Slice empty; wal.append(WalRecordType::Delete,a.seq,ks,empty); break;
            }
            case Op::Rotate:     wal.rotate(); break;
            case Op::Checkpoint: wal.compact_sealed_log(); break;
            case Op::Sync:       wal.persist_epoch_barrier(); break;
            case Op::Recover: {
                std::vector<WalRecord> recs; wal.recover(recs); break;
            }
            default: break;
            }
        }
        wal.persist_epoch_barrier();
        std::vector<WalRecord> final_recs; wal.recover(final_recs);
    }
};

struct CursorScenario {
    std::string          key_prefix;
    std::string          ext_prefix;
    uint8_t              key_count;
    uint8_t              ext_count;
    bool                 flush_first = false;
    bool                 compact_first = false;
    uint8_t              scan_limit = 100;

    static CursorScenario decode(ByteSource& src) {
        CursorScenario sc;
        sc.key_count    = src.u8() % 20 + 2;
        sc.ext_count    = src.u8() % 8 + 1;
        sc.flush_first  = src.bit();
        sc.compact_first= src.bit();
        sc.scan_limit   = src.u8() % 50 + 10;
        sc.key_prefix   = src.str(8); if(sc.key_prefix.empty()) sc.key_prefix = "aa";
        sc.ext_prefix   = src.str(4); if(sc.ext_prefix.empty()) sc.ext_prefix = "zz";
        return sc;
    }

    void run() const {
        using namespace nexus;
        Store store;
        for(uint8_t i=0;i<key_count;i++) {
            std::string k=key_prefix+":"+std::to_string(i), v(4,'x');
            store.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                      Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        }
        for(uint8_t i=0;i<ext_count;i++) {
            std::string k=ext_prefix+":"+std::to_string(i), v(4,'z');
            store.put(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()),
                      Slice(reinterpret_cast<const uint8_t*>(v.data()),v.size()));
        }
        if(flush_first) store.flush();
        if(compact_first) store.compact_level(0);
        std::vector<KeyValue> results;
        Slice s("\x00",1), e("\xFF",1);
        store.scan_range_with_hint(s,e,results);
        if(results.size() > scan_limit) results.resize(scan_limit);
        PrefixEncoder enc;
        for(auto& kv : results) {
            enc.encode_prefix_key(Slice(reinterpret_cast<const uint8_t*>(kv.key.data()),kv.key.size()));
        }
        enc.emit_compressed_block();
    }
};

} // namespace nexus_fuzz

namespace nexus_fuzz {

struct CompactionScenario {
    uint16_t n_writes;
    std::vector<std::string> write_keys;
    std::vector<uint8_t> compact_levels;

    static CompactionScenario decode(ByteSource& src) {
        CompactionScenario sc;
        sc.n_writes = src.u16() % 512 + 1;
        for (uint16_t i = 0; i < sc.n_writes && !src.eof(); i++) {
            uint8_t klen = (src.u8() % 16) + 1;
            std::string k;
            for (uint8_t j = 0; j < klen && !src.eof(); j++) k += (char)src.u8();
            if (k.empty()) k = "k";
            sc.write_keys.push_back(k);
        }
        uint8_t n_compact = src.u8() % 8 + 1;
        for (uint8_t i = 0; i < n_compact && !src.eof(); i++) {
            sc.compact_levels.push_back(src.u8() % nexus::LEVEL_COUNT);
        }
        return sc;
    }

    void run() const {
        using namespace nexus;
        Store store;
        for (auto& k : write_keys) {
            std::string v(4, 'v');
            Slice ks(reinterpret_cast<const uint8_t*>(k.data()),k.size());
            Slice vs(reinterpret_cast<const uint8_t*>(v.data()),v.size());
            store.put(ks, vs);
        }
        store.flush();
        for (auto lvl : compact_levels) store.compact_level((LevelId)lvl);
    }
};

struct MultiHarnessScenario {
    enum class Harness : uint8_t { Store=0, BTree=1, WAL=2, Cursor=3 };

    Harness                   primary;
    StoreScenario             store_sc;
    BTreeScenario             btree_sc;
    WalScenario               wal_sc;
    CursorScenario            cursor_sc;
    CompactionScenario        compact_sc;

    static MultiHarnessScenario decode(ByteSource& src) {
        MultiHarnessScenario sc;
        sc.primary     = (Harness)(src.u8() % 4);
        sc.store_sc    = StoreScenario::decode(src);
        sc.btree_sc    = BTreeScenario::decode(src);
        sc.wal_sc      = WalScenario::decode(src);
        sc.cursor_sc   = CursorScenario::decode(src);
        sc.compact_sc  = CompactionScenario::decode(src);
        return sc;
    }

    void run() const {
        switch (primary) {
        case Harness::Store:   { nexus::Store s; store_sc.run(s);  break; }
        case Harness::BTree:   btree_sc.run();   break;
        case Harness::WAL:     wal_sc.run();      break;
        case Harness::Cursor:  cursor_sc.run();   break;
        }
        compact_sc.run();
    }
};

struct FuzzStats {
    size_t total_inputs  = 0;
    size_t total_ops     = 0;
    size_t total_errors  = 0;
    size_t crashes_found = 0;

    void merge(const FuzzStats& other) {
        total_inputs  += other.total_inputs;
        total_ops     += other.total_ops;
        total_errors  += other.total_errors;
        crashes_found += other.crashes_found;
    }

    std::string summary() const {
        std::ostringstream ss;
        ss << "FuzzStats{inputs=" << total_inputs
           << " ops=" << total_ops
           << " errors=" << total_errors << "}";
        return ss.str();
    }
};

} // namespace nexus_fuzz
