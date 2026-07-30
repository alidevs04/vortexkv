#pragma once
#include "core/types.h"
#include "engine/store.h"
#include "index/btree.h"
#include <cstdint>
#include <vector>
#include <string>

namespace nexus_fuzz {

struct FuzzInput {
    const uint8_t* data;
    size_t         size;
    size_t         pos;

    FuzzInput(const uint8_t* d, size_t s) : data(d), size(s), pos(0) {}

    uint8_t  read_u8()  { return pos < size ? data[pos++] : 0; }
    uint16_t read_u16() {
        uint16_t v = 0;
        if (pos + 1 < size) { v = (uint16_t)(data[pos]|(data[pos+1]<<8)); pos+=2; }
        return v;
    }
    uint32_t read_u32() {
        uint32_t v = 0;
        if (pos + 3 < size) {
            v = (uint32_t)data[pos]|((uint32_t)data[pos+1]<<8)|
                ((uint32_t)data[pos+2]<<16)|((uint32_t)data[pos+3]<<24);
            pos+=4;
        }
        return v;
    }
    uint64_t read_u64() {
        uint64_t hi = read_u32(), lo = read_u32();
        return ((uint64_t)hi << 32) | lo;
    }

    std::string read_bytes(size_t max_len) {
        uint8_t len = read_u8() % (uint8_t)(max_len+1);
        std::string s;
        for (uint8_t i=0; i < len && pos < size; i++) s += (char)data[pos++];
        return s;
    }

    std::string read_key()   { return read_bytes(32); }
    std::string read_value() { return read_bytes(128); }
    bool        read_bool()  { return (read_u8() & 1) != 0; }
    size_t      remaining()  const { return pos < size ? size - pos : 0; }
    bool        empty()      const { return pos >= size; }
};

enum class StoreOp : uint8_t {
    Put=0, Get=1, Delete=2, Flush=3, Scan=4,
    CompactL0=5, CompactL1=6, CompactL2=7,
    NumOps=8
};

struct FuzzScenario {
    std::vector<std::pair<StoreOp,std::string>> ops;
    size_t n_setup_puts = 0;

    static FuzzScenario decode(FuzzInput& in) {
        FuzzScenario sc;
        sc.n_setup_puts = in.read_u8() % 32;
        size_t n_ops = in.read_u8() % 64 + 1;
        for (size_t i = 0; i < n_ops && !in.empty(); i++) {
            uint8_t op_raw = in.read_u8() % (uint8_t)StoreOp::NumOps;
            std::string arg = in.read_key();
            sc.ops.push_back({(StoreOp)op_raw, arg});
        }
        return sc;
    }
};

void run_store_scenario(nexus::Store& store, const FuzzScenario& sc,
                        FuzzInput& in) {
    using namespace nexus;
    for (size_t i = 0; i < sc.n_setup_puts; i++) {
        std::string k = "setup_" + std::to_string(i);
        std::string v(8, 'v');
        store.put(Slice(reinterpret_cast<const uint8_t*>(k.data()), k.size()),
                  Slice(reinterpret_cast<const uint8_t*>(v.data()), v.size()));
    }

    for (auto& [op, arg] : sc.ops) {
        if (in.empty()) break;
        Slice ks(reinterpret_cast<const uint8_t*>(arg.data()),
                 arg.empty() ? 1 : arg.size());
        std::string dummy_key = arg.empty() ? "k" : arg;
        Slice dk(reinterpret_cast<const uint8_t*>(dummy_key.data()), dummy_key.size());

        switch (op) {
        case StoreOp::Put: {
            std::string v = in.read_value();
            store.put(dk, Slice(reinterpret_cast<const uint8_t*>(v.data()), v.size()));
            break;
        }
        case StoreOp::Get: {
            std::string out;
            store.get(dk, out);
            break;
        }
        case StoreOp::Delete:
            store.del(dk);
            break;
        case StoreOp::Flush:
            store.flush();
            break;
        case StoreOp::Scan: {
            std::string end_k = in.read_key();
            if (end_k < dummy_key) end_k = dummy_key + "z";
            Slice ek(reinterpret_cast<const uint8_t*>(end_k.data()), end_k.size());
            std::vector<nexus::KeyValue> res;
            store.scan(dk, ek, res);
            break;
        }
        case StoreOp::CompactL0: store.compact_level(0); break;
        case StoreOp::CompactL1: store.compact_level(1); break;
        case StoreOp::CompactL2: store.compact_level(2); break;
        default: break;
        }
    }
}

} // namespace nexus_fuzz
