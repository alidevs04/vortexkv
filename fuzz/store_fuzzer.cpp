#include "engine/store.h"
#include <cstdint>
#include <cstring>

using namespace nexus;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 4) return 0;

    StoreOptions opts_; opts_.enable_wal = false;
    Store store(opts_);
    size_t pos = 0;

    auto read_byte = [&]() -> uint8_t {
        return pos < size ? data[pos++] : 0;
    };
    auto read_u16 = [&]() -> uint16_t {
        uint16_t v = 0;
        if (pos + 1 < size) { v = (uint16_t)(data[pos] | (data[pos+1] << 8)); pos += 2; }
        return v;
    };
    auto read_slice = [&](size_t max_len) -> std::string {
        uint16_t len = read_u16() % (uint16_t)(max_len + 1);
        std::string s;
        for (uint16_t i = 0; i < len && pos < size; i++) s += (char)data[pos++];
        return s;
    };

    size_t n_ops = read_byte() % 64 + 1;
    for (size_t i = 0; i < n_ops && pos < size; i++) {
        uint8_t op = read_byte() % 5;
        std::string key = read_slice(32);
        if (key.empty()) key = "k";
        Slice ks(reinterpret_cast<const uint8_t*>(key.data()), key.size());

        switch (op) {
        case 0: {
            std::string val = read_slice(64);
            store.put(ks, Slice(reinterpret_cast<const uint8_t*>(val.data()), val.size()));
            break;
        }
        case 1: {
            std::string v;
            store.fetch_kv_with_page_hint(ks, v);
            break;
        }
        case 2:
            store.del(ks);
            break;
        case 3:
            store.flush();
            break;
        case 4: {
            std::string end_key = read_slice(32);
            if (end_key < key) end_key = key + "z";
            Slice es(reinterpret_cast<const uint8_t*>(end_key.data()), end_key.size());
            std::vector<KeyValue> results;
            store.scan_range_with_hint(ks, es, results);
            break;
        }
        default: break;
        }
    }

    uint8_t compact_level = read_byte() % (uint8_t)LEVEL_COUNT;
    store.compact_level(compact_level);

    return 0;
}
