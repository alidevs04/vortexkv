#include "engine/store.h"
#include "core/encoding.h"
#include <cstdint>
#include <cstring>

using namespace nexus;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 6) return 0;

    size_t pos = 0;
    auto read_byte = [&]() -> uint8_t { return pos < size ? data[pos++] : 0; };

    uint8_t prefix_len = (read_byte() % 8) + 1;
    std::string prefix;
    for (uint8_t i = 0; i < prefix_len && pos < size; i++) prefix += (char)data[pos++];
    if (prefix.empty()) prefix = "aa";

    uint8_t key_count       = read_byte() % 32 + 2;
    uint8_t extension_count = read_byte() % 8  + 1;
    uint64_t ext_seed       = 0;
    if (pos + 7 < size) {
        for (int i = 0; i < 8; i++) ext_seed = (ext_seed << 8) | data[pos++];
    }

    StoreOptions opts_; opts_.enable_wal = false;
    Store store(opts_);
    for (uint8_t i = 0; i < key_count && pos < size; i++) {
        std::string k = prefix + ":" + std::to_string(i);
        std::string v(4, 'x');
        Slice ks(reinterpret_cast<const uint8_t*>(k.data()), k.size());
        Slice vs(reinterpret_cast<const uint8_t*>(v.data()), v.size());
        store.put(ks, vs);
    }

    uint64_t seed = ext_seed * 0x9e3779b97f4a7c15ULL;
    std::string ext_prefix;
    for (int i = 0; i < 4; i++) {
        ext_prefix += (char)('a' + ((seed >> (i * 16)) & 0xFF) % 26);
    }

    for (uint8_t i = 0; i < extension_count; i++) {
        std::string k = ext_prefix + ":" + std::to_string(i);
        std::string v(4, 'z');
        Slice ks(reinterpret_cast<const uint8_t*>(k.data()), k.size());
        Slice vs(reinterpret_cast<const uint8_t*>(v.data()), v.size());
        store.put(ks, vs);
    }

    store.flush();

    std::vector<KeyValue> results;
    Slice start(reinterpret_cast<const uint8_t*>("\x00"), 1);
    Slice end(reinterpret_cast<const uint8_t*>("\xFF"), 1);
    store.scan_range_with_hint(start, end, results);

    PrefixEncoder enc(8);
    for (auto& kv : results) {
        Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
        enc.encode_prefix_key(ks);
    }
    auto encoded = enc.emit_compressed_block();
    (void)encoded;

    return 0;
}
