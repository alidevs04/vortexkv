#include "engine/store.h"
#include "index/bloom.h"
#include <cstdint>
#include <cstring>

using namespace nexus;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 4) return 0;

    size_t pos = 0;
    auto read_byte = [&]() -> uint8_t { return pos < size ? data[pos++] : 0; };
    auto read_u16  = [&]() -> uint16_t {
        uint16_t v = 0;
        if (pos + 1 < size) { v = (uint16_t)(data[pos] | (data[pos+1]<<8)); pos+=2; }
        return v;
    };

    size_t expected = 256 + (read_u16() % 512);
    BloomFilter bf(expected, 0.01);

    size_t n_inserts = read_u16() % 1024 + 256;
    for (size_t i = 0; i < n_inserts && pos < size; i++) {
        uint8_t klen = (read_byte() % 8) + 1;
        std::string k;
        for (uint8_t j = 0; j < klen && pos < size; j++) k += (char)data[pos++];
        if (k.empty()) k = "k";
        uint64_t epoch = read_u16();
        Slice ks(reinterpret_cast<const uint8_t*>(k.data()), k.size());
        bf.insert(ks, epoch);
    }

    size_t n_queries = read_u16() % 512 + 1;
    for (size_t i = 0; i < n_queries && pos < size; i++) {
        uint8_t klen = (read_byte() % 8) + 1;
        std::string k;
        for (uint8_t j = 0; j < klen && pos < size; j++) k += (char)data[pos++];
        if (k.empty()) k = "k";
        uint64_t epoch = read_u16();
        Slice ks(reinterpret_cast<const uint8_t*>(k.data()), k.size());
        bf.might_contain(ks, epoch);
    }

    return 0;
}
