#include "index/btree.h"
#include <cstdint>

using namespace nexus;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 2) return 0;

    size_t fanout = 3 + (data[0] % 6);
    BTree tree(fanout);

    size_t pos = 1;
    auto read_byte = [&]() -> uint8_t { return pos < size ? data[pos++] : 0; };
    auto read_str  = [&](size_t mx) -> std::string {
        uint8_t len = read_byte() % (uint8_t)(mx + 1);
        std::string s;
        for (uint8_t i = 0; i < len && pos < size; i++) s += (char)data[pos++];
        return s;
    };

    size_t n_ops = read_byte() % 128 + 1;
    for (size_t i = 0; i < n_ops && pos < size; i++) {
        uint8_t op = read_byte() % 3;
        std::string key = read_str(24);
        if (key.empty()) key = std::string(1, (char)('a' + i % 26));
        Slice ks(reinterpret_cast<const uint8_t*>(key.data()), key.size());

        switch (op) {
        case 0: {
            std::string val = read_str(16);
            tree.btree_insert_kv(ks, Slice(reinterpret_cast<const uint8_t*>(val.data()), val.size()));
            break;
        }
        case 1: {
            std::string v;
            tree.btree_lookup_kv(ks, v);
            break;
        }
        case 2:
            tree.btree_remove_kv(ks);
            break;
        default: break;
        }
    }

    return 0;
}
