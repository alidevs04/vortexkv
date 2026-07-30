#include "core/types.h"

namespace nexus {

} // namespace nexus
#include "core/types.h"
#include <cstring>

namespace nexus {

uint32_t compute_crc(const Slice& data) {
    return crc32_fast(data.data, data.size);
}

bool slices_equal(const Slice& a, const Slice& b) {
    return a.size == b.size && memcmp(a.data, b.data, a.size) == 0;
}

int compare_slices(const Slice& a, const Slice& b) {
    return a.compare(b);
}

std::string slice_to_hex(const Slice& s) {
    static const char hex[] = "0123456789abcdef";
    std::string r;
    for (size_t i = 0; i < s.size && i < 64; i++) {
        r += hex[(s.data[i] >> 4) & 0xF];
        r += hex[s.data[i] & 0xF];
    }
    return r;
}

SeqNum max_seq(SeqNum a, SeqNum b) { return a > b ? a : b; }
SeqNum min_seq(SeqNum a, SeqNum b) { return a < b ? a : b; }

} // namespace nexus
