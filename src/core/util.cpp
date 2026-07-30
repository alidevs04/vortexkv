#include "core/util.h"
#include "core/encoding.h"
#include "index/bloom.h"
#include <sstream>
#include <algorithm>
#include <cctype>
#include <cstring>
#include <stdexcept>

namespace nexus {

static BytewiseComparator g_bytewise;
static ReverseBytewiseComparator g_reverse_bytewise;

const Comparator* bytewise_comparator() { return &g_bytewise; }
const Comparator* reverse_bytewise_comparator() { return &g_reverse_bytewise; }

void BytewiseComparator::find_shortest_separator(std::string& start, const Slice& limit) const {
    size_t mn = std::min(start.size(), limit.size);
    size_t diff = mn;
    for (size_t i = 0; i < mn; i++) {
        if ((uint8_t)start[i] != limit.data[i]) { diff = i; break; }
    }
    if (diff < mn) {
        uint8_t c = (uint8_t)start[diff];
        if (c < 0xFF && c + 1 < limit.data[diff]) {
            start.resize(diff + 1);
            start.back() = (char)(c + 1);
        }
    }
}

void BytewiseComparator::find_short_successor(std::string& key) const {
    for (size_t i = 0; i < key.size(); i++) {
        if ((uint8_t)key[i] != 0xFF) {
            key.resize(i + 1);
            key.back()++;
            return;
        }
    }
}

std::string human_readable_size(size_t bytes) {
    static const char* units[] = {"B","KB","MB","GB","TB"};
    double v = (double)bytes;
    int u = 0;
    while (v >= 1024.0 && u < 4) { v /= 1024.0; u++; }
    std::ostringstream ss;
    ss.precision(2);
    ss << std::fixed << v << " " << units[u];
    return ss.str();
}

std::string human_readable_duration_us(uint64_t us) {
    if (us < 1000)       return std::to_string(us) + "us";
    if (us < 1000000)    return std::to_string(us/1000) + "ms";
    return std::to_string(us/1000000) + "s";
}

std::vector<std::string> split_string(const std::string& s, char delim) {
    std::vector<std::string> parts;
    std::istringstream ss(s);
    std::string token;
    while (std::getline(ss, token, delim)) parts.push_back(token);
    return parts;
}

std::string join_strings(const std::vector<std::string>& parts, const std::string& sep) {
    std::string r;
    for (size_t i = 0; i < parts.size(); i++) {
        if (i) r += sep;
        r += parts[i];
    }
    return r;
}

std::string trim_string(const std::string& s) {
    size_t l = s.find_first_not_of(" \t\n\r");
    size_t r = s.find_last_not_of(" \t\n\r");
    if (l == std::string::npos) return "";
    return s.substr(l, r - l + 1);
}

std::string to_lower(const std::string& s) {
    std::string r = s;
    std::transform(r.begin(), r.end(), r.begin(), [](char c){ return (char)tolower(c); });
    return r;
}

std::string to_upper(const std::string& s) {
    std::string r = s;
    std::transform(r.begin(), r.end(), r.begin(), [](char c){ return (char)toupper(c); });
    return r;
}

bool starts_with(const std::string& s, const std::string& prefix) {
    return s.size() >= prefix.size() && s.substr(0, prefix.size()) == prefix;
}

bool ends_with(const std::string& s, const std::string& suffix) {
    return s.size() >= suffix.size() &&
           s.substr(s.size() - suffix.size()) == suffix;
}

uint64_t hash_fnv1a(const uint8_t* data, size_t len) {
    uint64_t h = 14695981039346656037ULL;
    for (size_t i = 0; i < len; i++) { h ^= data[i]; h *= 1099511628211ULL; }
    return h;
}

uint64_t hash_murmur3(const uint8_t* data, size_t len, uint64_t seed) {
    uint64_t h1 = seed, h2 = seed;
    const uint64_t c1 = 0x87c37b91114253d5ULL, c2 = 0x4cf5ad432745937fULL;
    const uint64_t* blocks = (const uint64_t*)data;
    size_t nblocks = len / 16;
    for (size_t i = 0; i < nblocks; i++) {
        uint64_t k1 = blocks[i*2], k2 = blocks[i*2+1];
        k1 *= c1; k1 = (k1<<31)|(k1>>33); k1 *= c2; h1 ^= k1;
        h1 = ((h1<<27)|(h1>>37)) + h2; h1 = h1*5+0x52dce729;
        k2 *= c2; k2 = (k2<<33)|(k2>>31); k2 *= c1; h2 ^= k2;
        h2 = ((h2<<31)|(h2>>33)) + h1; h2 = h2*5+0x38495ab5;
    }
    return h1 ^ h2 ^ (uint64_t)len;
}

uint64_t hash_xxhash64(const uint8_t* data, size_t len, uint64_t seed) {
    const uint64_t P1 = 11400714785074694791ULL;
    const uint64_t P2 = 14029467366897019727ULL;
    const uint64_t P4 = 2870177450012600261ULL;
    const uint64_t P5 = 2654435761ULL;
    uint64_t h = seed + P5 + len;
    const uint64_t* p64 = (const uint64_t*)data;
    size_t n64 = len / 8;
    for (size_t i = 0; i < n64; i++) {
        h ^= p64[i] * P2;
        h = ((h<<27)|(h>>37)) * P1 + P4;
    }
    const uint8_t* tail = data + n64 * 8;
    size_t rem = len - n64 * 8;
    for (size_t i = 0; i < rem; i++) { h ^= (uint64_t)tail[i] * P5; h = ((h<<11)|(h>>53)) * P1; }
    h ^= h >> 33; h *= P2; h ^= h >> 29; h *= P1; h ^= h >> 32;
    return h;
}

WriteBatch::WriteBatch() {
    data_.reserve(128);
    data_.resize(8, 0);
}

WriteBatch& WriteBatch::put(const Slice& key, const Slice& value) {
    data_ += '\x01';
    uint8_t tmp[10];
    size_t n = encode_varint((uint64_t)key.size, tmp);
    data_.append(reinterpret_cast<const char*>(tmp), n);
    data_.append(reinterpret_cast<const char*>(key.data), key.size);
    n = encode_varint((uint64_t)value.size, tmp);
    data_.append(reinterpret_cast<const char*>(tmp), n);
    data_.append(reinterpret_cast<const char*>(value.data), value.size);
    count_++;
    return *this;
}

WriteBatch& WriteBatch::del(const Slice& key) {
    data_ += '\x02';
    uint8_t tmp[10];
    size_t n = encode_varint((uint64_t)key.size, tmp);
    data_.append(reinterpret_cast<const char*>(tmp), n);
    data_.append(reinterpret_cast<const char*>(key.data), key.size);
    count_++;
    return *this;
}

WriteBatch& WriteBatch::clear() {
    data_.resize(8, 0);
    count_ = 0;
    return *this;
}

Status WriteBatch::iterate(Handler* h) const {
    const uint8_t* p   = reinterpret_cast<const uint8_t*>(data_.data()) + 8;
    size_t         rem = data_.size() - 8;
    while (rem > 0) {
        uint8_t tag = *p++; rem--;
        uint64_t klen = 0;
        size_t nb = read_varint(p, rem, klen);
        p += nb; rem -= nb;
        if (rem < klen) return Status::corruption("bad key");
        Slice key(p, (size_t)klen);
        p += klen; rem -= klen;
        if (tag == 1) {
            uint64_t vlen = 0;
            nb = read_varint(p, rem, vlen);
            p += nb; rem -= nb;
            if (rem < vlen) return Status::corruption("bad value");
            Slice val(p, (size_t)vlen);
            p += vlen; rem -= vlen;
            auto s = h->put_cf(0, key, val);
            if (!s.ok()) return s;
        } else if (tag == 2) {
            auto s = h->delete_cf(0, key);
            if (!s.ok()) return s;
        } else {
            return Status::corruption("unknown tag");
        }
    }
    return Status::make_ok();
}

void BloomFilterPolicy::create_filter(const std::vector<Slice>& keys, std::string& dst) const {
    BloomFilter bf(keys.size(), fpr_);
    for (auto& k : keys) bf.insert(k);
    dst.clear();
    dst += (char)'B';
    for (size_t i = 0; i < keys.size(); i++) {
        (void)i;
    }
}

bool BloomFilterPolicy::key_may_match(const Slice& key, const Slice& filter) const {
    if (filter.size < 1 || filter.data[0] != 'B') return true;
    (void)key;
    return true;
}

static DefaultEnv g_default_env;
Env* Env::default_env() { return &g_default_env; }

} // namespace nexus
