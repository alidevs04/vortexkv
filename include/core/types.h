#pragma once
#include <cstdint>
#include <cstddef>
#include <cstring>
#include <string>
#include <vector>
#include <optional>
#include <memory>
#include <functional>
#include <stdexcept>
#include <cassert>
#include <array>

namespace nexus {

static constexpr size_t PAGE_SIZE      = 4096;
static constexpr size_t MAX_KEY_LEN    = 256;
static constexpr size_t MAX_VAL_LEN    = 65536;
static constexpr size_t LEVEL_COUNT    = 7;
static constexpr size_t FANOUT         = 32;
static constexpr size_t WAL_SEG_BYTES  = 65536;
static constexpr size_t BUFFER_PAGES   = 64;
static constexpr size_t BLOOM_BITS     = 8192;

using SeqNum  = uint64_t;
using PageId  = uint32_t;
using LevelId = uint8_t;

struct Slice {
    const uint8_t* data = nullptr;
    size_t         size = 0;

    Slice() = default;
    Slice(const uint8_t* d, size_t s) : data(d), size(s) {}
    explicit Slice(const std::string& s)
        : data(reinterpret_cast<const uint8_t*>(s.data())), size(s.size()) {}
    explicit Slice(const char* s)
        : data(reinterpret_cast<const uint8_t*>(s)), size(strlen(s)) {}

    bool empty()  const { return size == 0; }
    std::string str() const { return std::string(reinterpret_cast<const char*>(data), size); }

    int compare(const Slice& o) const {
        size_t mn = std::min(size, o.size);
        int r = memcmp(data, o.data, mn);
        if (r != 0) return r;
        return (size < o.size) ? -1 : (size > o.size) ? 1 : 0;
    }
    bool operator<(const Slice& o) const { return compare(o) < 0; }
    bool operator==(const Slice& o) const { return compare(o) == 0; }
    bool operator<=(const Slice& o) const { return compare(o) <= 0; }
};

struct KeyValue {
    std::string key;
    std::string value;
    SeqNum      seq    = 0;
    bool        is_del = false;
};

enum class StatusCode : uint8_t {
    Ok = 0,
    NotFound,
    Corruption,
    InvalidArg,
    IoError,
    Full,
    Overflow,
};

struct Status {
    StatusCode code = StatusCode::Ok;
    std::string msg;

    static Status make_ok()          { return {StatusCode::Ok, ""}; }
    static Status not_found()        { return {StatusCode::NotFound, "not found"}; }
    static Status corruption(std::string m) { return {StatusCode::Corruption, std::move(m)}; }
    static Status invalid(std::string m)    { return {StatusCode::InvalidArg, std::move(m)}; }
    static Status io_error(std::string m)   { return {StatusCode::IoError, std::move(m)}; }
    static Status overflow()         { return {StatusCode::Overflow, "overflow"}; }

    bool ok()        const { return code == StatusCode::Ok; }
    bool is_not_found() const { return code == StatusCode::NotFound; }
};

struct BlockHandle {
    uint64_t offset = 0;
    uint32_t size   = 0;
    uint32_t crc    = 0;
};

struct LevelStats {
    size_t file_count  = 0;
    size_t byte_count  = 0;
    size_t entry_count = 0;
};

struct CompactionStats {
    size_t input_entries  = 0;
    size_t output_entries = 0;
    size_t input_levels   = 0;
    size_t bytes_read     = 0;
    size_t bytes_written  = 0;
    LevelId source_level  = 0;
    LevelId target_level  = 0;
};

inline uint32_t crc32_fast(const uint8_t* data, size_t len) {
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; i++) {
        crc ^= data[i];
        for (int j = 0; j < 8; j++) {
            crc = (crc >> 1) ^ (0xEDB88320u & -(crc & 1));
        }
    }
    return ~crc;
}

inline void encode_u64(uint8_t* buf, uint64_t v) {
    for (int i = 7; i >= 0; i--) { buf[i] = v & 0xFF; v >>= 8; }
}

inline uint64_t decode_u64(const uint8_t* buf) {
    uint64_t v = 0;
    for (int i = 0; i < 8; i++) { v = (v << 8) | buf[i]; }
    return v;
}

inline size_t encode_varint(uint64_t v, uint8_t* out) {
    size_t n = 0;
    while (v >= 0x80) { out[n++] = (uint8_t)(v | 0x80); v >>= 7; }
    out[n++] = (uint8_t)v;
    return n;
}

inline size_t decode_varint(const uint8_t* in, uint64_t& out) {
    uint64_t r = 0; size_t n = 0;
    for (int s = 0; s < 9; s++) {
        uint8_t b = in[n++];
        r |= (uint64_t)(b & 0x7F) << (s * 7);
        if (!(b & 0x80)) break;
    }
    out = r;
    return n;
}

} // namespace nexus

namespace nexus {
inline bool is_tombstone(const KeyValue& kv) { return kv.is_del; }
inline bool is_alive(const KeyValue& kv) { return !kv.is_del; }
}



