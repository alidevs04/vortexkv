#include "core/encoding.h"
#include <sstream>
#include <algorithm>
#include <cmath>

namespace nexus {

class VarintEncoder {
public:
    static size_t encode(uint64_t v, uint8_t* out) {
        return encode_varint(v, out);
    }
    static size_t decode(const uint8_t* in, size_t max_len, uint64_t& out) {
        return read_varint(in, max_len, out);
    }
    static size_t encoded_size(uint64_t v) {
        size_t n = 1;
        while (v >= 0x80) { v >>= 7; n++; }
        return n;
    }
};

class ZigzagEncoder {
public:
    static uint64_t encode(int64_t v) {
        return (uint64_t)((v << 1) ^ (v >> 63));
    }
    static int64_t decode(uint64_t v) {
        return (int64_t)((v >> 1) ^ -(int64_t)(v & 1));
    }
};

class DeltaEncoder {
public:
    DeltaEncoder() : last_(0) {}

    void encode(int64_t val, std::string& out) {
        int64_t delta = val - last_;
        last_ = val;
        uint64_t zz = ZigzagEncoder::encode(delta);
        append_varint(out, zz);
    }

    void reset() { last_ = 0; }

private:
    int64_t last_;
};

class DeltaDecoder {
public:
    DeltaDecoder() : last_(0) {}

    bool decode(const uint8_t* buf, size_t len, size_t& consumed, int64_t& out) {
        uint64_t zz = 0;
        size_t n = read_varint(buf, len, zz);
        if (n == 0) return false;
        int64_t delta = ZigzagEncoder::decode(zz);
        last_ += delta;
        out = last_;
        consumed = n;
        return true;
    }

    void reset() { last_ = 0; }

private:
    int64_t last_;
};

class KeyEncoder {
public:
    static std::string encode(const Slice& key) {
        std::string out;
        append_varint(out, key.size);
        out.append(reinterpret_cast<const char*>(key.data), key.size);
        return out;
    }

    static bool decode(const uint8_t* buf, size_t len,
                       std::string& key_out, size_t& consumed) {
        if (len == 0) return false;
        uint64_t ksz = 0;
        size_t n = read_varint(buf, len, ksz);
        if (n == 0 || n + ksz > len) return false;
        key_out.assign(reinterpret_cast<const char*>(buf + n), (size_t)ksz);
        consumed = n + (size_t)ksz;
        return true;
    }
};

class ValueEncoder {
public:
    static std::string encode(const Slice& value) {
        std::string out;
        append_varint(out, value.size);
        out.append(reinterpret_cast<const char*>(value.data), value.size);
        return out;
    }

    static bool decode(const uint8_t* buf, size_t len,
                       std::string& val_out, size_t& consumed) {
        if (len == 0) return false;
        uint64_t vsz = 0;
        size_t n = read_varint(buf, len, vsz);
        if (n == 0 || n + vsz > len) return false;
        val_out.assign(reinterpret_cast<const char*>(buf + n), (size_t)vsz);
        consumed = n + (size_t)vsz;
        return true;
    }
};

class RecordEncoder {
public:
    static std::string encode(const KeyValue& kv) {
        std::string out;
        Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
        Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()), kv.value.size());
        out += KeyEncoder::encode(ks);
        out += ValueEncoder::encode(vs);
        out += kv.is_del ? '\x01' : '\x00';
        uint8_t seq_buf[8];
        encode_u64(seq_buf, kv.seq);
        out.append(reinterpret_cast<const char*>(seq_buf), 8);
        return out;
    }

    static bool decode(const uint8_t* buf, size_t len,
                       KeyValue& kv_out, size_t& consumed) {
        size_t pos = 0;
        size_t n = 0;
        if (!KeyEncoder::decode(buf + pos, len - pos, kv_out.key, n)) return false;
        pos += n;
        if (!ValueEncoder::decode(buf + pos, len - pos, kv_out.value, n)) return false;
        pos += n;
        if (pos + 9 > len) return false;
        kv_out.is_del = buf[pos++] != 0;
        kv_out.seq    = decode_u64(buf + pos); pos += 8;
        consumed = pos;
        return true;
    }
};

class BlockSerializer {
public:
    static std::string serialize(const std::vector<KeyValue>& entries) {
        std::string out;
        append_varint(out, entries.size());
        PrefixEncoder enc;
        for (auto& e : entries) {
            Slice ks(reinterpret_cast<const uint8_t*>(e.key.data()), e.key.size());
            enc.encode_prefix_key(ks);
        }
        std::string keys = enc.emit_compressed_block();
        append_varint(out, keys.size());
        out.append(keys);
        for (auto& e : entries) {
            Slice vs(reinterpret_cast<const uint8_t*>(e.value.data()), e.value.size());
            out += ValueEncoder::encode(vs);
        }
        return out;
    }

    static bool deserialize(const uint8_t* buf, size_t len,
                            std::vector<KeyValue>& out) {
        size_t pos = 0;
        uint64_t count = 0;
        size_t n = read_varint(buf + pos, len - pos, count);
        pos += n;
        uint64_t key_section_len = 0;
        n = read_varint(buf + pos, len - pos, key_section_len);
        pos += n;
        if (pos + key_section_len > len) return false;
        Slice encoded_keys(buf + pos, (size_t)key_section_len);
        pos += (size_t)key_section_len;
        PrefixDecoder dec(encoded_keys);
        std::string key;
        std::vector<std::string> keys;
        while (dec.next(key)) keys.push_back(key);
        if (keys.size() != count) return false;
        out.resize(count);
        for (size_t i = 0; i < count; i++) {
            out[i].key = keys[i];
            size_t consumed = 0;
            if (!ValueEncoder::decode(buf + pos, len - pos, out[i].value, consumed))
                return false;
            pos += consumed;
        }
        return true;
    }
};

class CompressionStats {
public:
    void record(size_t raw, size_t compressed) {
        total_raw_        += raw;
        total_compressed_ += compressed;
        samples_++;
    }

    double ratio()        const { return total_raw_ ? (double)total_compressed_ / total_raw_ : 1.0; }
    size_t total_raw()    const { return total_raw_; }
    size_t total_compressed() const { return total_compressed_; }
    size_t samples()      const { return samples_; }

    size_t saved_bytes() const {
        return total_raw_ > total_compressed_ ? total_raw_ - total_compressed_ : 0;
    }

    std::string report() const {
        std::ostringstream ss;
        ss << "Compression{ratio=" << ratio()
           << " raw=" << total_raw_
           << " compressed=" << total_compressed_
           << " saved=" << saved_bytes() << "}";
        return ss.str();
    }

private:
    size_t total_raw_        = 0;
    size_t total_compressed_ = 0;
    size_t samples_          = 0;
};

size_t estimate_compression_ratio(const std::vector<std::string>& keys) {
    if (keys.empty()) return 100;
    size_t raw = 0;
    for (auto& k : keys) raw += k.size();
    size_t enc = estimate_encoded_size(keys);
    if (raw == 0) return 100;
    return enc * 100 / raw;
}

} // namespace nexus
