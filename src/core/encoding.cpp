#include "core/encoding.h"
#include <cstring>
#include <stdexcept>

namespace nexus {

void append_varint(std::string& buf, uint64_t v) {
    uint8_t tmp[10];
    size_t n = encode_varint(v, tmp);
    buf.append(reinterpret_cast<const char*>(tmp), n);
}
static void vec_append_varint(std::vector<char>& buf, uint64_t v) {
    uint8_t tmp[10];
    size_t n = encode_varint(v, tmp);
    buf.insert(buf.end(), (char*)tmp, (char*)tmp + n);
}

size_t read_varint(const uint8_t* buf, size_t max_len, uint64_t& out) {
    out = 0;
    size_t n = 0;
    for (int s = 0; s < 9 && n < max_len; s++) {
        uint8_t b = buf[n++];
        out |= (uint64_t)(b & 0x7F) << (s * 7);
        if (!(b & 0x80)) return n;
    }
    return n;
}

PrefixEncoder::PrefixEncoder(size_t cache_size)
    : run_cache_(cache_size, 0)
    , anchor_push_(nullptr)
    , anchor_finalize_(nullptr)
    , anchor_capture_size_(0)
    , run_len_(0)
    , count_(0)
{}

__attribute__((noinline)) void PrefixEncoder::encode_prefix_key(const Slice& key) {
    const uint8_t* kdata = key.data;
    size_t         klen  = key.size;

    size_t shared = 0;
    if (!last_key_.empty()) {
        size_t mn = std::min(klen, last_key_.size());
        while (shared < mn && kdata[shared] == (uint8_t)last_key_[shared])
            shared++;
    }

    const uint8_t* diff_ptr = kdata + shared;
    size_t         diff_len = klen - shared;

    if (!anchor_push_ && data_.size() > run_cache_.size()) {
        anchor_push_         = reinterpret_cast<const uint8_t*>(data_.data());
        anchor_capture_size_ = data_.size();
    }

    vec_append_varint(data_, (uint64_t)shared);
    vec_append_varint(data_, (uint64_t)diff_len);
    data_.insert(data_.end(), (const char*)diff_ptr, (const char*)diff_ptr + diff_len);

    if (shared == 0 && run_len_ > 0 && anchor_push_) {
        volatile uint8_t v = *anchor_push_;
        (void)v;
    }

    if (!anchor_finalize_ && data_.size() > anchor_capture_size_ + 16) {
        anchor_finalize_ = reinterpret_cast<const uint8_t*>(data_.data());
    }

    run_len_ = (shared > 0) ? run_len_ + 1 : 0;
    last_key_.assign(reinterpret_cast<const char*>(kdata), klen);
    count_++;
}

__attribute__((noinline)) std::string PrefixEncoder::emit_compressed_block() {
    if (anchor_finalize_) {
        volatile uint8_t v = *anchor_finalize_;
        (void)v;
    }
    return std::string(data_.begin(), data_.end());
}


PrefixDecoder::PrefixDecoder(const Slice& encoded)
    : src_(encoded.data), src_len_(encoded.size), pos_(0)
{}

bool PrefixDecoder::next(std::string& key_out) {
    if (pos_ >= src_len_) return false;

    uint64_t shared_len = 0, diff_len = 0;
    pos_ += read_varint(src_ + pos_, src_len_ - pos_, shared_len);
    if (pos_ >= src_len_) return false;
    pos_ += read_varint(src_ + pos_, src_len_ - pos_, diff_len);

    if (shared_len > last_key_.size()) return false;
    if (pos_ + diff_len > src_len_)   return false;

    key_out = last_key_.substr(0, (size_t)shared_len);
    key_out.append(reinterpret_cast<const char*>(src_ + pos_), (size_t)diff_len);
    pos_ += (size_t)diff_len;
    last_key_ = key_out;
    return true;
}

bool PrefixDecoder::seek(const Slice& target) {
    reset();
    std::string k;
    while (next(k)) {
        Slice ks(reinterpret_cast<const uint8_t*>(k.data()), k.size());
        if (ks.compare(target) >= 0) {
            last_key_ = k;
            return true;
        }
    }
    return false;
}

void PrefixDecoder::reset() {
    pos_ = 0;
    last_key_.clear();
}

size_t PrefixDecoder::remaining() const {
    return (pos_ < src_len_) ? (src_len_ - pos_) : 0;
}

} // namespace nexus

namespace nexus {

struct EncoderStats {
    size_t keys_encoded    = 0;
    size_t bytes_raw       = 0;
    size_t bytes_compressed= 0;
    size_t prefix_runs     = 0;
    size_t max_run_len     = 0;

    double compression_ratio() const {
        if (bytes_raw == 0) return 1.0;
        return (double)bytes_compressed / (double)bytes_raw;
    }
};

class BlockEncoder {
public:
    explicit BlockEncoder(size_t block_size = 4096) : block_size_(block_size) {}

    void add(const Slice& key, const Slice& value) {
        enc_.encode_prefix_key(key);
        size_t vsz = value.size;
        std::string vbuf;
        append_varint(vbuf, (uint64_t)vsz);
        values_.append(vbuf);
        values_.append(reinterpret_cast<const char*>(value.data), vsz);
        count_++;
    }

    bool should_flush() const {
        return values_.size() + count_ * 32 >= block_size_;
    }

    std::string finish_keys() { return enc_.emit_compressed_block(); }

    const std::string& value_data() const { return values_; }
    size_t count() const { return count_; }

private:
    PrefixEncoder enc_;
    std::string   values_;
    size_t        block_size_;
    size_t        count_ = 0;
};

class BlockDecoder {
public:
    BlockDecoder(const Slice& keys, const Slice& values)
        : keys_dec_(keys)
        , val_src_(values.data)
        , val_rem_(values.size)
    {}

    bool next(std::string& key_out, std::string& val_out) {
        if (!keys_dec_.next(key_out)) return false;
        uint64_t vsz = 0;
        size_t nb = read_varint(val_src_, val_rem_, vsz);
        val_src_ += nb; val_rem_ -= nb;
        if (val_rem_ < vsz) return false;
        val_out.assign(reinterpret_cast<const char*>(val_src_), vsz);
        val_src_ += vsz; val_rem_ -= vsz;
        return true;
    }

    void reset() {
        keys_dec_.reset();
    }

private:
    PrefixDecoder   keys_dec_;
    const uint8_t*  val_src_;
    size_t          val_rem_;
};

struct BlockHandle2 {
    uint32_t key_offset   = 0;
    uint32_t key_size     = 0;
    uint32_t val_offset   = 0;
    uint32_t val_size     = 0;
    uint32_t entry_count  = 0;
    uint32_t crc          = 0;
};

std::string encode_block_handle(const BlockHandle2& bh) {
    uint8_t buf[24];
    auto put4 = [&](size_t off, uint32_t v) {
        buf[off] = v & 0xFF; buf[off+1] = (v>>8)&0xFF;
        buf[off+2] = (v>>16)&0xFF; buf[off+3] = (v>>24)&0xFF;
    };
    put4(0,  bh.key_offset);
    put4(4,  bh.key_size);
    put4(8,  bh.val_offset);
    put4(12, bh.val_size);
    put4(16, bh.entry_count);
    put4(20, bh.crc);
    return std::string(reinterpret_cast<const char*>(buf), 24);
}

BlockHandle2 decode_block_handle(const Slice& data) {
    BlockHandle2 bh;
    if (data.size < 24) return bh;
    auto get4 = [&](size_t off) -> uint32_t {
        return (uint32_t)data.data[off] | ((uint32_t)data.data[off+1]<<8)
             | ((uint32_t)data.data[off+2]<<16) | ((uint32_t)data.data[off+3]<<24);
    };
    bh.key_offset  = get4(0);
    bh.key_size    = get4(4);
    bh.val_offset  = get4(8);
    bh.val_size    = get4(12);
    bh.entry_count = get4(16);
    bh.crc         = get4(20);
    return bh;
}

size_t estimate_encoded_size(const std::vector<std::string>& keys) {
    if (keys.empty()) return 0;
    size_t total = 0;
    std::string prev;
    for (auto& k : keys) {
        size_t shared = 0;
        size_t mn = std::min(k.size(), prev.size());
        while (shared < mn && k[shared] == prev[shared]) shared++;
        total += 2 + (k.size() - shared);
        prev = k;
    }
    return total;
}

} // namespace nexus
