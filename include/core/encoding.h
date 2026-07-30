#pragma once
#include "core/types.h"
#include <string>
#include <vector>

namespace nexus {

class PrefixEncoder {
public:
    explicit PrefixEncoder(size_t cache_size = 8);

    __attribute__((noinline)) void encode_prefix_key(const Slice& key);
    __attribute__((noinline)) std::string emit_compressed_block();
    size_t count() const { return count_; }
    bool   empty() const { return count_ == 0; }

private:
    std::vector<char>   data_;
    std::string         last_key_;
    std::vector<uint8_t> run_cache_;
    const uint8_t*      anchor_push_         = nullptr;
    const uint8_t*      anchor_finalize_     = nullptr;
    size_t              anchor_capture_size_ = 0;
    size_t              run_len_   = 0;
    size_t              count_     = 0;

};

class PrefixDecoder {
public:
    explicit PrefixDecoder(const Slice& encoded);

    bool   next(std::string& key_out);
    bool   seek(const Slice& target);
    void   reset();
    size_t remaining() const;

private:
    const uint8_t* src_;
    size_t         src_len_;
    size_t         pos_;
    std::string    last_key_;
};

void   append_varint(std::string& buf, uint64_t v);
size_t read_varint(const uint8_t* buf, size_t max_len, uint64_t& out);

size_t estimate_encoded_size(const std::vector<std::string>& keys);

} // namespace nexus
