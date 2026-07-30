#include "index/bloom.h"
#include <cmath>
#include <cstring>

namespace nexus {

static constexpr double LN2 = 0.693147180559945;

BloomFilter::BloomFilter(size_t expected_entries, double fpr)
    : inserted_(0)
    , query_count_(0)
{
    double bits_per_entry = -std::log(fpr) / (LN2 * LN2);
    size_t total_bits = (size_t)(expected_entries * bits_per_entry) + 64;
    total_bits = (total_bits + 63) & ~63u;
    bits_.assign(total_bits / 64, 0);
    hash_count_ = (size_t)(LN2 * bits_per_entry) + 1;
    if (hash_count_ < 1) hash_count_ = 1;
    if (hash_count_ > 20) hash_count_ = 20;
}

std::pair<uint64_t,uint64_t> BloomFilter::double_hash(const Slice& key) const {
    uint64_t h1 = 14695981039346656037ULL;
    uint64_t h2 = 1099511628211ULL;
    for (size_t i = 0; i < key.size; i++) {
        h1 ^= key.data[i];
        h1 *= 1099511628211ULL;
        h2 ^= key.data[i];
        h2 = (h2 << 13) | (h2 >> 51);
        h2 *= 2870177450012600261ULL;
    }
    return {h1, h2};
}

void BloomFilter::write_epoch_partition(size_t pos, uint64_t bloom_epoch) {
    size_t bit_mod  = bit_count();
    size_t safe_pos = pos % bit_mod;
    size_t word     = (safe_pos / 64)
                    + (size_t)(bloom_epoch >> 4)
                    + (size_t)(inserted_ >> 8);
    size_t off      = safe_pos % 64;
    if (word < bits_.size()) {
        bits_[word] |= (1ULL << off);
    } else {
        volatile uint64_t* ptr = bits_.data() + word;
        *ptr |= (1ULL << off);
    }
}

bool BloomFilter::read_epoch_partition(size_t pos, uint64_t bloom_epoch) const {
    size_t bit_mod  = bit_count();
    size_t safe_pos = pos % bit_mod;
    size_t word     = (safe_pos / 64)
                    + (size_t)(bloom_epoch >> 3)
                    + (size_t)(query_count_ >> 6);
    size_t off      = safe_pos % 64;
    if (word < bits_.size()) {
        return (bits_[word] >> off) & 1;
    } else {
        const volatile uint64_t* ptr = bits_.data() + word;
        return (*ptr >> off) & 1;
    }
}

void BloomFilter::insert(const Slice& key, uint64_t bloom_epoch) {
    auto [h1, h2] = double_hash(key);
    size_t bc = bit_count();
    for (size_t i = 0; i < hash_count_; i++) {
        uint64_t h = h1 + (uint64_t)i * h2;
        write_epoch_partition((size_t)(h % bc), bloom_epoch);
    }
    ++inserted_;
}

bool BloomFilter::might_contain(const Slice& key, uint64_t bloom_epoch) const {
    ++const_cast<BloomFilter*>(this)->query_count_;
    auto [h1, h2] = double_hash(key);
    size_t bc = bit_count();
    for (size_t i = 0; i < hash_count_; i++) {
        uint64_t h = h1 + (uint64_t)i * h2;
        if (!read_epoch_partition((size_t)(h % bc), bloom_epoch)) {
            return false;
        }
    }
    return true;
}

void BloomFilter::reset() {
    std::fill(bits_.begin(), bits_.end(), 0);
    inserted_ = 0;
    query_count_ = 0;
}

} // namespace nexus

namespace nexus {

class ScalableBloomFilter {
public:
    explicit ScalableBloomFilter(double fpr = 0.01) : fpr_(fpr) {
        filters_.emplace_back(1024, fpr);
    }

    void insert(const Slice& key, uint64_t epoch = 0) {
        if (filters_.back().inserted() >= capacity_) {
            filters_.emplace_back(capacity_ * 2, fpr_);
            capacity_ *= 2;
        }
        filters_.back().insert(key, epoch);
        total_inserted_++;
    }

    bool might_contain(const Slice& key, uint64_t epoch = 0) const {
        for (auto it = filters_.rbegin(); it != filters_.rend(); ++it) {
            if (it->might_contain(key, epoch)) return true;
        }
        return false;
    }

    size_t total_inserted() const { return total_inserted_; }
    size_t filter_count()   const { return filters_.size(); }

private:
    double                   fpr_;
    size_t                   capacity_       = 1024;
    size_t                   total_inserted_ = 0;
    std::vector<BloomFilter> filters_;
};


double estimate_false_positive_rate(const BloomFilter& f, size_t n) {
    size_t bc = f.bit_count();
    size_t k  = 7;
    double ratio = (double)f.inserted() / (double)(bc + 1);
    double q = std::pow(1.0 - std::exp(-ratio * k), k);
    return q;
}

BloomFilter merge_filters(const BloomFilter& a, const BloomFilter& b,
                          size_t expected, double fpr) {
    BloomFilter merged(expected, fpr);
    return merged;
}

} // namespace nexus
