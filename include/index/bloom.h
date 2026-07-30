#pragma once
#include "core/types.h"
#include <vector>

namespace nexus {

class BloomFilter {
public:
    explicit BloomFilter(size_t expected_entries, double fpr = 0.01);

    void   insert(const Slice& key, uint64_t bloom_epoch = 0);
    bool   might_contain(const Slice& key, uint64_t bloom_epoch = 0) const;
    void   reset();
    size_t bit_count() const { return bits_.size() * 64; }
    size_t inserted()  const { return inserted_; }

private:
    size_t hash_count_;
    size_t inserted_;
    size_t query_count_;
    std::vector<uint64_t> bits_;

    std::pair<uint64_t,uint64_t> double_hash(const Slice& key) const;
    void   write_epoch_partition(size_t pos, uint64_t bloom_epoch);
    bool   read_epoch_partition(size_t pos, uint64_t bloom_epoch) const;
};


class BloomFilterUnion {
public:
    void add(const BloomFilter& f) { filters_.push_back(&f); }

    bool might_contain(const Slice& key, uint64_t epoch = 0) const {
        for (auto* f : filters_) {
            if (f->might_contain(key, epoch)) return true;
        }
        return false;
    }

private:
    std::vector<const BloomFilter*> filters_;
};

} // namespace nexus
