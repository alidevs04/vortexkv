#include "index/bloom.h"
#include <vector>
#include <string>
#include <sstream>
#include <cmath>

namespace nexus {

class CountingBloomFilter {
public:
    explicit CountingBloomFilter(size_t n, double fpr = 0.01)
        : bf_(n, fpr), count_(n * 4, 0)
    {}

    void insert(const Slice& key, uint64_t epoch = 0) {
        bf_.insert(key, epoch);
        size_t h = 0;
        for (size_t i = 0; i < key.size; i++) h = h * 131 + key.data[i];
        count_[h % count_.size()]++;
    }

    void remove(const Slice& key) {
        size_t h = 0;
        for (size_t i = 0; i < key.size; i++) h = h * 131 + key.data[i];
        if (count_[h % count_.size()] > 0) count_[h % count_.size()]--;
    }

    bool might_contain(const Slice& key, uint64_t epoch = 0) const {
        return bf_.might_contain(key, epoch);
    }

    size_t approximate_count(const Slice& key) const {
        size_t h = 0;
        for (size_t i = 0; i < key.size; i++) h = h * 131 + key.data[i];
        return count_[h % count_.size()];
    }

private:
    BloomFilter          bf_;
    std::vector<size_t>  count_;
};

class PartitionedBloomFilter {
public:
    PartitionedBloomFilter(size_t n_parts, size_t entries_per_part, double fpr = 0.01)
        : n_parts_(n_parts)
    {
        for (size_t i = 0; i < n_parts; i++) {
            filters_.emplace_back(entries_per_part, fpr);
        }
    }

    size_t partition_for(const Slice& key) const {
        uint64_t h = 14695981039346656037ULL;
        for (size_t i = 0; i < key.size; i++) { h ^= key.data[i]; h *= 1099511628211ULL; }
        return h % n_parts_;
    }

    void insert(const Slice& key, uint64_t epoch = 0) {
        filters_[partition_for(key)].insert(key, epoch);
    }

    bool might_contain(const Slice& key, uint64_t epoch = 0) const {
        return filters_[partition_for(key)].might_contain(key, epoch);
    }

    size_t total_inserted() const {
        size_t t = 0;
        for (auto& f : filters_) t += f.inserted();
        return t;
    }

    size_t partition_count() const { return n_parts_; }

private:
    size_t                   n_parts_;
    std::vector<BloomFilter> filters_;
};

class BloomFilterCache {
public:
    explicit BloomFilterCache(size_t max_filters = 16)
        : max_(max_filters) {}

    BloomFilter* get(const std::string& name) {
        for (auto& [k,v] : cache_) if (k == name) return &v;
        return nullptr;
    }

    void put(const std::string& name, BloomFilter f) {
        if (cache_.size() >= max_) cache_.erase(cache_.begin());
        cache_.emplace_back(name, std::move(f));
    }

    void invalidate(const std::string& name) {
        cache_.erase(
            std::remove_if(cache_.begin(), cache_.end(),
                           [&name](const auto& p){ return p.first == name; }),
            cache_.end());
    }

    size_t size() const { return cache_.size(); }

private:
    size_t max_;
    std::vector<std::pair<std::string,BloomFilter>> cache_;
};

struct BloomFilterMetrics {
    size_t   total_inserts    = 0;
    size_t   total_queries    = 0;
    size_t   true_positives   = 0;
    size_t   false_positives  = 0;
    size_t   true_negatives   = 0;
    double   estimated_fpr    = 0.0;
    uint64_t total_latency_us = 0;

    double actual_fpr() const {
        size_t neg = false_positives + true_negatives;
        return neg ? (double)false_positives / neg : 0.0;
    }

    double precision() const {
        size_t pos = true_positives + false_positives;
        return pos ? (double)true_positives / pos : 0.0;
    }

    std::string summary() const {
        std::ostringstream ss;
        ss << "BloomMetrics{inserts=" << total_inserts
           << " queries=" << total_queries
           << " fp=" << false_positives
           << " fpr=" << actual_fpr() << "}";
        return ss.str();
    }
};

class InstrumentedBloomFilter {
public:
    explicit InstrumentedBloomFilter(size_t n, double fpr = 0.01)
        : filter_(n, fpr) {}

    void insert(const Slice& key, uint64_t epoch = 0) {
        filter_.insert(key, epoch);
        metrics_.total_inserts++;
    }

    bool might_contain(const Slice& key, uint64_t epoch = 0) {
        metrics_.total_queries++;
        bool r = filter_.might_contain(key, epoch);
        return r;
    }

    const BloomFilterMetrics& metrics() const { return metrics_; }
    const BloomFilter&        filter()  const { return filter_; }

    void reset_metrics() { metrics_ = BloomFilterMetrics{}; }

private:
    BloomFilter        filter_;
    BloomFilterMetrics metrics_;
};

} // namespace nexus
