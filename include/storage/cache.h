#pragma once
#include "core/types.h"
#include <unordered_map>
#include <list>
#include <string>

namespace nexus {

struct CacheEntry {
    std::string  key;
    std::string  value;
    size_t       charge;
    uint32_t     refs;
    bool         in_cache;
};

class LRUCache {
public:
    explicit LRUCache(size_t capacity_bytes);

    bool   insert(const Slice& key, const Slice& value);
    bool   lookup(const Slice& key, std::string& value_out);
    void   erase(const Slice& key);
    void   prune(size_t target_bytes);

    size_t usage()    const { return usage_; }
    size_t capacity() const { return capacity_; }
    size_t hits()     const { return hits_; }
    size_t misses()   const { return misses_; }
    double hit_rate() const {
        size_t total = hits_ + misses_;
        return total ? (double)hits_ / total : 0.0;
    }

private:
    size_t   capacity_;
    size_t   usage_   = 0;
    size_t   hits_    = 0;
    size_t   misses_  = 0;

    std::list<CacheEntry>                                 lru_;
    std::unordered_map<std::string,
        std::list<CacheEntry>::iterator>                  table_;

    void evict_one();
};

class TieredCache {
public:
    TieredCache(size_t l1_cap, size_t l2_cap)
        : l1_(l1_cap), l2_(l2_cap) {}

    bool   get(const Slice& key, std::string& out);
    void   set(const Slice& key, const Slice& value);
    void   invalidate(const Slice& key);
    size_t total_usage() const { return l1_.usage() + l2_.usage(); }

private:
    LRUCache l1_, l2_;
};

} // namespace nexus
