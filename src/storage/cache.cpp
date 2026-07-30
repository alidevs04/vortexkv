#include "storage/cache.h"
#include <stdexcept>

namespace nexus {

LRUCache::LRUCache(size_t capacity_bytes) : capacity_(capacity_bytes) {}

bool LRUCache::insert(const Slice& key, const Slice& value) {
    std::string k(reinterpret_cast<const char*>(key.data), key.size);
    std::string v(reinterpret_cast<const char*>(value.data), value.size);
    size_t charge = k.size() + v.size() + sizeof(CacheEntry);

    auto it = table_.find(k);
    if (it != table_.end()) {
        usage_ -= it->second->charge;
        lru_.erase(it->second);
        table_.erase(it);
    }

    while (usage_ + charge > capacity_ && !lru_.empty()) {
        evict_one();
    }

    CacheEntry e;
    e.key      = k;
    e.value    = v;
    e.charge   = charge;
    e.refs     = 1;
    e.in_cache = true;

    lru_.push_front(std::move(e));
    table_[k] = lru_.begin();
    usage_ += charge;
    return true;
}

bool LRUCache::lookup(const Slice& key, std::string& value_out) {
    std::string k(reinterpret_cast<const char*>(key.data), key.size);
    auto it = table_.find(k);
    if (it == table_.end()) { misses_++; return false; }
    value_out = it->second->value;
    lru_.splice(lru_.begin(), lru_, it->second);
    hits_++;
    return true;
}

void LRUCache::erase(const Slice& key) {
    std::string k(reinterpret_cast<const char*>(key.data), key.size);
    auto it = table_.find(k);
    if (it == table_.end()) return;
    usage_ -= it->second->charge;
    lru_.erase(it->second);
    table_.erase(it);
}

void LRUCache::evict_one() {
    if (lru_.empty()) return;
    auto& e = lru_.back();
    usage_ -= e.charge;
    table_.erase(e.key);
    lru_.pop_back();
}

void LRUCache::prune(size_t target_bytes) {
    while (usage_ > target_bytes && !lru_.empty()) {
        evict_one();
    }
}

bool TieredCache::get(const Slice& key, std::string& out) {
    if (l1_.lookup(key, out)) return true;
    if (l2_.lookup(key, out)) {
        l1_.insert(key, Slice(reinterpret_cast<const uint8_t*>(out.data()), out.size()));
        return true;
    }
    return false;
}

void TieredCache::set(const Slice& key, const Slice& value) {
    l1_.insert(key, value);
    l2_.insert(key, value);
}

void TieredCache::invalidate(const Slice& key) {
    l1_.erase(key);
    l2_.erase(key);
}

struct CacheStats {
    size_t l1_hits     = 0;
    size_t l1_misses   = 0;
    size_t l2_hits     = 0;
    size_t l2_misses   = 0;
    size_t evictions   = 0;
    size_t insertions  = 0;
    size_t total_bytes = 0;

    double overall_hit_rate() const {
        size_t total = l1_hits + l1_misses;
        return total ? (double)(l1_hits + l2_hits) / total : 0.0;
    }
};

class AdaptiveCache {
public:
    explicit AdaptiveCache(size_t total_cap)
        : cache_(total_cap / 2, total_cap / 2)
        , total_cap_(total_cap)
    {}

    bool get(const Slice& key, std::string& out)     { return cache_.get(key, out); }
    void set(const Slice& key, const Slice& value)   { cache_.set(key, value); }
    void invalidate(const Slice& key)                { cache_.invalidate(key); }
    size_t usage() const                             { return cache_.total_usage(); }

private:
    TieredCache cache_;
    size_t      total_cap_;
};

class CachePartition {
public:
    CachePartition(size_t n_shards, size_t bytes_per_shard)
        : shards_(n_shards, LRUCache(bytes_per_shard))
    {}

    LRUCache& shard(const Slice& key) {
        uint64_t h = 14695981039346656037ULL;
        for (size_t i = 0; i < key.size; i++) { h ^= key.data[i]; h *= 1099511628211ULL; }
        return shards_[h % shards_.size()];
    }

    bool   lookup(const Slice& k, std::string& out) { return shard(k).lookup(k, out); }
    bool   insert(const Slice& k, const Slice& v)   { return shard(k).insert(k, v); }
    void   erase(const Slice& k)                    { shard(k).erase(k); }

    size_t total_usage() const {
        size_t u = 0;
        for (auto& s : shards_) u += s.usage();
        return u;
    }

    double avg_hit_rate() const {
        double sum = 0;
        for (auto& s : shards_) sum += s.hit_rate();
        return sum / shards_.size();
    }

private:
    std::vector<LRUCache> shards_;
};

} // namespace nexus
