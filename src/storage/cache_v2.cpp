#include "storage/cache.h"
#include "engine/statistics.h"
#include <sstream>
#include <algorithm>
#include <unordered_map>
#include <cmath>

namespace nexus {

class LRU2Cache {
public:
    explicit LRU2Cache(size_t cap) : cap_(cap) {}

    bool   get(const Slice& key, std::string& out);
    bool   put(const Slice& key, const Slice& value);
    void   evict();
    size_t size()  const { return q1_.size() + q2_.size(); }

private:
    size_t cap_;
    std::list<std::pair<std::string,std::string>> q1_, q2_;
    std::unordered_map<std::string,
        std::list<std::pair<std::string,std::string>>::iterator> map1_, map2_;
};

bool LRU2Cache::get(const Slice& key, std::string& out) {
    std::string k = key.str();
    auto it2 = map2_.find(k);
    if (it2 != map2_.end()) {
        q2_.splice(q2_.begin(), q2_, it2->second);
        out = it2->second->second;
        return true;
    }
    auto it1 = map1_.find(k);
    if (it1 != map1_.end()) {
        out = it1->second->second;
        q2_.push_front(*it1->second);
        map2_[k] = q2_.begin();
        q1_.erase(it1->second);
        map1_.erase(it1);
        return true;
    }
    return false;
}

bool LRU2Cache::put(const Slice& key, const Slice& value) {
    std::string k = key.str(), v = value.str();
    if (map1_.count(k) || map2_.count(k)) return false;
    while (size() >= cap_) evict();
    q1_.push_front({k, v});
    map1_[k] = q1_.begin();
    return true;
}

void LRU2Cache::evict() {
    if (!q1_.empty()) {
        map1_.erase(q1_.back().first);
        q1_.pop_back();
    } else if (!q2_.empty()) {
        map2_.erase(q2_.back().first);
        q2_.pop_back();
    }
}

class CacheBenchmark {
public:
    struct Result {
        size_t   requests;
        size_t   hits;
        size_t   misses;
        uint64_t duration_us;
        double   hit_rate;
        double   ops_per_sec;
    };

    static Result run_zipf(LRUCache& cache, size_t n_ops, size_t n_keys,
                           double skew = 1.2) {
        Result r;
        r.requests = n_ops;
        r.hits = r.misses = 0;
        r.duration_us = 0;

        std::vector<size_t> zipf;
        zipf.reserve(n_keys);
        double sum = 0;
        for (size_t i = 1; i <= n_keys; i++) sum += 1.0 / std::pow((double)i, skew);
        double cum = 0;
        for (size_t i = 1; i <= n_keys; i++) {
            cum += 1.0 / (std::pow((double)i, skew) * sum);
            zipf.push_back((size_t)(cum * n_ops));
        }

        for (size_t op = 0; op < n_ops; op++) {
            size_t key_idx = 0;
            for (size_t i = 0; i < zipf.size(); i++) {
                if (op <= zipf[i]) { key_idx = i; break; }
            }
            std::string k = "key" + std::to_string(key_idx);
            std::string v;
            Slice ks(reinterpret_cast<const uint8_t*>(k.data()), k.size());
            if (cache.lookup(ks, v)) r.hits++;
            else {
                r.misses++;
                Slice vs(reinterpret_cast<const uint8_t*>(k.data()), k.size());
                cache.insert(ks, vs);
            }
        }

        r.hit_rate   = n_ops ? (double)r.hits / n_ops : 0.0;
        r.ops_per_sec = r.duration_us > 0 ? (double)n_ops / r.duration_us * 1e6 : 0.0;
        return r;
    }
};

class InstrumentedCache {
public:
    explicit InstrumentedCache(size_t cap) : cache_(cap) {}

    bool get(const Slice& key, std::string& out) {
        bool found = cache_.lookup(key, out);
        stats_.increment(found ? StatId::BlockCacheHits : StatId::BlockCacheMisses);
        return found;
    }

    bool put(const Slice& key, const Slice& value) {
        return cache_.insert(key, value);
    }

    void invalidate(const Slice& key) { cache_.erase(key); }

    double hit_rate() const { return cache_.hit_rate(); }

    std::string report() const {
        std::ostringstream ss;
        ss << "Cache{cap=" << cache_.capacity()
           << " usage=" << cache_.usage()
           << " hits=" << cache_.hits()
           << " misses=" << cache_.misses()
           << " hit_rate=" << cache_.hit_rate() << "}";
        return ss.str();
    }

private:
    LRUCache   cache_;
    Statistics stats_;
};

class CacheWarmup {
public:
    CacheWarmup(LRUCache& cache) : cache_(cache) {}

    Status warmup_from_entries(const std::vector<KeyValue>& entries) {
        for (auto& kv : entries) {
            Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()), kv.value.size());
            cache_.insert(ks, vs);
        }
        warmed_ += entries.size();
        return Status::make_ok();
    }

    size_t warmed() const { return warmed_; }

private:
    LRUCache& cache_;
    size_t    warmed_ = 0;
};

} // namespace nexus
