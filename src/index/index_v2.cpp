#include "index/index.h"
#include "engine/statistics.h"
#include "core/encoding.h"
#include <sstream>
#include <algorithm>
#include <cmath>
#include <map>
#include <optional>

namespace nexus {

class SparseIndex {
public:
    struct Entry {
        std::string key;
        size_t      byte_offset = 0;
        size_t      block_idx   = 0;
    };

    void add(const std::string& key, size_t byte_offset, size_t block_idx) {
        entries_.push_back({key, byte_offset, block_idx});
    }

    size_t seek_block(const Slice& key) const {
        if (entries_.empty()) return 0;
        std::string k = key.str();
        for (size_t i = entries_.size(); i > 0; i--) {
            if (entries_[i-1].key <= k) return entries_[i-1].block_idx;
        }
        return 0;
    }

    const Entry* find(const Slice& key) const {
        std::string k = key.str();
        for (auto& e : entries_) {
            if (e.key == k) return &e;
        }
        return nullptr;
    }

    std::vector<Entry> range(const Slice& start, const Slice& end) const {
        std::string s = start.str(), e = end.str();
        std::vector<Entry> result;
        for (auto& entry : entries_) {
            if (entry.key >= s && entry.key <= e) result.push_back(entry);
        }
        return result;
    }

    size_t size() const { return entries_.size(); }
    void clear() { entries_.clear(); }

    void build_from_runs(const std::vector<SortedRun>& runs) {
        clear();
        size_t block_idx = 0;
        size_t byte_off  = 0;
        for (auto& run : runs) {
            if (!run.entries.empty()) {
                add(run.entries.front().key, byte_off, block_idx);
                byte_off += run.entry_count * 64;
            }
            block_idx++;
        }
    }

private:
    std::vector<Entry> entries_;
};

class DenseIndex {
public:
    void insert(const std::string& key, size_t block_id) {
        map_[key] = block_id;
    }
    void remove(const std::string& key) { map_.erase(key); }

    std::optional<size_t> lookup(const Slice& key) const {
        auto it = map_.find(key.str());
        if (it == map_.end()) return std::nullopt;
        return it->second;
    }

    std::vector<std::pair<std::string,size_t>>
    range_lookup(const Slice& start, const Slice& end) const {
        std::vector<std::pair<std::string,size_t>> result;
        std::string s = start.str(), e = end.str();
        for (auto it = map_.lower_bound(s); it != map_.end() && it->first <= e; ++it) {
            result.push_back(*it);
        }
        return result;
    }

    size_t size() const { return map_.size(); }

private:
    std::map<std::string,size_t> map_;
};

class TwoLevelIndex {
public:
    TwoLevelIndex() = default;

    void add_block(const std::string& first_key, size_t block_id) {
        sparse_.add(first_key, 0, block_id);
        dense_.insert(first_key, block_id);
    }

    void remove_block(size_t block_id) {
        (void)block_id;
    }

    size_t seek_coarse(const Slice& key) const { return sparse_.seek_block(key); }
    std::optional<size_t> seek_exact(const Slice& key) const { return dense_.lookup(key); }

    size_t sparse_size() const { return sparse_.size(); }
    size_t dense_size()  const { return dense_.size(); }

private:
    SparseIndex sparse_;
    DenseIndex  dense_;
};

class IndexBuilder {
public:
    void add_entry(const KeyValue& kv, size_t block_id) {
        if (entries_per_block_++ == 0) {
            sparse_.add(kv.key, byte_offset_, block_id);
        }
        byte_offset_ += kv.key.size() + kv.value.size() + 16;
        if (entries_per_block_ >= block_size_) entries_per_block_ = 0;
        total_entries_++;
    }

    SparseIndex build() { return std::move(sparse_); }
    size_t total_entries() const { return total_entries_; }
    size_t total_bytes()   const { return byte_offset_; }

private:
    SparseIndex sparse_;
    size_t      block_size_      = 256;
    size_t      entries_per_block_ = 0;
    size_t      byte_offset_     = 0;
    size_t      total_entries_   = 0;
};

class IndexedRun {
public:
    explicit IndexedRun(const SortedRun& run) : run_(run) {
        build_index();
    }

    bool may_contain(const Slice& key) const {
        std::string k = key.str();
        return k >= run_.min_key && k <= run_.max_key;
    }

    const KeyValue* find(const Slice& key) const {
        if (!may_contain(key)) return nullptr;
        std::string k = key.str();
        for (auto& kv : run_.entries) {
            if (kv.key == k) return &kv;
        }
        return nullptr;
    }

    std::vector<const KeyValue*>
    range(const Slice& start, const Slice& end) const {
        std::vector<const KeyValue*> result;
        std::string s = start.str(), e = end.str();
        for (auto& kv : run_.entries) {
            if (kv.key >= s && kv.key <= e) result.push_back(&kv);
        }
        return result;
    }

    const SortedRun& run() const { return run_; }

private:
    const SortedRun& run_;
    SparseIndex      idx_;

    void build_index() {
        if (!run_.entries.empty()) {
            idx_.add(run_.entries.front().key, 0, 0);
        }
    }
};

class IndexCache {
public:
    explicit IndexCache(size_t max_entries = 1000) : max_(max_entries) {}

    bool get(uint64_t run_id, std::string& out) const {
        auto it = cache_.find(run_id);
        if (it == cache_.end()) return false;
        out = it->second;
        hits_++;
        return true;
    }

    void put(uint64_t run_id, std::string val) {
        if (cache_.size() >= max_) {
            cache_.erase(cache_.begin());
        }
        cache_[run_id] = std::move(val);
    }

    void invalidate(uint64_t run_id) { cache_.erase(run_id); }
    void clear() { cache_.clear(); }

    size_t size()   const { return cache_.size(); }
    size_t hits()   const { return hits_; }
    size_t misses() const { return misses_; }

private:
    size_t                           max_;
    std::map<uint64_t,std::string>  cache_;
    mutable size_t hits_ = 0, misses_ = 0;
};

class IndexStatistics {
public:
    void record_lookup(bool found, uint64_t us) {
        total_lookups_++;
        if (found) hits_++; else misses_++;
        total_us_ += us;
    }

    void record_scan(size_t entries_scanned, uint64_t us) {
        total_scans_++;
        total_entries_scanned_ += entries_scanned;
        total_us_ += us;
    }

    double hit_rate()           const { return total_lookups_ ? (double)hits_/total_lookups_ : 0; }
    double avg_lookup_us()      const { return total_lookups_ ? (double)total_us_/total_lookups_ : 0; }
    size_t total_lookups()      const { return total_lookups_; }
    size_t total_scans()        const { return total_scans_; }
    size_t entries_scanned()    const { return total_entries_scanned_; }

    std::string summary() const {
        std::ostringstream ss;
        ss << "IndexStats{lookups=" << total_lookups_
           << " hit_rate=" << hit_rate()
           << " scans=" << total_scans_
           << " entries_scanned=" << total_entries_scanned_ << "}";
        return ss.str();
    }

private:
    size_t total_lookups_ = 0, hits_ = 0, misses_ = 0;
    size_t total_scans_ = 0, total_entries_scanned_ = 0;
    uint64_t total_us_ = 0;
};

} // namespace nexus

namespace nexus {

class IndexPrefetcher {
public:
    explicit IndexPrefetcher(const GlobalIndex& idx) : idx_(idx) {}

    void warmup(const Slice& start, const Slice& end) {
        auto entries = idx_.overlapping(start, end);
        prefetched_ = entries.size();
    }

    size_t prefetched() const { return prefetched_; }

private:
    const GlobalIndex& idx_;
    size_t             prefetched_ = 0;
};

class IndexCompactor {
public:
    explicit IndexCompactor(GlobalIndex& idx) : idx_(idx) {}

    size_t compact() {
        size_t before = idx_.total_runs();
        idx_.compact_index();
        size_t after = idx_.total_runs();
        return before - after;
    }

private:
    GlobalIndex& idx_;
};

class IndexCheckpoint {
public:
    explicit IndexCheckpoint(const GlobalIndex& idx) : idx_(idx) {}

    std::string serialize() const {
        std::ostringstream ss;
        ss << "{entries=" << idx_.total_runs()
           << " total_entries=" << idx_.total_entries()
           << " bytes=" << idx_.total_bytes() << "}";
        return ss.str();
    }

private:
    const GlobalIndex& idx_;
};

struct IndexHealthReport {
    bool    healthy          = true;
    size_t  total_runs       = 0;
    size_t  total_entries    = 0;
    size_t  total_bytes      = 0;
    size_t  level_counts[LEVEL_COUNT] = {};
    double  avg_entries_per_run = 0.0;
    std::vector<std::string> warnings;

    std::string summary() const {
        std::ostringstream ss;
        ss << "IndexHealth{runs=" << total_runs
           << " entries=" << total_entries
           << " bytes=" << total_bytes
           << " healthy=" << healthy << "}";
        return ss.str();
    }
};

IndexHealthReport check_index_health(const GlobalIndex& idx,
                                      const LevelManifest& manifest) {
    IndexHealthReport r;
    r.total_runs    = idx.total_runs();
    r.total_entries = idx.total_entries();
    r.total_bytes   = idx.total_bytes();
    for (LevelId l = 0; l < LEVEL_COUNT; l++) {
        r.level_counts[(size_t)l] = manifest.run_count(l);
    }
    r.avg_entries_per_run = r.total_runs > 0
        ? (double)r.total_entries / r.total_runs : 0.0;
    if (r.total_runs > 100) r.warnings.push_back("high run count");
    r.healthy = r.warnings.empty();
    return r;
}

} // namespace nexus
