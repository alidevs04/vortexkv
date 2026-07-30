#include "index/memtable2.h"
#include "engine/statistics.h"
#include "index/bloom.h"
#include <sstream>
#include <algorithm>
#include <numeric>
#include <map>
#include <optional>

namespace nexus {

class MemTableScanner {
public:
    explicit MemTableScanner(const MemTable2& m) : mem_(m) {}

    std::vector<KeyValue> scan(const Slice& start, const Slice& end,
                               SeqNum snapshot = UINT64_MAX) const {
        std::string s = start.str(), e = end.str();
        std::vector<KeyValue> result;
        auto it = mem_.new_iterator();
        it.seek_first();
        while (it.valid()) {
            std::string k = it.key().str();
            if (k > e) break;
            if (k >= s && it.seq() <= snapshot && !it.is_del()) {
                KeyValue kv;
                kv.key   = k;
                kv.value = it.value().str();
                kv.seq   = it.seq();
                result.push_back(std::move(kv));
            }
            it.next();
        }
        return result;
    }

    size_t count_range(const Slice& start, const Slice& end) const {
        return scan(start, end).size();
    }

    std::optional<KeyValue> get(const Slice& key, SeqNum snapshot = UINT64_MAX) const {
        std::string v;
        if (!mem_.get(key, v, snapshot)) return std::nullopt;
        KeyValue kv; kv.key = key.str(); kv.value = v;
        return kv;
    }

private:
    const MemTable2& mem_;
};

class MemTableFlushController {
public:
    explicit MemTableFlushController(size_t threshold = 4*1024*1024)
        : threshold_(threshold) {}

    bool should_flush(const MemTable2& m) const {
        return m.byte_size() >= threshold_;
    }

    bool should_flush_due_to_count(const MemTable2& m, size_t max_count = 100000) const {
        return m.write_count() >= max_count;
    }

    void tune_threshold(double util) {
        if (util > 0.95) threshold_ = (size_t)(threshold_ * 0.9);
        else if (util < 0.5) threshold_ = (size_t)(threshold_ * 1.1);
    }

    size_t threshold() const { return threshold_; }

private:
    size_t threshold_;
};

class MemTableBloomFilter {
public:
    explicit MemTableBloomFilter(const MemTable2& m, double fpr = 0.01) {
        size_t n = m.write_count() + 1;
        filter_ = std::make_unique<BloomFilter>(n, fpr);
        auto it = m.new_iterator();
        for (it.seek_first(); it.valid(); it.next()) {
            filter_->insert(it.key());
        }
    }

    bool might_contain(const Slice& key) const {
        return filter_->might_contain(key);
    }

    size_t bit_count() const { return filter_->bit_count(); }
    size_t inserted()  const { return filter_->inserted(); }

private:
    std::unique_ptr<BloomFilter> filter_;
};

class MemTableMerger {
public:
    static std::vector<KeyValue>
    merge(const MemTable2& newer, const MemTable2& older) {
        auto newer_entries = newer.to_sorted_vec();
        auto older_entries = older.to_sorted_vec();

        std::map<std::string,KeyValue> merged;
        for (auto& kv : older_entries)  merged[kv.key] = kv;
        for (auto& kv : newer_entries)  merged[kv.key] = kv;

        std::vector<KeyValue> result;
        result.reserve(merged.size());
        for (auto& [k,v] : merged) result.push_back(v);
        return result;
    }

    static size_t deduplicate(std::vector<KeyValue>& entries) {
        if (entries.empty()) return 0;
        std::sort(entries.begin(), entries.end(),
                  [](const KeyValue& a, const KeyValue& b){
                      return a.key < b.key || (a.key == b.key && a.seq > b.seq);
                  });
        size_t removed = 0;
        auto write = entries.begin();
        for (auto read = entries.begin(); read != entries.end(); ) {
            *write = *read;
            ++read;
            while (read != entries.end() && read->key == write->key) {
                ++read; ++removed;
            }
            ++write;
        }
        entries.erase(write, entries.end());
        return removed;
    }
};

class MemTableMonitor {
public:
    struct Metrics {
        size_t   write_count      = 0;
        size_t   byte_size        = 0;
        size_t   entry_count      = 0;
        bool     is_full          = false;
        double   fill_fraction    = 0.0;
        uint64_t age_us           = 0;
    };

    explicit MemTableMonitor(const MemTable2& m, size_t flush_threshold = 4*1024*1024)
        : mem_(m), threshold_(flush_threshold) {}

    Metrics capture() const {
        Metrics m;
        m.write_count = mem_.write_count();
        m.byte_size   = mem_.byte_size();
        m.is_full     = mem_.is_full();
        m.fill_fraction = threshold_ > 0 ? (double)mem_.byte_size() / threshold_ : 0.0;
        return m;
    }

    std::string report() const {
        auto m = capture();
        std::ostringstream ss;
        ss << "MemTable{writes=" << m.write_count
           << " bytes=" << m.byte_size
           << " fill=" << m.fill_fraction
           << " full=" << m.is_full << "}";
        return ss.str();
    }

private:
    const MemTable2& mem_;
    size_t threshold_;
};

struct MemTableSwitchEvent {
    uint64_t timestamp_us = 0;
    size_t   entries      = 0;
    size_t   bytes        = 0;
    size_t   writes       = 0;
    bool     forced       = false;
};

class MemTableHistory {
public:
    void record_switch(const MemTable2& mem, bool forced = false) {
        MemTableSwitchEvent e;
        e.bytes  = mem.byte_size();
        e.writes = mem.write_count();
        e.forced = forced;
        history_.push_back(e);
    }

    size_t switch_count() const { return history_.size(); }

    double avg_fill_bytes() const {
        if (history_.empty()) return 0;
        size_t sum = 0;
        for (auto& e : history_) sum += e.bytes;
        return (double)sum / history_.size();
    }

    double avg_writes_per_switch() const {
        if (history_.empty()) return 0;
        size_t sum = 0;
        for (auto& e : history_) sum += e.writes;
        return (double)sum / history_.size();
    }

    const std::vector<MemTableSwitchEvent>& history() const { return history_; }

private:
    std::vector<MemTableSwitchEvent> history_;
};

class MemTableKeyDistribution {
public:
    explicit MemTableKeyDistribution(const MemTable2& m) {
        auto it = m.new_iterator();
        for (it.seek_first(); it.valid(); it.next()) {
            std::string k = it.key().str();
            if (!k.empty()) {
                char bucket = k[0];
                buckets_[(uint8_t)bucket]++;
                total_++;
            }
        }
    }

    double uniformity_score() const {
        if (total_ == 0) return 1.0;
        double expected = (double)total_ / 26;
        double variance = 0;
        for (char c = 'a'; c <= 'z'; c++) {
            auto it = buckets_.find((uint8_t)c);
            double count = it != buckets_.end() ? it->second : 0;
            double diff = count - expected;
            variance += diff * diff;
        }
        return expected > 0 ? 1.0 - (variance / (26 * expected * expected)) : 1.0;
    }

    size_t max_bucket() const {
        size_t mx = 0;
        for (auto& [k,v] : buckets_) mx = std::max(mx, v);
        return mx;
    }

    size_t total() const { return total_; }

private:
    std::map<uint8_t,size_t> buckets_;
    size_t total_ = 0;
};

} // namespace nexus
