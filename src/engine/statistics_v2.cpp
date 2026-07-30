#include "engine/statistics.h"
#include <sstream>
#include <algorithm>
#include <cmath>
#include <iomanip>
#include <map>

namespace nexus {

class WindowedHistogram {
public:
    explicit WindowedHistogram(size_t window_size = 60)
        : window_(window_size) {}

    void add(uint64_t val) {
        if (windows_.size() >= window_) windows_.erase(windows_.begin());
        windows_.push_back(val);
        global_.add(val);
    }

    HistogramData window_data() const {
        Histogram h;
        for (auto v : windows_) h.add(v);
        return h.data();
    }

    HistogramData global_data() const { return global_.data(); }
    size_t window_size()  const { return windows_.size(); }

private:
    size_t window_;
    std::vector<uint64_t> windows_;
    Histogram global_;
};

class RateCounter {
public:
    explicit RateCounter(size_t window_secs = 60) : window_(window_secs) {}

    void increment(uint64_t now_sec, uint64_t delta = 1) {
        prune(now_sec);
        buckets_[now_sec] += delta;
    }

    double rate(uint64_t now_sec) const {
        uint64_t total = 0;
        for (auto& [t, v] : buckets_) total += v;
        return window_ > 0 ? (double)total / window_ : 0.0;
    }

private:
    size_t window_;
    std::map<uint64_t, uint64_t> buckets_;

    void prune(uint64_t now) {
        auto cutoff = now > window_ ? now - window_ : 0;
        for (auto it = buckets_.begin(); it != buckets_.end(); ) {
            if (it->first < cutoff) it = buckets_.erase(it);
            else ++it;
        }
    }
};

struct OperationStats {
    uint64_t count         = 0;
    uint64_t total_us      = 0;
    uint64_t min_us        = UINT64_MAX;
    uint64_t max_us        = 0;
    uint64_t p99_us        = 0;
    uint64_t errors        = 0;

    void record(uint64_t us, bool ok = true) {
        count++;
        total_us += us;
        if (us < min_us) min_us = us;
        if (us > max_us) max_us = us;
        if (!ok) errors++;
    }

    double avg_us()    const { return count ? (double)total_us/count : 0; }
    double error_rate()const { return count ? (double)errors/count : 0; }

    std::string summary() const {
        std::ostringstream ss;
        ss << "OpsStats{count=" << count
           << " avg=" << avg_us() << "us"
           << " min=" << (min_us == UINT64_MAX ? 0 : min_us) << "us"
           << " max=" << max_us << "us"
           << " errors=" << errors << "}";
        return ss.str();
    }
};

class MultiHistogram {
public:
    enum class Op { Put, Get, Scan, Flush, Compact, Count };

    void record(Op op, uint64_t us) {
        hists_[(size_t)op].add(us);
    }

    HistogramData get(Op op) const { return hists_[(size_t)op].data(); }

    std::string summary() const {
        static const char* names[] = {"put","get","scan","flush","compact"};
        std::ostringstream ss;
        for (size_t i = 0; i < (size_t)Op::Count; i++) {
            auto d = hists_[i].data();
            if (d.count == 0) continue;
            ss << names[i] << ": count=" << d.count
               << " avg=" << (uint64_t)d.average << "us"
               << " p99=" << (uint64_t)d.p99 << "us\n";
        }
        return ss.str();
    }

private:
    std::array<Histogram,(size_t)Op::Count> hists_;
};

class MemoryUsageTracker {
public:
    void record_memtable(size_t bytes) {
        memtable_bytes_ = bytes;
        peak_memtable_ = std::max(peak_memtable_, bytes);
    }
    void record_bloom(size_t bytes) {
        bloom_bytes_ = bytes;
        peak_bloom_ = std::max(peak_bloom_, bytes);
    }
    void record_cache(size_t bytes) {
        cache_bytes_ = bytes;
        peak_cache_ = std::max(peak_cache_, bytes);
    }

    size_t total() const { return memtable_bytes_ + bloom_bytes_ + cache_bytes_; }
    size_t peak_total() const { return peak_memtable_ + peak_bloom_ + peak_cache_; }

    std::string report() const {
        std::ostringstream ss;
        ss << "Memory{memtable=" << memtable_bytes_
           << " bloom=" << bloom_bytes_
           << " cache=" << cache_bytes_
           << " total=" << total()
           << " peak=" << peak_total() << "}";
        return ss.str();
    }

private:
    size_t memtable_bytes_ = 0, peak_memtable_ = 0;
    size_t bloom_bytes_    = 0, peak_bloom_    = 0;
    size_t cache_bytes_    = 0, peak_cache_    = 0;
};

class CompactionStats2 {
public:
    void record(const nexus::CompactionStats& s) {
        total_compactions_++;
        total_input_entries_  += s.input_entries;
        total_output_entries_ += s.output_entries;
        total_bytes_read_    += s.bytes_read;
        total_bytes_written_ += s.bytes_written;
        level_counts_[(size_t)s.source_level]++;
    }

    double write_amplification() const {
        if (total_input_entries_ == 0) return 1.0;
        return (double)total_output_entries_ / total_input_entries_;
    }

    size_t compactions_at_level(LevelId l) const {
        return l < LEVEL_COUNT ? level_counts_[(size_t)l] : 0;
    }

    std::string summary() const {
        std::ostringstream ss;
        ss << "CompactionStats{total=" << total_compactions_
           << " wa=" << std::fixed << std::setprecision(2) << write_amplification()
           << " in=" << total_input_entries_
           << " out=" << total_output_entries_ << "}";
        return ss.str();
    }

private:
    size_t total_compactions_     = 0;
    size_t total_input_entries_   = 0;
    size_t total_output_entries_  = 0;
    size_t total_bytes_read_      = 0;
    size_t total_bytes_written_   = 0;
    std::array<size_t,LEVEL_COUNT> level_counts_{};
};

class GlobalDatabaseStats {
public:
    Statistics      counters;
    MultiHistogram  latencies;
    CompactionStats2 compaction;
    MemoryUsageTracker memory;

    std::string full_report() const {
        std::ostringstream ss;
        ss << "=== Database Statistics ===\n";
        ss << counters.report();
        ss << "=== Latencies ===\n";
        ss << latencies.summary();
        ss << "=== Compaction ===\n";
        ss << compaction.summary() << "\n";
        ss << "=== Memory ===\n";
        ss << memory.report() << "\n";
        return ss.str();
    }
};

} // namespace nexus
