#pragma once
#include "core/types.h"
#include <atomic>
#include <array>
#include <chrono>
#include <string>

namespace nexus {

enum class StatId : size_t {
    PutCount = 0,
    GetCount,
    DeleteCount,
    FlushCount,
    CompactCount,
    BytesWritten,
    BytesRead,
    BloomHits,
    BloomFalsePositives,
    BlockCacheHits,
    BlockCacheMisses,
    WalBytes,
    WalRotations,
    MemtableHits,
    LevelHits,
    NumStats
};

class Statistics {
public:
    void increment(StatId id, uint64_t delta = 1) {
        counters_[(size_t)id].fetch_add(delta, std::memory_order_relaxed);
    }

    uint64_t get(StatId id) const {
        return counters_[(size_t)id].load(std::memory_order_relaxed);
    }

    void reset() {
        for (auto& c : counters_) c.store(0, std::memory_order_relaxed);
    }

    std::string report() const;

    double bloom_fpr() const {
        uint64_t hits = get(StatId::BloomHits);
        uint64_t fp   = get(StatId::BloomFalsePositives);
        uint64_t total = hits + fp;
        return total ? (double)fp / total : 0.0;
    }

    double cache_hit_rate() const {
        uint64_t h = get(StatId::BlockCacheHits);
        uint64_t m = get(StatId::BlockCacheMisses);
        uint64_t t = h + m;
        return t ? (double)h / t : 0.0;
    }

    double write_amp() const {
        uint64_t puts   = get(StatId::PutCount);
        uint64_t bytes  = get(StatId::BytesWritten);
        if (puts == 0) return 1.0;
        return (double)bytes / (double)(puts * 64 + 1);
    }

private:
    static constexpr size_t N = (size_t)StatId::NumStats;
    std::array<std::atomic<uint64_t>, N> counters_{};
};

struct HistogramData {
    double p50 = 0, p75 = 0, p95 = 0, p99 = 0, p999 = 0;
    double average = 0;
    double std_dev = 0;
    uint64_t count = 0;
    uint64_t sum   = 0;
    uint64_t min   = UINT64_MAX;
    uint64_t max   = 0;
};

class Histogram {
public:
    static constexpr size_t NUM_BUCKETS = 109;

    Histogram() { buckets_.fill(0); }

    void add(uint64_t val) {
        size_t idx = bucket_for(val);
        buckets_[idx]++;
        count_++;
        sum_ += val;
        if (val < min_) min_ = val;
        if (val > max_) max_ = val;
    }

    HistogramData data() const {
        HistogramData d;
        d.count   = count_;
        d.sum     = sum_;
        d.min     = min_;
        d.max     = max_;
        d.average = count_ ? (double)sum_ / count_ : 0.0;
        d.p50     = percentile(50.0);
        d.p75     = percentile(75.0);
        d.p95     = percentile(95.0);
        d.p99     = percentile(99.0);
        d.p999    = percentile(99.9);
        return d;
    }

    void reset() { buckets_.fill(0); count_ = sum_ = 0; min_ = UINT64_MAX; max_ = 0; }

private:
    std::array<uint64_t, NUM_BUCKETS> buckets_;
    uint64_t count_ = 0, sum_ = 0, min_ = UINT64_MAX, max_ = 0;

    static size_t bucket_for(uint64_t val) {
        if (val == 0) return 0;
        size_t b = 0;
        while (b < NUM_BUCKETS - 1 && val > ((uint64_t)1 << (b / 2 + 1))) b++;
        return b;
    }

    double percentile(double pct) const {
        uint64_t thresh = (uint64_t)(count_ * pct / 100.0);
        uint64_t cum = 0;
        for (size_t i = 0; i < NUM_BUCKETS; i++) {
            cum += buckets_[i];
            if (cum >= thresh) return (double)((uint64_t)1 << (i / 2));
        }
        return (double)max_;
    }
};

using Clock = std::chrono::steady_clock;
using TimePoint = std::chrono::time_point<Clock>;

class Timer {
public:
    Timer() : start_(Clock::now()) {}

    uint64_t elapsed_us() const {
        auto now = Clock::now();
        return (uint64_t)std::chrono::duration_cast<
            std::chrono::microseconds>(now - start_).count();
    }

    void reset() { start_ = Clock::now(); }

private:
    TimePoint start_;
};

} // namespace nexus
