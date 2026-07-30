#pragma once
#include <sstream>
#include "core/types.h"
#include "engine/compaction.h"
#include <vector>
#include <optional>
#include <string>

namespace nexus {

enum class CompactionStyle {
    Leveled   = 0,
    Universal = 1,
    FIFO      = 2,
};

struct CompactionPriority {
    LevelId  level;
    double   score;
    size_t   input_entries;
    size_t   output_level_entries;
    bool     is_manual = false;
};

class CompactionPolicy {
public:
    virtual ~CompactionPolicy() = default;
    virtual std::optional<CompactionPriority>
        pick_compaction(const LevelManifest& m) const = 0;
    virtual bool should_compact(const LevelManifest& m, LevelId l) const = 0;
    virtual std::string name() const = 0;
};

class LeveledCompactionPolicy : public CompactionPolicy {
public:
    explicit LeveledCompactionPolicy(size_t level_multiplier = 10,
                                     size_t base_bytes       = 64*1024*1024)
        : level_multiplier_(level_multiplier)
        , base_bytes_(base_bytes)
    {}

    std::optional<CompactionPriority>
    pick_compaction(const LevelManifest& m) const override {
        double best_score = 1.0;
        LevelId best_level = LEVEL_COUNT;
        for (LevelId l = 0; l < LEVEL_COUNT - 1; l++) {
            double score = compute_score(m, l);
            if (score > best_score) { best_score = score; best_level = l; }
        }
        if (best_level >= LEVEL_COUNT) return std::nullopt;
        CompactionPriority p;
        p.level         = best_level;
        p.score         = best_score;
        p.input_entries = m.total_entries(best_level);
        p.output_level_entries = m.total_entries(best_level + 1);
        return p;
    }

    bool should_compact(const LevelManifest& m, LevelId l) const override {
        return compute_score(m, l) > 1.0;
    }

    std::string name() const override { return "LeveledCompaction"; }

private:
    size_t level_multiplier_;
    size_t base_bytes_;

    double compute_score(const LevelManifest& m, LevelId l) const {
        size_t entries = m.total_entries(l);
        size_t bytes   = entries * 64;
        size_t max_b   = base_bytes_;
        for (LevelId i = 0; i < l; i++) max_b *= level_multiplier_;
        return max_b > 0 ? (double)bytes / (double)max_b : 0.0;
    }
};

class UniversalCompactionPolicy : public CompactionPolicy {
public:
    explicit UniversalCompactionPolicy(size_t ratio = 200, size_t min_merge = 2)
        : ratio_(ratio), min_merge_(min_merge) {}

    std::optional<CompactionPriority>
    pick_compaction(const LevelManifest& m) const override {
        size_t total_runs = 0;
        for (LevelId l = 0; l < LEVEL_COUNT; l++) total_runs += m.run_count(l);
        if (total_runs < min_merge_) return std::nullopt;
        CompactionPriority p;
        p.level         = 0;
        p.score         = (double)total_runs / (double)min_merge_;
        p.input_entries = m.total_entries(0);
        return p;
    }

    bool should_compact(const LevelManifest& m, LevelId l) const override {
        return m.run_count(l) >= min_merge_;
    }

    std::string name() const override { return "UniversalCompaction"; }

private:
    size_t ratio_;
    size_t min_merge_;
};

class FIFOCompactionPolicy : public CompactionPolicy {
public:
    explicit FIFOCompactionPolicy(size_t max_bytes = 1024*1024*1024)
        : max_bytes_(max_bytes) {}

    std::optional<CompactionPriority>
    pick_compaction(const LevelManifest& m) const override {
        size_t total_bytes = m.total_entries(0) * 64;
        if (total_bytes <= max_bytes_) return std::nullopt;
        CompactionPriority p;
        p.level = 0; p.score = (double)total_bytes / (double)max_bytes_;
        p.input_entries = m.total_entries(0);
        return p;
    }

    bool should_compact(const LevelManifest& m, LevelId l) const override {
        return l == 0 && m.total_entries(0) * 64 > max_bytes_;
    }

    std::string name() const override { return "FIFOCompaction"; }

private:
    size_t max_bytes_;
};

std::unique_ptr<CompactionPolicy> make_policy(CompactionStyle style);

struct CompactionDecision {
    bool        should_compact = false;
    LevelId     source_level   = 0;
    double      priority_score = 0.0;
    std::string reason;
};

CompactionDecision decide_compaction(const LevelManifest& m,
                                     const CompactionPolicy& policy);

struct RateLimiter {
    size_t   bytes_per_sec;
    uint64_t last_check_us = 0;
    size_t   accumulated   = 0;

    explicit RateLimiter(size_t bps = 64*1024*1024) : bytes_per_sec(bps) {}

    void consume(size_t bytes) { accumulated += bytes; }
    bool should_throttle() const { return accumulated > bytes_per_sec; }
    void reset() { accumulated = 0; }
};

} // namespace nexus

namespace nexus {

struct CompactionWindow {
    LevelId  source;
    LevelId  target;
    uint64_t start_time_us = 0;
    uint64_t end_time_us   = 0;
    size_t   input_entries = 0;
    size_t   output_entries= 0;
    bool     completed     = false;

    uint64_t duration_us() const {
        return end_time_us > start_time_us ? end_time_us - start_time_us : 0;
    }

    double output_rate_per_us() const {
        uint64_t d = duration_us();
        return d > 0 ? (double)output_entries / d : 0.0;
    }

    std::string summary() const {
        std::ostringstream ss;
        ss << "CWindow{L" << (int)source << "->L" << (int)target
           << " in=" << input_entries
           << " out=" << output_entries
           << " dur=" << duration_us() << "us"
           << " done=" << completed << "}";
        return ss.str();
    }
};

class CompactionWindowTracker {
public:
    void begin(LevelId src, LevelId tgt, size_t in_entries) {
        current_.source        = src;
        current_.target        = tgt;
        current_.input_entries = in_entries;
        current_.completed     = false;
    }

    void end(size_t out_entries) {
        current_.output_entries = out_entries;
        current_.completed      = true;
        history_.push_back(current_);
        if (history_.size() > 100) history_.erase(history_.begin());
    }

    const std::vector<CompactionWindow>& history() const { return history_; }
    size_t completed_count() const { return history_.size(); }

    double avg_write_amplification() const {
        if (history_.empty()) return 1.0;
        double sum = 0;
        for (auto& w : history_) {
            if (w.input_entries > 0)
                sum += (double)w.output_entries / w.input_entries;
        }
        return sum / history_.size();
    }

private:
    CompactionWindow              current_;
    std::vector<CompactionWindow> history_;
};

} // namespace nexus
