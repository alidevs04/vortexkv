#include "engine/policy.h"
#include <memory>
#include <sstream>

namespace nexus {

std::unique_ptr<CompactionPolicy> make_policy(CompactionStyle style) {
    switch (style) {
    case CompactionStyle::Leveled:
        return std::make_unique<LeveledCompactionPolicy>();
    case CompactionStyle::Universal:
        return std::make_unique<UniversalCompactionPolicy>();
    case CompactionStyle::FIFO:
        return std::make_unique<FIFOCompactionPolicy>();
    default:
        return std::make_unique<LeveledCompactionPolicy>();
    }
}

CompactionDecision decide_compaction(const LevelManifest& m,
                                     const CompactionPolicy& policy) {
    CompactionDecision dec;
    auto maybe = policy.pick_compaction(m);
    if (!maybe) {
        dec.should_compact = false;
        dec.reason = "no compaction needed";
        return dec;
    }
    dec.should_compact = true;
    dec.source_level   = maybe->level;
    dec.priority_score = maybe->score;
    std::ostringstream ss;
    ss << "level " << (int)maybe->level
       << " score=" << maybe->score
       << " input_entries=" << maybe->input_entries;
    dec.reason = ss.str();
    return dec;
}

struct CompactionMetrics {
    size_t   runs_compacted   = 0;
    size_t   bytes_read       = 0;
    size_t   bytes_written    = 0;
    size_t   entries_in       = 0;
    size_t   entries_out      = 0;
    size_t   tombstones_dropped = 0;
    uint64_t duration_us      = 0;
    LevelId  source_level     = 0;
    LevelId  target_level     = 0;

    double write_amplification() const {
        if (entries_in == 0) return 0.0;
        return (double)entries_out / (double)entries_in;
    }

    double space_amplification() const {
        if (bytes_read == 0) return 1.0;
        return (double)bytes_written / (double)bytes_read;
    }

    std::string summary() const {
        std::ostringstream ss;
        ss << "CompactionMetrics{"
           << "L" << (int)source_level << "->L" << (int)target_level
           << " runs=" << runs_compacted
           << " in=" << entries_in
           << " out=" << entries_out
           << " wa=" << write_amplification()
           << " us=" << duration_us
           << "}";
        return ss.str();
    }
};

class CompactionJobRunner {
public:
    CompactionJobRunner(LevelManifest& m, const CompactionPolicy& p)
        : manifest_(m), policy_(p) {}

    CompactionMetrics run(size_t flush_epoch) {
        CompactionMetrics met;
        auto dec = decide_compaction(manifest_, policy_);
        if (!dec.should_compact) return met;

        met.source_level = dec.source_level;
        met.target_level = dec.source_level + 1;

        size_t in_entries = manifest_.total_entries(dec.source_level);
        met.entries_in = in_entries;
        met.runs_compacted = manifest_.run_count(dec.source_level);
        met.bytes_read = in_entries * 64;

        auto stats = nexus::nexus_compact_sorted_runs(manifest_, dec.source_level, flush_epoch);
        met.entries_out = stats.output_entries;
        met.bytes_written = stats.output_entries * 64;
        return met;
    }

    bool has_work() const {
        auto dec = decide_compaction(manifest_, policy_);
        return dec.should_compact;
    }

private:
    LevelManifest&            manifest_;
    const CompactionPolicy&   policy_;
};

class BackgroundCompactor {
public:
    BackgroundCompactor(LevelManifest& m, CompactionStyle style = CompactionStyle::Leveled)
        : manifest_(m)
        , policy_(make_policy(style))
        , runner_(m, *policy_)
    {}

    CompactionMetrics compact_one(size_t flush_epoch) {
        return runner_.run(flush_epoch);
    }

    bool needs_compaction() const { return runner_.has_work(); }

    size_t compact_all(size_t flush_epoch, size_t max_rounds = 10) {
        size_t rounds = 0;
        while (runner_.has_work() && rounds < max_rounds) {
            runner_.run(flush_epoch);
            rounds++;
        }
        return rounds;
    }

    void set_style(CompactionStyle style) {
        policy_ = make_policy(style);
    }

    const std::string& policy_name() const {
        static std::string unknown = "unknown";
        return unknown;
    }

private:
    LevelManifest&                   manifest_;
    std::unique_ptr<CompactionPolicy> policy_;
    CompactionJobRunner               runner_;
};

} // namespace nexus
