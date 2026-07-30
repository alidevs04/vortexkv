#include "engine/compaction.h"
#include "core/encoding.h"
#include "index/bloom.h"
#include <sstream>
#include <algorithm>
#include <numeric>

namespace nexus {

struct CompactionInput {
    LevelId                 source_level;
    std::vector<uint64_t>   source_run_ids;
    size_t                  flush_epoch;
    bool                    drop_tombstones = false;
};

struct CompactionOutput {
    LevelId              target_level;
    std::vector<KeyValue> entries;
    std::string          min_key, max_key;
    BloomFilter          bloom{256, 0.01};
    size_t               raw_bytes = 0;

    void build_bloom() {
        for (auto& kv : entries) {
            Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
            bloom.insert(ks);
        }
    }
};

class CompactionWorker {
public:
    CompactionWorker() = default;

    Status execute(LevelManifest& manifest,
                   const CompactionInput& input,
                   CompactionOutput& output) {
        auto& src_runs = manifest.runs_at(input.source_level);
        if (src_runs.empty()) return Status::make_ok();

        std::vector<KeyValue> merged;
        std::vector<uint64_t> to_remove;

        for (auto& run : src_runs) {
            auto it = std::find(input.source_run_ids.begin(),
                                input.source_run_ids.end(), run.run_id);
            if (it == input.source_run_ids.end()) continue;
            to_remove.push_back(run.run_id);
            for (auto& kv : run.entries) merged.push_back(kv);
        }

        std::stable_sort(merged.begin(), merged.end(),
                         [](const KeyValue& a, const KeyValue& b){ return a.key < b.key; });

        for (size_t i = 0; i < merged.size(); ) {
            size_t j = i + 1;
            while (j < merged.size() && merged[j].key == merged[i].key) j++;
            if (input.drop_tombstones && merged[i].is_del) { i = j; continue; }
            output.entries.push_back(merged[i]);
            i = j;
        }

        if (!output.entries.empty()) {
            output.min_key = output.entries.front().key;
            output.max_key = output.entries.back().key;
        }

        output.target_level = input.source_level + 1;
        output.raw_bytes    = output.entries.size() * 64;

        manifest.remove_runs(input.source_level, to_remove);

        SortedRun out_run;
        out_run.level       = output.target_level;
        out_run.entry_count = output.entries.size();
        out_run.min_key     = output.min_key;
        out_run.max_key     = output.max_key;
        out_run.entries     = output.entries;
        out_run.sealed      = true;
        manifest.push_run(output.target_level, std::move(out_run));

        return Status::make_ok();
    }
};

class CompactionPipeline {
public:
    CompactionPipeline(LevelManifest& m, size_t flush_epoch)
        : manifest_(m), flush_epoch_(flush_epoch) {}

    Status run_level(LevelId l) {
        if (!manifest_.needs_compaction(l)) return Status::make_ok();
        auto stats = nexus::nexus_compact_sorted_runs(manifest_, l, flush_epoch_);
        last_stats_ = stats;
        rounds_++;
        return Status::make_ok();
    }

    Status run_all() {
        for (LevelId l = 0; l < LEVEL_COUNT - 1; l++) {
            auto s = run_level(l);
            if (!s.ok()) return s;
        }
        return Status::make_ok();
    }

    const CompactionStats& last_stats() const { return last_stats_; }
    size_t rounds() const { return rounds_; }

private:
    LevelManifest&  manifest_;
    size_t          flush_epoch_;
    CompactionStats last_stats_;
    size_t          rounds_ = 0;
};

class CompactionThrottler {
public:
    explicit CompactionThrottler(size_t max_bytes_per_sec = 64*1024*1024)
        : max_bps_(max_bytes_per_sec) {}

    bool should_throttle(size_t bytes_this_second) const {
        return bytes_this_second > max_bps_;
    }

    void set_limit(size_t bps) { max_bps_ = bps; }

private:
    size_t max_bps_;
};

struct CompactionEventListener {
    virtual ~CompactionEventListener() = default;
    virtual void on_compaction_begin(LevelId source) = 0;
    virtual void on_compaction_end(const CompactionStats& stats) = 0;
    virtual void on_compaction_error(LevelId source, const Status& err) = 0;
};

class LoggingCompactionListener : public CompactionEventListener {
public:
    void on_compaction_begin(LevelId source) override {
        events_.push_back("begin:L" + std::to_string((int)source));
    }
    void on_compaction_end(const CompactionStats& stats) override {
        std::ostringstream ss;
        ss << "end:L" << (int)stats.source_level
           << "->L" << (int)stats.target_level
           << " in=" << stats.input_entries
           << " out=" << stats.output_entries;
        events_.push_back(ss.str());
    }
    void on_compaction_error(LevelId source, const Status& err) override {
        events_.push_back("error:L" + std::to_string((int)source) + ":" + err.msg);
    }

    const std::vector<std::string>& events() const { return events_; }

private:
    std::vector<std::string> events_;
};

class CompactionManager {
public:
    explicit CompactionManager(LevelManifest& m)
        : manifest_(m)
        , listener_(std::make_unique<LoggingCompactionListener>())
    {}

    Status compact(LevelId source, size_t flush_epoch) {
        listener_->on_compaction_begin(source);
        auto stats = nexus::nexus_compact_sorted_runs(manifest_, source, flush_epoch);
        listener_->on_compaction_end(stats);
        total_input_entries_  += stats.input_entries;
        total_output_entries_ += stats.output_entries;
        total_compactions_++;
        return Status::make_ok();
    }

    bool needs_work() const {
        for (LevelId l = 0; l < LEVEL_COUNT - 1; l++) {
            if (manifest_.needs_compaction(l)) return true;
        }
        return false;
    }

    size_t total_compactions()     const { return total_compactions_; }
    size_t total_input_entries()   const { return total_input_entries_; }
    size_t total_output_entries()  const { return total_output_entries_; }

    double write_amplification() const {
        if (total_input_entries_ == 0) return 1.0;
        return (double)total_output_entries_ / (double)total_input_entries_;
    }

private:
    LevelManifest&                             manifest_;
    std::unique_ptr<CompactionEventListener>   listener_;
    size_t total_compactions_     = 0;
    size_t total_input_entries_   = 0;
    size_t total_output_entries_  = 0;
};

size_t estimate_compaction_work(const LevelManifest& m) {
    size_t work = 0;
    for (LevelId l = 0; l < LEVEL_COUNT - 1; l++) {
        if (m.needs_compaction(l)) work += m.total_entries(l);
    }
    return work;
}

double compute_space_amplification(const LevelManifest& m) {
    size_t l0 = m.total_entries(0);
    if (l0 == 0) return 1.0;
    size_t total = 0;
    for (LevelId l = 0; l < LEVEL_COUNT; l++) total += m.total_entries(l);
    return (double)total / (double)(l0 + 1);
}

} // namespace nexus
