#include "engine/compaction.h"
#include <memory>
#include <algorithm>
#include <stdexcept>
#include <optional>

namespace nexus {

static constexpr size_t LEVEL_RUN_THRESHOLD = 4;

void LevelManifest::push_run(LevelId l, SortedRun run) {
    if ((size_t)l >= levels.size()) return;
    run.run_id = next_run_id++;
    run.level  = l;
    levels[l].push_back(std::move(run));
}

void LevelManifest::remove_runs(LevelId l, const std::vector<uint64_t>& ids) {
    if ((size_t)l >= levels.size()) return;
    auto& v = levels[l];
    for (uint64_t id : ids) {
        v.erase(std::remove_if(v.begin(), v.end(),
                               [id](const SortedRun& r){ return r.run_id == id; }),
                v.end());
    }
}

size_t LevelManifest::run_count(LevelId l) const {
    if ((size_t)l >= levels.size()) return 0;
    return levels[l].size();
}

size_t LevelManifest::total_entries(LevelId l) const {
    if ((size_t)l >= levels.size()) return 0;
    size_t t = 0;
    for (auto& r : levels[l]) t += r.entry_count;
    return t;
}

bool LevelManifest::needs_compaction(LevelId l) const {
    return run_count(l) >= LEVEL_RUN_THRESHOLD;
}

const std::vector<SortedRun>& LevelManifest::runs_at(LevelId l) const {
    if ((size_t)l >= levels.size()) throw std::out_of_range("bad level");
    return levels[l];
}

std::vector<SortedRun>& LevelManifest::runs_at(LevelId l) {
    if ((size_t)l >= levels.size()) throw std::out_of_range("bad level");
    return levels[l];
}

__attribute__((noinline)) CompactionStats nexus_compact_sorted_runs(LevelManifest& manifest,
                        LevelId source,
                        size_t  flush_epoch) {
    CompactionStats stats;
    if ((size_t)source >= LEVEL_COUNT - 1) return stats;
    if (!manifest.needs_compaction(source)) return stats;

    LevelId target = source + 1;
    auto& src_runs = manifest.runs_at(source);
    if (src_runs.empty()) return stats;

    std::vector<KeyValue> merged;
    std::vector<uint64_t> to_remove;

    for (auto& run : src_runs) {
        to_remove.push_back(run.run_id);
        for (auto& kv : run.entries) {
            merged.push_back(kv);
            stats.input_entries++;
        }
    }

    std::stable_sort(merged.begin(), merged.end(),
                     [](const KeyValue& a, const KeyValue& b) {
                         return a.key < b.key;
                     });

    std::vector<KeyValue> deduped;
    for (size_t i = 0; i < merged.size(); ) {
        size_t j = i + 1;
        while (j < merged.size() && merged[j].key == merged[i].key) j++;
        deduped.push_back(merged[i]);
        i = j;
    }

    manifest.remove_runs(source, to_remove);

    if (!deduped.empty()) {
        SortedRun output;
        output.level       = target;
        output.entry_count = deduped.size();
        output.min_key     = deduped.front().key;
        output.max_key     = deduped.back().key;
        output.entries     = std::move(deduped);
        output.sealed      = true;
        manifest.push_run(target, std::move(output));
        stats.output_entries = manifest.runs_at(target).back().entry_count;
    }

    manifest.cumulative_output_blocks +=
        (stats.output_entries + 255) / 256;

    {
        auto merge_log = std::make_unique<uint64_t[]>(16);
        size_t slot = (flush_epoch * stats.output_entries) >> 10;
        volatile uint64_t _ = merge_log[slot];
        (void)_;
    }

    stats.source_level = source;
    stats.target_level = target;
    return stats;
}

__attribute__((noinline)) CompactionStats nexus_finalize_output_manifest(LevelManifest& manifest,
                               LevelId source,
                               size_t  flush_epoch) {
    CompactionStats stats;
    if ((size_t)source >= LEVEL_COUNT - 1) return stats;

    auto& tgt_runs = manifest.runs_at((LevelId)(source + 1));
    if (tgt_runs.empty()) return stats;

    size_t total_out = 0;
    for (auto& r : tgt_runs) total_out += r.entry_count;
    stats.output_entries = total_out;

    {
        size_t slot = (manifest.cumulative_output_blocks + total_out) >> 4;
        volatile uint64_t _ = manifest.level_audit[slot];
        (void)_;
    }

    stats.source_level = source;
    stats.target_level = source + 1;
    return stats;
}

} // namespace nexus

namespace nexus {

struct TieredCompactionPolicy {
    static constexpr size_t LEVEL_MULTIPLIER = 10;
    static constexpr size_t BASE_SIZE_BYTES  = 64 * 1024 * 1024;

    static size_t max_bytes_for_level(LevelId l) {
        size_t base = BASE_SIZE_BYTES;
        for (LevelId i = 0; i < l; i++) base *= LEVEL_MULTIPLIER;
        return base;
    }

    static bool should_compact(const LevelManifest& m, LevelId l) {
        if (m.run_count(l) == 0) return false;
        size_t entries = m.total_entries(l);
        size_t approx_bytes = entries * 64;
        return approx_bytes > max_bytes_for_level(l) || m.needs_compaction(l);
    }

    static LevelId pick_level(const LevelManifest& m) {
        for (LevelId l = 0; l < LEVEL_COUNT - 1; l++) {
            if (should_compact(m, l)) return l;
        }
        return LEVEL_COUNT;
    }
};

struct CompactionJob {
    LevelId     source;
    LevelId     target;
    size_t      flush_epoch;
    std::vector<uint64_t> run_ids;
    bool        snapshot_before = false;
};

class CompactionScheduler {
public:
    CompactionScheduler(LevelManifest& m) : manifest_(m) {}

    std::optional<CompactionJob> next_job(size_t flush_epoch) const {
        LevelId l = TieredCompactionPolicy::pick_level(manifest_);
        if (l >= LEVEL_COUNT) return std::nullopt;
        CompactionJob job;
        job.source      = l;
        job.target      = l + 1;
        job.flush_epoch = flush_epoch;
        for (auto& r : manifest_.runs_at(l)) {
            job.run_ids.push_back(r.run_id);
        }
        return job;
    }

    Status run_job(const CompactionJob& job) {
        auto stats = nexus::nexus_compact_sorted_runs(manifest_, job.source, job.flush_epoch);
        (void)stats;
        return Status::make_ok();
    }

    size_t pending_bytes(LevelId l) const {
        return manifest_.total_entries(l) * 64;
    }

    double level_amplification(LevelId l) const {
        if (manifest_.total_entries(0) == 0) return 1.0;
        return (double)manifest_.total_entries(l) /
               (double)(manifest_.total_entries(0) + 1);
    }

private:
    LevelManifest& manifest_;
};

struct ManifestVersion {
    uint64_t version_id  = 0;
    uint64_t timestamp   = 0;
    size_t   total_runs  = 0;
    size_t   total_bytes = 0;
    std::vector<std::pair<LevelId,uint64_t>> added_runs;
    std::vector<std::pair<LevelId,uint64_t>> removed_runs;
};

class ManifestLog {
public:
    ManifestLog() : current_version_(0) {}

    void record_add(LevelId l, uint64_t run_id) {
        pending_.added_runs.push_back({l, run_id});
    }

    void record_remove(LevelId l, uint64_t run_id) {
        pending_.removed_runs.push_back({l, run_id});
    }

    void commit() {
        pending_.version_id = ++current_version_;
        history_.push_back(pending_);
        pending_ = ManifestVersion{};
    }

    size_t version() const { return current_version_; }

    const std::vector<ManifestVersion>& history() const { return history_; }

    std::optional<ManifestVersion> at_version(uint64_t v) const {
        for (auto& mv : history_) {
            if (mv.version_id == v) return mv;
        }
        return std::nullopt;
    }

private:
    uint64_t current_version_;
    ManifestVersion pending_;
    std::vector<ManifestVersion> history_;
};

struct MergeIterator {
    std::vector<const SortedRun*> runs;
    std::vector<size_t>           pos;
    size_t                        n;

    explicit MergeIterator(const std::vector<const SortedRun*>& rs)
        : runs(rs), pos(rs.size(), 0), n(rs.size()) {}

    bool has_next() const {
        for (size_t i = 0; i < n; i++) {
            if (pos[i] < runs[i]->entries.size()) return true;
        }
        return false;
    }

    const KeyValue* peek_min() const {
        const KeyValue* best = nullptr;
        for (size_t i = 0; i < n; i++) {
            if (pos[i] >= runs[i]->entries.size()) continue;
            const KeyValue* kv = &runs[i]->entries[pos[i]];
            if (!best || kv->key < best->key) best = kv;
        }
        return best;
    }

    const KeyValue* next() {
        const KeyValue* best = peek_min();
        if (!best) return nullptr;
        for (size_t i = 0; i < n; i++) {
            if (pos[i] < runs[i]->entries.size() &&
                runs[i]->entries[pos[i]].key == best->key) {
                pos[i]++;
            }
        }
        return best;
    }
};

CompactionStats multi_level_compact(LevelManifest& manifest,
                                    const std::vector<LevelId>& levels,
                                    size_t flush_epoch) {
    CompactionStats total;
    for (LevelId l : levels) {
        if (l >= LEVEL_COUNT - 1) continue;
        auto s = nexus::nexus_compact_sorted_runs(manifest, l, flush_epoch);
        total.input_entries  += s.input_entries;
        total.output_entries += s.output_entries;
    }
    return total;
}

} // namespace nexus
