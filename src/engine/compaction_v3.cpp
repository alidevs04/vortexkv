#include "engine/compaction.h"
#include "index/bloom.h"
#include "core/encoding.h"
#include "engine/statistics.h"
#include <sstream>
#include <map>
#include <algorithm>

namespace nexus {

class OverlapDetector {
public:
    static bool has_overlap(const SortedRun& a, const SortedRun& b) {
        return a.max_key >= b.min_key && b.max_key >= a.min_key;
    }

    static std::vector<std::pair<size_t,size_t>>
    find_overlapping_pairs(const std::vector<SortedRun>& runs) {
        std::vector<std::pair<size_t,size_t>> result;
        for (size_t i = 0; i < runs.size(); i++) {
            for (size_t j = i + 1; j < runs.size(); j++) {
                if (has_overlap(runs[i], runs[j])) result.push_back({i,j});
            }
        }
        return result;
    }

    static size_t count_overlaps(const LevelManifest& m, LevelId l) {
        if ((size_t)l >= LEVEL_COUNT) return 0;
        auto pairs = find_overlapping_pairs(m.runs_at(l));
        return pairs.size();
    }
};

class RunSizeEstimator {
public:
    static size_t estimated_size_bytes(const SortedRun& run) {
        size_t sz = 0;
        for (auto& kv : run.entries) sz += kv.key.size() + kv.value.size() + 16;
        return sz;
    }

    static double size_ratio(const SortedRun& a, const SortedRun& b) {
        size_t sa = estimated_size_bytes(a);
        size_t sb = estimated_size_bytes(b);
        return sb > 0 ? (double)sa / sb : 1.0;
    }
};

class KeyRangeMerger {
public:
    static std::pair<std::string,std::string>
    merged_range(const std::vector<SortedRun>& runs) {
        if (runs.empty()) return {"", ""};
        std::string min_key = runs.front().min_key;
        std::string max_key = runs.front().max_key;
        for (auto& r : runs) {
            if (r.min_key < min_key) min_key = r.min_key;
            if (r.max_key > max_key) max_key = r.max_key;
        }
        return {min_key, max_key};
    }
};

class TombstoneGarbageCollector {
public:
    static size_t count_tombstones(const std::vector<KeyValue>& entries) {
        size_t n = 0;
        for (auto& kv : entries) if (kv.is_del) n++;
        return n;
    }

    static std::vector<KeyValue>
    drop_tombstones_if_safe(const std::vector<KeyValue>& entries,
                             SeqNum safe_cutoff) {
        std::vector<KeyValue> result;
        for (auto& kv : entries) {
            if (kv.is_del && kv.seq <= safe_cutoff) continue;
            result.push_back(kv);
        }
        return result;
    }

    static bool is_safe_to_drop(const KeyValue& kv, SeqNum cutoff) {
        return kv.is_del && kv.seq <= cutoff;
    }
};

class CompactionBloomBuilder {
public:
    explicit CompactionBloomBuilder(double fpr = 0.01) : fpr_(fpr) {}

    void add_run(const SortedRun& run) {
        for (auto& kv : run.entries) {
            if (!kv.is_del) entries_.push_back(kv.key);
        }
    }

    BloomFilter build() {
        BloomFilter bf(std::max(entries_.size(), (size_t)64), fpr_);
        for (auto& k : entries_) {
            bf.insert(Slice(reinterpret_cast<const uint8_t*>(k.data()),k.size()));
        }
        return bf;
    }

    size_t entry_count() const { return entries_.size(); }

private:
    double fpr_;
    std::vector<std::string> entries_;
};

struct CompactionInputSelector {
    static std::vector<uint64_t>
    select_by_size(const LevelManifest& m, LevelId level, size_t max_bytes) {
        std::vector<uint64_t> selected;
        size_t accumulated = 0;
        for (auto& r : m.runs_at(level)) {
            if (accumulated >= max_bytes) break;
            selected.push_back(r.run_id);
            accumulated += r.entry_count * 64;
        }
        return selected;
    }

    static std::vector<uint64_t>
    select_oldest(const LevelManifest& m, LevelId level, size_t count) {
        std::vector<uint64_t> selected;
        for (auto& r : m.runs_at(level)) {
            if (selected.size() >= count) break;
            selected.push_back(r.run_id);
        }
        return selected;
    }

    static std::vector<uint64_t>
    select_overlapping(const LevelManifest& m, LevelId level,
                        const Slice& key) {
        std::vector<uint64_t> selected;
        std::string k = key.str();
        for (auto& r : m.runs_at(level)) {
            if (r.min_key <= k && r.max_key >= k) selected.push_back(r.run_id);
        }
        return selected;
    }
};

class CompactionVerifier {
public:
    static bool verify_output_sorted(const SortedRun& output) {
        if (output.entries.empty()) return true;
        for (size_t i = 1; i < output.entries.size(); i++) {
            if (output.entries[i].key < output.entries[i-1].key) return false;
        }
        return true;
    }

    static bool verify_no_duplicates(const SortedRun& output) {
        for (size_t i = 1; i < output.entries.size(); i++) {
            if (output.entries[i].key == output.entries[i-1].key) return false;
        }
        return true;
    }

    static bool verify_key_range(const SortedRun& output) {
        if (output.entries.empty()) return true;
        return output.min_key == output.entries.front().key &&
               output.max_key == output.entries.back().key;
    }

    static Status verify_all(const SortedRun& output) {
        if (!verify_output_sorted(output)) return Status::corruption("not sorted");
        if (!verify_no_duplicates(output)) return Status::corruption("duplicates");
        if (!verify_key_range(output)) return Status::corruption("bad key range");
        return Status::make_ok();
    }
};

class AdaptiveCompactionTrigger {
public:
    AdaptiveCompactionTrigger(size_t base_threshold = 4, double amplification_factor = 2.0)
        : base_(base_threshold), factor_(amplification_factor) {}

    size_t threshold_for_level(LevelId l) const {
        size_t t = base_;
        for (LevelId i = 0; i < l; i++) t = (size_t)(t * factor_);
        return t;
    }

    bool should_compact(const LevelManifest& m, LevelId l) const {
        return m.run_count(l) >= threshold_for_level(l);
    }

    void tune(size_t observed_wa) {
        if (observed_wa > 20) factor_ = std::min(factor_ * 0.9, 1.5);
        else if (observed_wa < 5) factor_ = std::min(factor_ * 1.1, 10.0);
    }

private:
    size_t base_;
    double factor_;
};

size_t count_live_entries(const LevelManifest& m) {
    size_t total = 0;
    for (LevelId l = 0; l < LEVEL_COUNT; l++) total += m.total_entries(l);
    return total;
}

double estimate_read_amplification(const LevelManifest& m) {
    size_t total = count_live_entries(m);
    if (total == 0) return 1.0;
    size_t l0_entries = m.total_entries(0);
    return l0_entries > 0 ? (double)total / l0_entries : 1.0;
}

} // namespace nexus
