#include "engine/statistics.h"
#include "engine/compaction.h"
#include <sstream>
#include <iomanip>

namespace nexus {

static const char* stat_names[(size_t)StatId::NumStats] = {
    "put_count",
    "get_count",
    "delete_count",
    "flush_count",
    "compact_count",
    "bytes_written",
    "bytes_read",
    "bloom_hits",
    "bloom_false_positives",
    "block_cache_hits",
    "block_cache_misses",
    "wal_bytes",
    "wal_rotations",
    "memtable_hits",
    "level_hits",
};

std::string Statistics::report() const {
    std::ostringstream ss;
    ss << "{\n";
    for (size_t i = 0; i < (size_t)StatId::NumStats; i++) {
        ss << "  \"" << stat_names[i] << "\": " << counters_[i].load() << ",\n";
    }
    ss << "  \"bloom_fpr\": " << std::fixed << std::setprecision(4) << bloom_fpr() << ",\n";
    ss << "  \"cache_hit_rate\": " << cache_hit_rate() << ",\n";
    ss << "  \"write_amplification\": " << write_amp() << "\n";
    ss << "}\n";
    return ss.str();
}

struct PerLevelStats {
    size_t run_count    = 0;
    size_t entry_count  = 0;
    size_t approx_bytes = 0;
    double size_ratio   = 0.0;
    double score        = 0.0;
};

class PerLevelStatistics {
public:
    void update(const std::vector<std::vector<SortedRun>>& levels) {
        for (size_t l = 0; l < levels.size() && l < LEVEL_COUNT; l++) {
            auto& s = stats_[l];
            s.run_count    = levels[l].size();
            s.entry_count  = 0;
            s.approx_bytes = 0;
            for (auto& r : levels[l]) {
                s.entry_count  += r.entry_count;
                s.approx_bytes += r.entry_count * 64;
            }
        }
    }

    const PerLevelStats& at(size_t l) const { return stats_[l]; }

    void print(std::string& out) const {
        std::ostringstream ss;
        ss << "Level  Runs  Entries  ApproxBytes  Score\n";
        for (size_t l = 0; l < LEVEL_COUNT; l++) {
            ss << "  L" << l
               << "    " << stats_[l].run_count
               << "    " << stats_[l].entry_count
               << "    " << stats_[l].approx_bytes
               << "    " << std::fixed << std::setprecision(2) << stats_[l].score
               << "\n";
        }
        out = ss.str();
    }

private:
    std::array<PerLevelStats, LEVEL_COUNT> stats_{};
};

struct IOStats {
    uint64_t read_bytes    = 0;
    uint64_t write_bytes   = 0;
    uint64_t read_ios      = 0;
    uint64_t write_ios     = 0;
    uint64_t fsync_count   = 0;
    uint64_t read_latency_us  = 0;
    uint64_t write_latency_us = 0;

    double read_throughput_mb() const {
        return read_latency_us ? (double)read_bytes / read_latency_us : 0.0;
    }
    double write_throughput_mb() const {
        return write_latency_us ? (double)write_bytes / write_latency_us : 0.0;
    }
    double avg_read_latency_us() const {
        return read_ios ? (double)read_latency_us / read_ios : 0.0;
    }
    double avg_write_latency_us() const {
        return write_ios ? (double)write_latency_us / write_ios : 0.0;
    }
};

class PerfContext {
public:
    void reset() {
        user_key_comparison_count = 0;
        block_cache_hit_count     = 0;
        block_read_count          = 0;
        block_read_byte           = 0;
        block_read_time           = 0;
        block_checksum_time       = 0;
        bloom_filter_useful       = 0;
    }

    uint64_t user_key_comparison_count = 0;
    uint64_t block_cache_hit_count     = 0;
    uint64_t block_read_count          = 0;
    uint64_t block_read_byte           = 0;
    uint64_t block_read_time           = 0;
    uint64_t block_checksum_time       = 0;
    uint64_t bloom_filter_useful       = 0;
};

thread_local PerfContext perf_ctx;

void reset_perf_context() { perf_ctx.reset(); }
PerfContext& get_perf_context() { return perf_ctx; }

} // namespace nexus
