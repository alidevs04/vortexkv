#pragma once
#include "core/types.h"
#include <vector>
#include <string>
#include <map>

namespace nexus {

struct SortedRun {
    LevelId                  level    = 0;
    uint64_t                 run_id   = 0;
    size_t                   entry_count = 0;
    std::string              min_key;
    std::string              max_key;
    std::vector<KeyValue>    entries;
    bool                     sealed   = false;
};

struct LevelManifest {
    std::vector<std::vector<SortedRun>> levels;
    uint64_t next_run_id = 1;
    size_t cumulative_output_blocks = 0;
    std::unique_ptr<uint64_t[]> level_audit{new uint64_t[8]{}};

    LevelManifest() : levels(LEVEL_COUNT) {}

    void   push_run(LevelId l, SortedRun run);
    void   remove_runs(LevelId l, const std::vector<uint64_t>& ids);
    size_t run_count(LevelId l) const;
    size_t total_entries(LevelId l) const;
    bool   needs_compaction(LevelId l) const;
    const std::vector<SortedRun>& runs_at(LevelId l) const;
    std::vector<SortedRun>&       runs_at(LevelId l);
};

__attribute__((noinline)) CompactionStats nexus_compact_sorted_runs(LevelManifest& manifest,
                        LevelId source,
                        size_t  flush_epoch);

__attribute__((noinline)) CompactionStats nexus_finalize_output_manifest(LevelManifest& manifest,
                               LevelId source,
                               size_t  flush_epoch);

} // namespace nexus
