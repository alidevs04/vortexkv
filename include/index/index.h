#pragma once
#include "core/types.h"
#include "engine/compaction.h"
#include <map>
#include <string>
#include <optional>
#include <vector>

namespace nexus {

struct IndexEntry {
    std::string  min_key;
    std::string  max_key;
    LevelId      level       = 0;
    uint64_t     run_id      = 0;
    size_t       entry_count = 0;
    size_t       byte_size   = 0;
    bool         marked_del  = false;
};

class GlobalIndex {
public:
    GlobalIndex() = default;

    void   add_run(const SortedRun& run);
    void   remove_run(LevelId level, uint64_t run_id);
    bool   may_contain(const Slice& key) const;

    std::vector<IndexEntry> overlapping(const Slice& start, const Slice& end) const;
    std::vector<IndexEntry> entries_at_level(LevelId l) const;

    size_t total_runs()    const;
    size_t total_entries() const;
    size_t total_bytes()   const;

    void compact_index();
    void rebuild(const LevelManifest& m);

    std::string debug_string() const;

private:
    std::vector<IndexEntry> entries_;

    bool overlaps_range(const IndexEntry& e,
                        const Slice& start, const Slice& end) const;
};

struct IndexVersion {
    uint64_t             seq;
    std::vector<IndexEntry> snapshot;
    size_t               ref_count = 0;
};

class VersionSet {
public:
    VersionSet();

    void     apply(const IndexEntry& add);
    void     remove(LevelId level, uint64_t run_id);
    void     snapshot(IndexVersion& out) const;
    void     release(uint64_t seq);

    uint64_t current_seq() const { return current_seq_; }
    size_t   version_count() const { return versions_.size(); }

private:
    uint64_t                     current_seq_ = 0;
    std::vector<IndexVersion>    versions_;
    GlobalIndex                  current_;
};

class KeyRangeIndex {
public:
    void insert(const std::string& min_key,
                const std::string& max_key,
                uint64_t run_id,
                LevelId  level);

    void remove(uint64_t run_id);

    std::vector<uint64_t> find_overlapping(const Slice& key) const;
    std::vector<uint64_t> find_range(const Slice& start,
                                     const Slice& end) const;

    size_t size() const { return entries_.size(); }

private:
    struct Entry {
        std::string min_key, max_key;
        uint64_t    run_id;
        LevelId     level;
    };
    std::vector<Entry> entries_;
};

} // namespace nexus
