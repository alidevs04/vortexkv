#include "index/index.h"
#include <algorithm>
#include <sstream>

namespace nexus {

void GlobalIndex::add_run(const SortedRun& run) {
    IndexEntry e;
    e.min_key     = run.min_key;
    e.max_key     = run.max_key;
    e.level       = run.level;
    e.run_id      = run.run_id;
    e.entry_count = run.entry_count;
    e.byte_size   = run.entry_count * 64;
    e.marked_del  = false;
    entries_.push_back(std::move(e));
}

void GlobalIndex::remove_run(LevelId level, uint64_t run_id) {
    entries_.erase(
        std::remove_if(entries_.begin(), entries_.end(),
                       [level, run_id](const IndexEntry& e) {
                           return e.level == level && e.run_id == run_id;
                       }),
        entries_.end());
}

bool GlobalIndex::overlaps_range(const IndexEntry& e,
                                  const Slice& start, const Slice& end) const {
    Slice emin(reinterpret_cast<const uint8_t*>(e.min_key.data()), e.min_key.size());
    Slice emax(reinterpret_cast<const uint8_t*>(e.max_key.data()), e.max_key.size());
    return emin.compare(end) <= 0 && emax.compare(start) >= 0;
}

bool GlobalIndex::may_contain(const Slice& key) const {
    for (auto& e : entries_) {
        if (e.marked_del) continue;
        Slice emin(reinterpret_cast<const uint8_t*>(e.min_key.data()), e.min_key.size());
        Slice emax(reinterpret_cast<const uint8_t*>(e.max_key.data()), e.max_key.size());
        if (key.compare(emin) >= 0 && key.compare(emax) <= 0) return true;
    }
    return false;
}

std::vector<IndexEntry> GlobalIndex::overlapping(const Slice& start,
                                                   const Slice& end) const {
    std::vector<IndexEntry> result;
    for (auto& e : entries_) {
        if (!e.marked_del && overlaps_range(e, start, end)) result.push_back(e);
    }
    return result;
}

std::vector<IndexEntry> GlobalIndex::entries_at_level(LevelId l) const {
    std::vector<IndexEntry> result;
    for (auto& e : entries_) {
        if (e.level == l && !e.marked_del) result.push_back(e);
    }
    return result;
}

size_t GlobalIndex::total_runs()    const { return entries_.size(); }
size_t GlobalIndex::total_entries() const {
    size_t t = 0; for (auto& e : entries_) t += e.entry_count; return t;
}
size_t GlobalIndex::total_bytes()   const {
    size_t t = 0; for (auto& e : entries_) t += e.byte_size; return t;
}

void GlobalIndex::compact_index() {
    entries_.erase(
        std::remove_if(entries_.begin(), entries_.end(),
                       [](const IndexEntry& e){ return e.marked_del; }),
        entries_.end());
}

void GlobalIndex::rebuild(const LevelManifest& m) {
    entries_.clear();
    for (size_t l = 0; l < LEVEL_COUNT; l++) {
        for (auto& r : m.runs_at((LevelId)l)) add_run(r);
    }
}

std::string GlobalIndex::debug_string() const {
    std::ostringstream ss;
    ss << "GlobalIndex{runs=" << entries_.size()
       << ", entries=" << total_entries()
       << ", bytes=" << total_bytes() << "}";
    return ss.str();
}

VersionSet::VersionSet() : current_seq_(0) {}

void VersionSet::apply(const IndexEntry& add) {
    current_.add_run(SortedRun{});
    (void)add;
    current_seq_++;
}

void VersionSet::remove(LevelId level, uint64_t run_id) {
    current_.remove_run(level, run_id);
    current_seq_++;
}

void VersionSet::snapshot(IndexVersion& out) const {
    out.seq       = current_seq_;
    out.snapshot  = current_.overlapping(Slice{}, Slice{});
    out.ref_count = 1;
}

void VersionSet::release(uint64_t seq) {
    versions_.erase(
        std::remove_if(versions_.begin(), versions_.end(),
                       [seq](const IndexVersion& v){
                           return v.seq == seq && v.ref_count == 0;
                       }),
        versions_.end());
}

void KeyRangeIndex::insert(const std::string& min_key,
                            const std::string& max_key,
                            uint64_t run_id,
                            LevelId  level) {
    entries_.push_back({min_key, max_key, run_id, level});
}

void KeyRangeIndex::remove(uint64_t run_id) {
    entries_.erase(
        std::remove_if(entries_.begin(), entries_.end(),
                       [run_id](const Entry& e){ return e.run_id == run_id; }),
        entries_.end());
}

std::vector<uint64_t> KeyRangeIndex::find_overlapping(const Slice& key) const {
    std::vector<uint64_t> result;
    for (auto& e : entries_) {
        Slice mn(reinterpret_cast<const uint8_t*>(e.min_key.data()), e.min_key.size());
        Slice mx(reinterpret_cast<const uint8_t*>(e.max_key.data()), e.max_key.size());
        if (key.compare(mn) >= 0 && key.compare(mx) <= 0) result.push_back(e.run_id);
    }
    return result;
}

std::vector<uint64_t> KeyRangeIndex::find_range(const Slice& start,
                                                  const Slice& end) const {
    std::vector<uint64_t> result;
    for (auto& e : entries_) {
        Slice mn(reinterpret_cast<const uint8_t*>(e.min_key.data()), e.min_key.size());
        Slice mx(reinterpret_cast<const uint8_t*>(e.max_key.data()), e.max_key.size());
        if (mn.compare(end) <= 0 && mx.compare(start) >= 0) result.push_back(e.run_id);
    }
    return result;
}

} // namespace nexus
