#pragma once
#include "core/types.h"
#include "storage/wal.h"
#include <vector>
#include <deque>
#include <string>
#include <optional>
#include <memory>

namespace nexus {

enum class SegmentState : uint8_t {
    Active   = 0,
    Sealed   = 1,
    Flushing = 2,
    Compacting = 3,
    Stale    = 4,
};

struct SegmentHeader {
    uint64_t magic       = 0x4E455849535345FULL;
    uint64_t version     = 1;
    uint64_t seg_id      = 0;
    uint64_t base_seq    = 0;
    uint64_t record_count= 0;
    uint64_t byte_size   = 0;
    uint32_t crc_header  = 0;
    uint32_t flags       = 0;
};

struct SegmentFooter {
    uint64_t seg_id      = 0;
    uint64_t record_count= 0;
    uint64_t byte_size   = 0;
    uint32_t crc_data    = 0;
    uint32_t magic_end   = 0xDEADBEEFu;
};

class Segment {
public:
    explicit Segment(uint64_t id, SeqNum base_seq = 0);

    Status append(WalRecordType type, SeqNum seq,
                  const Slice& key, const Slice& value);
    Status seal();
    Status read_records(std::vector<WalRecord>& out) const;

    uint64_t      id()          const { return id_; }
    SeqNum        base_seq()    const { return header_.base_seq; }
    size_t        record_count()const { return header_.record_count; }
    size_t        byte_size()   const { return data_.size(); }
    SegmentState  state()       const { return state_; }
    bool          is_sealed()   const { return state_ != SegmentState::Active; }

    const uint8_t* raw_data()   const { return data_.data(); }
    size_t         raw_size()   const { return data_.size(); }

private:
    uint64_t              id_;
    SegmentHeader         header_;
    SegmentState          state_ = SegmentState::Active;
    std::vector<uint8_t>  data_;
    SeqNum                last_seq_ = 0;
};

class SegmentSet {
public:
    explicit SegmentSet(size_t max_sealed = 16);

    Segment*  active();
    Status    rotate();
    Status    remove_sealed(uint64_t seg_id);
    Status    recover_all(std::vector<WalRecord>& out);
    Status    flush_active();

    size_t    sealed_count() const { return sealed_.size(); }
    size_t    total_bytes()  const;
    uint64_t  next_id()      const { return next_id_; }
    SeqNum    last_seq()     const { return last_seq_; }

    std::vector<uint64_t> sealed_ids() const;

private:
    size_t                        max_sealed_;
    uint64_t                      next_id_ = 1;
    SeqNum                        last_seq_= 0;
    std::unique_ptr<Segment>      active_;
    std::deque<std::unique_ptr<Segment>> sealed_;

    void gc_if_needed();
};

class SegmentArchive {
public:
    void   archive(std::unique_ptr<Segment> seg);
    size_t size()  const { return archived_.size(); }
    void   prune(size_t keep_count);
    std::vector<uint64_t> archived_ids() const;

private:
    std::vector<std::unique_ptr<Segment>> archived_;
};

struct SegmentStats {
    size_t   active_segments   = 0;
    size_t   sealed_segments   = 0;
    size_t   archived_segments = 0;
    size_t   total_records     = 0;
    size_t   total_bytes       = 0;
    uint64_t oldest_seq        = 0;
    uint64_t newest_seq        = 0;
};

SegmentStats compute_segment_stats(const SegmentSet& ss);

} // namespace nexus

namespace nexus {

struct SegmentGCPolicy {
    size_t   min_segments_to_keep = 2;
    size_t   max_sealed_segments  = 16;
    uint64_t max_segment_age_us   = 3600ULL * 1000000;
    size_t   min_gc_bytes         = 64 * 1024;

    bool should_gc(size_t sealed_count, size_t total_bytes) const {
        return sealed_count > max_sealed_segments ||
               (sealed_count > min_segments_to_keep && total_bytes > min_gc_bytes);
    }

    size_t segments_to_remove(size_t sealed_count) const {
        if (sealed_count <= min_segments_to_keep) return 0;
        return sealed_count - min_segments_to_keep;
    }
};

} // namespace nexus
