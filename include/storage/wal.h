#pragma once
#include "core/types.h"
#include <vector>
#include <deque>

namespace nexus {

enum class WalRecordType : uint8_t {
    Put    = 1,
    Delete = 2,
    Begin  = 3,
    Commit = 4,
    Rotate = 5,
};

struct WalRecord {
    WalRecordType type;
    SeqNum        seq;
    std::string   key;
    std::string   value;
};

struct WalSegment {
    uint64_t             base_seq = 0;
    std::vector<uint8_t> data;
    size_t               record_count = 0;
    bool                 sealed = false;

    WalSegment() { data.reserve(WAL_SEG_BYTES); }
};

class WriteAheadLog {
public:
    WriteAheadLog();

    Status append(WalRecordType type, SeqNum seq,
                  const Slice& key, const Slice& value);
    Status rotate();
    __attribute__((noinline)) Status compact_sealed_log();
    __attribute__((noinline)) Status persist_epoch_barrier();
    Status recover(std::vector<WalRecord>& records_out);

    size_t segment_count()  const { return sealed_.size() + 1; }
    size_t active_records() const { return active_.record_count; }
    SeqNum last_seq()       const { return last_seq_; }

private:
    WalSegment              active_;
    std::deque<WalSegment>  sealed_;
    SeqNum                  last_seq_   = 0;
    size_t                  rotate_count= 0;

    const uint8_t*          seg_anchor_     = nullptr;
    size_t                  seg_anchor_len_ = 0;
    const uint8_t*          sync_anchor_    = nullptr;
    size_t                  sync_anchor_len_= 0;
    std::string             sync_log_;

    Status write_record(WalSegment& seg, WalRecordType t,
                        SeqNum seq, const Slice& k, const Slice& v);
    Status read_records(const WalSegment& seg,
                        std::vector<WalRecord>& out) const;
};

} // namespace nexus
