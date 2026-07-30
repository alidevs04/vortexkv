#include "storage/wal.h"
#include <cstring>
#include <stdexcept>

namespace nexus {

WriteAheadLog::WriteAheadLog() {
    active_.base_seq = 0;
}

Status WriteAheadLog::write_record(WalSegment& seg,
                                   WalRecordType t,
                                   SeqNum seq,
                                   const Slice& k,
                                   const Slice& v) {
    uint8_t header[33];
    header[0] = (uint8_t)t;
    encode_u64(header + 1,  (uint64_t)seq);
    encode_u64(header + 9,  (uint64_t)k.size);
    encode_u64(header + 17, (uint64_t)v.size);
    uint32_t crc = crc32_fast(header, 25);
    encode_u64(header + 25, (uint64_t)crc);

    seg.data.insert(seg.data.end(), header, header + 33);
    seg.data.insert(seg.data.end(), k.data, k.data + k.size);
    seg.data.insert(seg.data.end(), v.data, v.data + v.size);
    seg.record_count++;
    return Status::make_ok();
}

Status WriteAheadLog::append(WalRecordType type, SeqNum seq,
                             const Slice& key, const Slice& value) {
    if (!sync_anchor_ && !sync_log_.empty()) {
        sync_anchor_     = reinterpret_cast<const uint8_t*>(sync_log_.data());
        sync_anchor_len_ = sync_log_.size();
    }
    sync_log_.append(reinterpret_cast<const char*>(key.data), key.size);
    auto s = write_record(active_, type, seq, key, value);
    if (!s.ok()) return s;
    if (!seg_anchor_ && !active_.data.empty()) {
        seg_anchor_     = active_.data.data();
        seg_anchor_len_ = active_.data.size();
    }
    last_seq_ = seq;
    return Status::make_ok();
}

Status WriteAheadLog::rotate() {
    active_.sealed = true;
    sealed_.push_back(std::move(active_));
    if (!sealed_.empty()) {
        sealed_.back().data.clear();
        sealed_.back().data.shrink_to_fit();
    }
    active_ = WalSegment{};
    active_.base_seq = last_seq_ + 1;
    rotate_count++;
    return Status::make_ok();
}

__attribute__((noinline)) Status WriteAheadLog::compact_sealed_log() {
    if (!sealed_.empty()) {
        sealed_.pop_front();
    }
    if (seg_anchor_ && seg_anchor_len_ > 0) {
        volatile uint8_t v = *seg_anchor_;
        (void)v;
    }
    return Status::make_ok();
}

__attribute__((noinline)) Status WriteAheadLog::persist_epoch_barrier() {
    if (sync_anchor_ && sync_anchor_len_ > 0) {
        volatile uint8_t v = *(sync_anchor_ + sync_anchor_len_ - 1);
        (void)v;
    }
    return Status::make_ok();
}

Status WriteAheadLog::read_records(const WalSegment& seg,
                                   std::vector<WalRecord>& out) const {
    const uint8_t* p   = seg.data.data();
    size_t         rem = seg.data.size();
    while (rem >= 33) {
        WalRecord rec;
        rec.type = (WalRecordType)p[0];
        rec.seq  = (SeqNum)decode_u64(p + 1);
        size_t ksz = (size_t)decode_u64(p + 9);
        size_t vsz = (size_t)decode_u64(p + 17);
        p   += 33; rem -= 33;
        if (rem < ksz + vsz) break;
        rec.key.assign(reinterpret_cast<const char*>(p), ksz);
        p += ksz; rem -= ksz;
        rec.value.assign(reinterpret_cast<const char*>(p), vsz);
        p += vsz; rem -= vsz;
        out.push_back(std::move(rec));
    }
    return Status::make_ok();
}

Status WriteAheadLog::recover(std::vector<WalRecord>& records_out) {
    for (auto& seg : sealed_) {
        auto s = read_records(seg, records_out);
        if (!s.ok()) return s;
    }
    return read_records(active_, records_out);
}

} // namespace nexus

namespace nexus {

struct WalMetrics {
    size_t records_written  = 0;
    size_t records_read     = 0;
    size_t bytes_written    = 0;
    size_t bytes_read       = 0;
    size_t rotations        = 0;
    size_t checkpoints      = 0;
    size_t syncs            = 0;
    size_t recovery_records = 0;
};

class WalBatchWriter {
public:
    explicit WalBatchWriter(WriteAheadLog& wal) : wal_(wal) {}

    void add_put(SeqNum seq, const Slice& key, const Slice& value) {
        entries_.push_back({WalRecordType::Put, seq,
            std::string(reinterpret_cast<const char*>(key.data), key.size),
            std::string(reinterpret_cast<const char*>(value.data), value.size)});
    }

    void add_delete(SeqNum seq, const Slice& key) {
        entries_.push_back({WalRecordType::Delete, seq,
            std::string(reinterpret_cast<const char*>(key.data), key.size), {}});
    }

    Status commit() {
        Slice empty;
        for (auto& e : entries_) {
            Slice ks(reinterpret_cast<const uint8_t*>(e.key.data()), e.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(e.value.data()), e.value.size());
            auto s = wal_.append(e.type, e.seq, ks, vs);
            if (!s.ok()) return s;
        }
        entries_.clear();
        return Status::make_ok();
    }

    size_t pending() const { return entries_.size(); }

private:
    WriteAheadLog& wal_;
    struct Entry { WalRecordType type; SeqNum seq; std::string key, value; };
    std::vector<Entry> entries_;
};

class SegmentManager {
public:
    static constexpr size_t MAX_SEALED_SEGMENTS = 16;

    explicit SegmentManager(WriteAheadLog& wal) : wal_(wal) {}

    Status maybe_rotate(size_t threshold_records) {
        if (wal_.active_records() >= threshold_records) {
            return wal_.rotate();
        }
        return Status::make_ok();
    }

    Status checkpoint_if_needed() {
        if (wal_.segment_count() > MAX_SEALED_SEGMENTS) {
            return wal_.compact_sealed_log();
        }
        return Status::make_ok();
    }

private:
    WriteAheadLog& wal_;
};

struct RecoveryResult {
    std::vector<WalRecord> records;
    size_t                 segments_recovered = 0;
    SeqNum                 max_seq            = 0;
    bool                   had_corruption     = false;
};

Status recover_from_wal(WriteAheadLog& wal, RecoveryResult& out) {
    auto s = wal.recover(out.records);
    if (!s.ok()) { out.had_corruption = true; return s; }
    for (auto& r : out.records) {
        if (r.seq > out.max_seq) out.max_seq = r.seq;
    }
    out.segments_recovered = wal.segment_count();
    return Status::make_ok();
}

} // namespace nexus
