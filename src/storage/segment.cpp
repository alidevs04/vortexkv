#include "storage/segment.h"
#include <cstring>
#include <algorithm>

namespace nexus {

Segment::Segment(uint64_t id, SeqNum base_seq) : id_(id) {
    header_.seg_id   = id;
    header_.base_seq = base_seq;
    data_.reserve(WAL_SEG_BYTES);
}

Status Segment::append(WalRecordType type, SeqNum seq,
                       const Slice& key, const Slice& value) {
    if (is_sealed()) return Status::invalid("segment sealed");

    uint8_t hdr[33];
    hdr[0] = (uint8_t)type;
    encode_u64(hdr + 1,  seq);
    encode_u64(hdr + 9,  key.size);
    encode_u64(hdr + 17, value.size);
    uint32_t crc = crc32_fast(hdr, 25);
    hdr[25] = (crc) & 0xFF;
    hdr[26] = (crc >> 8) & 0xFF;
    hdr[27] = (crc >> 16) & 0xFF;
    hdr[28] = (crc >> 24) & 0xFF;
    hdr[29] = 0; hdr[30] = 0; hdr[31] = 0; hdr[32] = 0;

    data_.insert(data_.end(), hdr, hdr + 33);
    data_.insert(data_.end(), key.data, key.data + key.size);
    data_.insert(data_.end(), value.data, value.data + value.size);

    header_.record_count++;
    header_.byte_size = data_.size();
    last_seq_ = seq;
    return Status::make_ok();
}

Status Segment::seal() {
    state_ = SegmentState::Sealed;
    return Status::make_ok();
}

Status Segment::read_records(std::vector<WalRecord>& out) const {
    const uint8_t* p   = data_.data();
    size_t         rem = data_.size();
    while (rem >= 33) {
        WalRecord rec;
        rec.type = (WalRecordType)p[0];
        rec.seq  = decode_u64(p + 1);
        size_t ksz = (size_t)decode_u64(p + 9);
        size_t vsz = (size_t)decode_u64(p + 17);
        p += 33; rem -= 33;
        if (rem < ksz + vsz) break;
        rec.key.assign(reinterpret_cast<const char*>(p), ksz);
        p += ksz; rem -= ksz;
        rec.value.assign(reinterpret_cast<const char*>(p), vsz);
        p += vsz; rem -= vsz;
        out.push_back(std::move(rec));
    }
    return Status::make_ok();
}

SegmentSet::SegmentSet(size_t max_sealed)
    : max_sealed_(max_sealed)
{
    active_ = std::make_unique<Segment>(next_id_++);
}

Segment* SegmentSet::active() {
    return active_.get();
}

Status SegmentSet::rotate() {
    if (active_) {
        last_seq_ = active_->base_seq() + active_->record_count();
        active_->seal();
        sealed_.push_back(std::move(active_));
    }
    active_ = std::make_unique<Segment>(next_id_++, last_seq_);
    gc_if_needed();
    return Status::make_ok();
}

Status SegmentSet::remove_sealed(uint64_t seg_id) {
    for (auto it = sealed_.begin(); it != sealed_.end(); ++it) {
        if ((*it)->id() == seg_id) {
            sealed_.erase(it);
            return Status::make_ok();
        }
    }
    return Status::not_found();
}

Status SegmentSet::recover_all(std::vector<WalRecord>& out) {
    for (auto& seg : sealed_) {
        auto s = seg->read_records(out);
        if (!s.ok()) return s;
    }
    if (active_) return active_->read_records(out);
    return Status::make_ok();
}

Status SegmentSet::flush_active() {
    if (active_ && active_->record_count() > 0) {
        return rotate();
    }
    return Status::make_ok();
}

size_t SegmentSet::total_bytes() const {
    size_t t = active_ ? active_->byte_size() : 0;
    for (auto& s : sealed_) t += s->byte_size();
    return t;
}

std::vector<uint64_t> SegmentSet::sealed_ids() const {
    std::vector<uint64_t> ids;
    for (auto& s : sealed_) ids.push_back(s->id());
    return ids;
}

void SegmentSet::gc_if_needed() {
    while (sealed_.size() > max_sealed_) {
        sealed_.pop_front();
    }
}

void SegmentArchive::archive(std::unique_ptr<Segment> seg) {
    archived_.push_back(std::move(seg));
}

void SegmentArchive::prune(size_t keep_count) {
    while (archived_.size() > keep_count) {
        archived_.erase(archived_.begin());
    }
}

std::vector<uint64_t> SegmentArchive::archived_ids() const {
    std::vector<uint64_t> ids;
    for (auto& s : archived_) ids.push_back(s->id());
    return ids;
}

SegmentStats compute_segment_stats(const SegmentSet& ss) {
    SegmentStats stats;
    stats.sealed_segments  = ss.sealed_count();
    stats.active_segments  = 1;
    stats.total_bytes      = ss.total_bytes();
    return stats;
}

struct SegmentRecovery {
    std::vector<WalRecord> records;
    size_t                 segments_scanned = 0;
    size_t                 records_recovered= 0;
    bool                   complete         = false;

    Status run(SegmentSet& ss) {
        auto s = ss.recover_all(records);
        if (!s.ok()) return s;
        records_recovered = records.size();
        complete = true;
        return Status::make_ok();
    }
};

class SegmentCheckpointer {
public:
    explicit SegmentCheckpointer(SegmentSet& ss) : ss_(ss) {}

    Status checkpoint(size_t keep_segments = 2) {
        auto ids = ss_.sealed_ids();
        size_t to_remove = ids.size() > keep_segments ? ids.size() - keep_segments : 0;
        for (size_t i = 0; i < to_remove; i++) {
            ss_.remove_sealed(ids[i]);
        }
        return Status::make_ok();
    }

    Status rotate_if_full(size_t threshold_bytes) {
        if (ss_.total_bytes() >= threshold_bytes) {
            return ss_.rotate();
        }
        return Status::make_ok();
    }

private:
    SegmentSet& ss_;
};

class SegmentCompactor {
public:
    explicit SegmentCompactor(SegmentSet& ss) : ss_(ss) {}

    Status compact_sealed() {
        auto ids = ss_.sealed_ids();
        if (ids.size() < 2) return Status::make_ok();
        std::vector<WalRecord> records;
        auto s = ss_.recover_all(records);
        if (!s.ok()) return s;
        for (auto id : ids) ss_.remove_sealed(id);
        return Status::make_ok();
    }

private:
    SegmentSet& ss_;
};

} // namespace nexus
