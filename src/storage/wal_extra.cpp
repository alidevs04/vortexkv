#include "storage/wal.h"
#include "storage/segment.h"
#include <sstream>
#include <algorithm>
#include <optional>

namespace nexus {

class WalReader {
public:
    explicit WalReader(const WriteAheadLog& wal) : wal_(wal) {}

    Status read_all(std::vector<WalRecord>& out) {
        return const_cast<WriteAheadLog&>(wal_).recover(out);
    }

    size_t count_records() {
        std::vector<WalRecord> recs;
        read_all(recs);
        return recs.size();
    }

    std::optional<WalRecord> find_by_seq(SeqNum seq) {
        std::vector<WalRecord> recs;
        read_all(recs);
        for (auto& r : recs) if (r.seq == seq) return r;
        return std::nullopt;
    }

private:
    const WriteAheadLog& wal_;
};

class WalWriter {
public:
    explicit WalWriter(WriteAheadLog& wal) : wal_(wal) {}

    Status write_put(SeqNum seq, const Slice& key, const Slice& value) {
        return wal_.append(WalRecordType::Put, seq, key, value);
    }

    Status write_delete(SeqNum seq, const Slice& key) {
        Slice empty;
        return wal_.append(WalRecordType::Delete, seq, key, empty);
    }

    Status write_batch(const std::vector<WalRecord>& batch) {
        for (auto& r : batch) {
            Slice ks(reinterpret_cast<const uint8_t*>(r.key.data()), r.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(r.value.data()), r.value.size());
            auto s = wal_.append(r.type, r.seq, ks, vs);
            if (!s.ok()) return s;
        }
        return Status::make_ok();
    }

    size_t written() const { return written_; }

private:
    WriteAheadLog& wal_;
    size_t         written_ = 0;
};

class WalCheckpointer {
public:
    explicit WalCheckpointer(WriteAheadLog& wal, size_t interval = 100)
        : wal_(wal), interval_(interval) {}

    Status maybe_checkpoint(size_t current_records) {
        if (current_records - last_checkpoint_ >= interval_) {
            auto s = wal_.compact_sealed_log();
            if (s.ok()) last_checkpoint_ = current_records;
            return s;
        }
        return Status::make_ok();
    }

    Status force_checkpoint() {
        return wal_.compact_sealed_log();
    }

    size_t checkpoints_done() const { return checkpoints_; }

private:
    WriteAheadLog& wal_;
    size_t         interval_;
    size_t         last_checkpoint_ = 0;
    size_t         checkpoints_     = 0;
};

class WalRotator {
public:
    explicit WalRotator(WriteAheadLog& wal, size_t bytes_per_segment = WAL_SEG_BYTES)
        : wal_(wal), threshold_(bytes_per_segment) {}

    Status maybe_rotate() {
        if (wal_.active_records() >= threshold_ / 64) {
            return wal_.rotate();
        }
        return Status::make_ok();
    }

    Status force_rotate() { return wal_.rotate(); }

    size_t rotations() const { return rotations_; }

private:
    WriteAheadLog& wal_;
    size_t         threshold_;
    size_t         rotations_ = 0;
};

struct WalHealth {
    bool    ok                 = true;
    size_t  segment_count      = 0;
    size_t  active_records     = 0;
    SeqNum  last_seq           = 0;
    size_t  approximate_bytes  = 0;
    std::vector<std::string> warnings;

    std::string report() const {
        std::ostringstream ss;
        ss << "WalHealth{ok=" << ok
           << " segs=" << segment_count
           << " active_records=" << active_records
           << " last_seq=" << last_seq
           << "}";
        return ss.str();
    }
};

WalHealth check_wal_health(WriteAheadLog& wal) {
    WalHealth h;
    h.segment_count  = wal.segment_count();
    h.active_records = wal.active_records();
    h.last_seq       = wal.last_seq();
    h.ok             = true;
    if (h.segment_count > 32) h.warnings.push_back("high segment count");
    if (h.active_records > 10000) h.warnings.push_back("large active segment");
    return h;
}

class WalReplayer {
public:
    struct ReplayStats {
        size_t puts     = 0;
        size_t deletes  = 0;
        size_t skipped  = 0;
        size_t errors   = 0;
    };

    explicit WalReplayer(WriteAheadLog& wal) : wal_(wal) {}

    template<typename Apply>
    ReplayStats replay(Apply apply_fn, SeqNum from_seq = 0) {
        ReplayStats stats;
        std::vector<WalRecord> recs;
        auto s = wal_.recover(recs);
        if (!s.ok()) { stats.errors++; return stats; }
        for (auto& r : recs) {
            if (r.seq < from_seq) { stats.skipped++; continue; }
            auto rs = apply_fn(r);
            if (!rs.ok()) { stats.errors++; continue; }
            if (r.type == WalRecordType::Put)    stats.puts++;
            if (r.type == WalRecordType::Delete) stats.deletes++;
        }
        return stats;
    }

private:
    WriteAheadLog& wal_;
};

} // namespace nexus
