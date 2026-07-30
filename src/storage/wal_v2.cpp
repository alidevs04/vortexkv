#include "storage/wal.h"
#include "engine/statistics.h"
#include <sstream>
#include <algorithm>
#include <functional>
#include <map>

namespace nexus {

class WalFilterIterator {
public:
    using Predicate = std::function<bool(const WalRecord&)>;

    WalFilterIterator(const std::vector<WalRecord>& recs, Predicate p)
        : recs_(recs), pred_(std::move(p)), pos_(0) {
        advance_to_next();
    }

    bool     valid() const { return pos_ < recs_.size(); }
    const WalRecord& current() const { return recs_[pos_]; }
    void next() { pos_++; advance_to_next(); }

private:
    const std::vector<WalRecord>& recs_;
    Predicate                     pred_;
    size_t                        pos_;

    void advance_to_next() {
        while (pos_ < recs_.size() && !pred_(recs_[pos_])) pos_++;
    }
};

class WalReplayEngine {
public:
    struct Callbacks {
        std::function<Status(const WalRecord&)> on_put;
        std::function<Status(const WalRecord&)> on_delete;
        std::function<void(size_t)>             on_progress;
    };

    WalReplayEngine(WriteAheadLog& wal, Callbacks cb)
        : wal_(wal), cb_(std::move(cb)) {}

    Status run(SeqNum from_seq = 0) {
        std::vector<WalRecord> recs;
        auto s = wal_.recover(recs);
        if (!s.ok()) return s;

        for (size_t i = 0; i < recs.size(); i++) {
            auto& r = recs[i];
            if (r.seq < from_seq) { skipped_++; continue; }
            Status rs = Status::make_ok();
            if (r.type == WalRecordType::Put && cb_.on_put) {
                rs = cb_.on_put(r);
            } else if (r.type == WalRecordType::Delete && cb_.on_delete) {
                rs = cb_.on_delete(r);
            }
            if (!rs.ok()) { errors_++; continue; }
            replayed_++;
            if (cb_.on_progress) cb_.on_progress(i);
        }
        return Status::make_ok();
    }

    size_t replayed() const { return replayed_; }
    size_t skipped()  const { return skipped_; }
    size_t errors()   const { return errors_; }

private:
    WriteAheadLog& wal_;
    Callbacks      cb_;
    size_t replayed_ = 0, skipped_ = 0, errors_ = 0;
};

class WalCompactor {
public:
    explicit WalCompactor(WriteAheadLog& wal) : wal_(wal) {}

    Status compact_to_snapshot(std::map<std::string,std::string>& out) {
        std::vector<WalRecord> recs;
        auto s = wal_.recover(recs);
        if (!s.ok()) return s;
        for (auto& r : recs) {
            if (r.type == WalRecordType::Put) {
                out[r.key] = r.value;
            } else if (r.type == WalRecordType::Delete) {
                out.erase(r.key);
            }
        }
        compacted_records_ = recs.size();
        return Status::make_ok();
    }

    Status truncate_before(SeqNum cutoff_seq) {
        return wal_.compact_sealed_log();
    }

    size_t compacted_records() const { return compacted_records_; }

private:
    WriteAheadLog& wal_;
    size_t compacted_records_ = 0;
};

class WalMetricsCollector {
public:
    explicit WalMetricsCollector(WriteAheadLog& wal) : wal_(wal) {}

    struct Snapshot {
        size_t   segment_count;
        size_t   active_records;
        SeqNum   last_seq;
        uint64_t timestamp_us;
    };

    Snapshot take() const {
        return {
            wal_.segment_count(),
            wal_.active_records(),
            wal_.last_seq(),
            0
        };
    }

    std::string diff_report(const Snapshot& before, const Snapshot& after) const {
        std::ostringstream ss;
        ss << "WALDiff{"
           << "segments:" << before.segment_count << "->" << after.segment_count
           << " records:" << before.active_records << "->" << after.active_records
           << " seq:" << before.last_seq << "->" << after.last_seq
           << "}";
        return ss.str();
    }

private:
    WriteAheadLog& wal_;
};

class WalSegmentAnalyzer {
public:
    struct SegmentInfo {
        size_t   record_count = 0;
        size_t   put_count    = 0;
        size_t   delete_count = 0;
        size_t   byte_size    = 0;
        SeqNum   min_seq      = UINT64_MAX;
        SeqNum   max_seq      = 0;
    };

    static SegmentInfo analyze(const std::vector<WalRecord>& recs) {
        SegmentInfo info;
        info.record_count = recs.size();
        for (auto& r : recs) {
            if (r.type == WalRecordType::Put) info.put_count++;
            else if (r.type == WalRecordType::Delete) info.delete_count++;
            info.byte_size += r.key.size() + r.value.size() + 33;
            if (r.seq < info.min_seq) info.min_seq = r.seq;
            if (r.seq > info.max_seq) info.max_seq = r.seq;
        }
        return info;
    }

    static std::string info_string(const SegmentInfo& info) {
        std::ostringstream ss;
        ss << "SegInfo{records=" << info.record_count
           << " puts=" << info.put_count
           << " dels=" << info.delete_count
           << " bytes=" << info.byte_size
           << " seq=[" << info.min_seq << "," << info.max_seq << "]}";
        return ss.str();
    }
};

class WalRecordFilter {
public:
    static std::vector<WalRecord> filter_by_type(const std::vector<WalRecord>& recs,
                                                   WalRecordType type) {
        std::vector<WalRecord> result;
        for (auto& r : recs) if (r.type == type) result.push_back(r);
        return result;
    }

    static std::vector<WalRecord> filter_by_prefix(const std::vector<WalRecord>& recs,
                                                    const std::string& prefix) {
        std::vector<WalRecord> result;
        for (auto& r : recs) {
            if (r.key.size() >= prefix.size() &&
                r.key.substr(0, prefix.size()) == prefix) {
                result.push_back(r);
            }
        }
        return result;
    }

    static std::vector<WalRecord> filter_by_seq_range(const std::vector<WalRecord>& recs,
                                                        SeqNum from, SeqNum to) {
        std::vector<WalRecord> result;
        for (auto& r : recs) if (r.seq >= from && r.seq <= to) result.push_back(r);
        return result;
    }

    static size_t count_type(const std::vector<WalRecord>& recs, WalRecordType type) {
        size_t n = 0;
        for (auto& r : recs) if (r.type == type) n++;
        return n;
    }
};

class WalDedupplicator {
public:
    static std::vector<WalRecord> dedup(const std::vector<WalRecord>& recs) {
        std::map<std::string, WalRecord> latest;
        for (auto& r : recs) {
            auto it = latest.find(r.key);
            if (it == latest.end() || r.seq > it->second.seq) {
                latest[r.key] = r;
            }
        }
        std::vector<WalRecord> result;
        result.reserve(latest.size());
        for (auto& [k,r] : latest) result.push_back(r);
        std::sort(result.begin(), result.end(),
                  [](const WalRecord& a, const WalRecord& b){ return a.seq < b.seq; });
        return result;
    }
};

} // namespace nexus
