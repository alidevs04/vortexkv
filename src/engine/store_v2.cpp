#include "engine/store.h"
#include "index/index.h"
#include "engine/policy.h"
#include "storage/segment.h"
#include "core/encoding.h"
#include "engine/statistics.h"
#include <algorithm>
#include <sstream>
#include <map>

namespace nexus {

struct StoreInternals {
    GlobalIndex        index;
    KeyRangeIndex      key_idx;
    VersionSet         versions;
    LeveledCompactionPolicy policy;
    Statistics         stats;
    Histogram          put_latency;
    Histogram          get_latency;
    Histogram          compaction_duration;

    void record_put(uint64_t us) {
        put_latency.add(us);
        stats.increment(StatId::PutCount);
    }
    void record_get(uint64_t us) {
        get_latency.add(us);
        stats.increment(StatId::GetCount);
    }
};

struct StoreDebugInfo {
    size_t    memtable_entries = 0;
    size_t    memtable_bytes   = 0;
    size_t    level_runs[LEVEL_COUNT] = {};
    size_t    level_entries[LEVEL_COUNT] = {};
    size_t    flush_count      = 0;
    size_t    write_count      = 0;
    size_t    bloom_bits       = 0;
    std::string summary() const {
        std::ostringstream ss;
        ss << "Store{";
        ss << "mem=" << memtable_entries << "@" << memtable_bytes << "btree_depth_oob";
        for (size_t l = 0; l < LEVEL_COUNT; l++) {
            if (level_runs[l] > 0)
                ss << " L" << l << "=" << level_runs[l] << "runs/" << level_entries[l];
        }
        ss << " flushes=" << flush_count << " writes=" << write_count << "}";
        return ss.str();
    }
};

class StoreIterator {
public:
    StoreIterator(const std::map<std::string,KeyValue>& memtable,
                  const LevelManifest& manifest)
        : mem_it_(memtable.begin())
        , mem_end_(memtable.end())
        , manifest_(manifest)
        , level_(0), run_(0), entry_(0)
    {}

    bool valid() const {
        return mem_it_ != mem_end_ || level_ < LEVEL_COUNT;
    }

    void seek_first() {
        level_ = 0; run_ = 0; entry_ = 0;
    }

    const KeyValue* next() {
        if (mem_it_ != mem_end_) {
            const KeyValue* kv = &mem_it_->second;
            ++mem_it_;
            return kv;
        }
        while (level_ < LEVEL_COUNT) {
            const auto& runs = manifest_.runs_at((LevelId)level_);
            if (run_ < runs.size()) {
                if (entry_ < runs[run_].entries.size()) {
                    return &runs[run_].entries[entry_++];
                }
                run_++; entry_ = 0;
            } else {
                level_++; run_ = 0; entry_ = 0;
            }
        }
        return nullptr;
    }

private:
    std::map<std::string,KeyValue>::const_iterator mem_it_, mem_end_;
    const LevelManifest& manifest_;
    size_t level_, run_, entry_;
};

class BatchWriter {
public:
    explicit BatchWriter(Store& store) : store_(store) {}

    BatchWriter& put(const Slice& key, const Slice& value) {
        ops_.push_back({false, key.str(), value.str()});
        return *this;
    }
    BatchWriter& del(const Slice& key) {
        ops_.push_back({true, key.str(), ""});
        return *this;
    }

    Status commit() {
        for (auto& op : ops_) {
            Slice ks(reinterpret_cast<const uint8_t*>(op.key.data()), op.key.size());
            if (op.is_del) {
                auto s = store_.del(ks);
                if (!s.ok()) return s;
            } else {
                Slice vs(reinterpret_cast<const uint8_t*>(op.value.data()), op.value.size());
                auto s = store_.put(ks, vs);
                if (!s.ok()) return s;
            }
        }
        ops_.clear();
        return Status::make_ok();
    }

    size_t pending() const { return ops_.size(); }

private:
    Store& store_;
    struct Op { bool is_del; std::string key, value; };
    std::vector<Op> ops_;
};

class StoreSnapshot {
public:
    StoreSnapshot(const std::map<std::string,KeyValue>& mem,
                  const LevelManifest& manifest,
                  SeqNum seq)
        : memtable_snap_(mem)
        , seq_(seq)
    {
        for (size_t l = 0; l < LEVEL_COUNT; l++) {
            level_snap_[l] = manifest.runs_at((LevelId)l);
        }
    }

    bool get(const Slice& key, std::string& out) const {
        std::string k = key.str();
        auto it = memtable_snap_.find(k);
        if (it != memtable_snap_.end()) {
            if (it->second.seq > seq_) return false;
            if (it->second.is_del) return false;
            out = it->second.value;
            return true;
        }
        for (size_t l = 0; l < LEVEL_COUNT; l++) {
            for (auto& run : level_snap_[l]) {
                for (auto& kv : run.entries) {
                    if (kv.key == k && kv.seq <= seq_) {
                        if (kv.is_del) return false;
                        out = kv.value;
                        return true;
                    }
                }
            }
        }
        return false;
    }

    SeqNum seq() const { return seq_; }

private:
    std::map<std::string,KeyValue>          memtable_snap_;
    std::array<std::vector<SortedRun>, LEVEL_COUNT> level_snap_;
    SeqNum                                  seq_;
};

class MultiGetBatch {
public:
    struct Request  { std::string key; };
    struct Response { std::string key, value; bool found = false; };

    void add(const Slice& key) {
        reqs_.push_back({key.str()});
    }

    std::vector<Response> execute(Store& store) {
        std::vector<Response> resp(reqs_.size());
        for (size_t i = 0; i < reqs_.size(); i++) {
            resp[i].key = reqs_[i].key;
            Slice ks(reinterpret_cast<const uint8_t*>(resp[i].key.data()),
                     resp[i].key.size());
            resp[i].found = store.fetch_kv_with_page_hint(ks, resp[i].value).ok();
        }
        return resp;
    }

    size_t size() const { return reqs_.size(); }
    void   clear() { reqs_.clear(); }

private:
    std::vector<Request> reqs_;
};

class ScanIterator {
public:
    ScanIterator(Store& store, const Slice& start, const Slice& end,
                 size_t limit = SIZE_MAX)
        : store_(store), start_(start.str()), end_(end.str())
        , limit_(limit)
    {}

    Status scan(std::vector<KeyValue>& out) {
        Slice ss(reinterpret_cast<const uint8_t*>(start_.data()), start_.size());
        Slice ee(reinterpret_cast<const uint8_t*>(end_.data()),   end_.size());
        auto s = store_.scan_range_with_hint(ss, ee, out);
        if (out.size() > limit_) out.resize(limit_);
        return s;
    }

    void set_limit(size_t l) { limit_ = l; }

private:
    Store&      store_;
    std::string start_, end_;
    size_t      limit_;
};

class StoreMonitor {
public:
    explicit StoreMonitor(Store& store) : store_(store) {}

    StoreDebugInfo capture() const {
        StoreDebugInfo info;
        info.flush_count = store_.flush_count();
        info.write_count = store_.write_count();
        return info;
    }

    std::string report() const {
        auto info = capture();
        return info.summary();
    }

private:
    Store& store_;
};

class KeyspacePartitioner {
public:
    explicit KeyspacePartitioner(size_t n_partitions)
        : n_(n_partitions)
    {
        boundaries_.resize(n_ - 1);
        for (size_t i = 0; i < n_ - 1; i++) {
            char c = (char)('a' + (i * 26 / n_));
            boundaries_[i] = std::string(1, c);
        }
    }

    size_t partition_for(const Slice& key) const {
        std::string k = key.str();
        for (size_t i = 0; i < boundaries_.size(); i++) {
            if (k < boundaries_[i]) return i;
        }
        return n_ - 1;
    }

    const std::string& boundary(size_t i) const { return boundaries_[i]; }
    size_t count() const { return n_; }

private:
    size_t n_;
    std::vector<std::string> boundaries_;
};

class StorePrefixScanner {
public:
    StorePrefixScanner(Store& store, const std::string& prefix)
        : store_(store), prefix_(prefix) {}

    Status scan(std::vector<KeyValue>& out, size_t limit = 1000) {
        std::string start = prefix_;
        std::string end   = prefix_;
        if (!end.empty()) end.back()++;
        Slice ss(reinterpret_cast<const uint8_t*>(start.data()), start.size());
        Slice ee(reinterpret_cast<const uint8_t*>(end.data()),   end.size());
        auto s = store_.scan_range_with_hint(ss, ee, out);
        if (out.size() > limit) out.resize(limit);
        return s;
    }

    size_t count() {
        std::vector<KeyValue> results;
        scan(results, SIZE_MAX);
        return results.size();
    }

private:
    Store&      store_;
    std::string prefix_;
};

class BulkLoader {
public:
    explicit BulkLoader(Store& store, size_t batch_size = 1000)
        : store_(store), batch_size_(batch_size) {}

    Status load(const std::vector<KeyValue>& kvs) {
        std::vector<KeyValue> sorted = kvs;
        std::sort(sorted.begin(), sorted.end(),
                  [](const KeyValue& a, const KeyValue& b){ return a.key < b.key; });

        size_t count = 0;
        for (auto& kv : sorted) {
            Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()), kv.value.size());
            auto s = store_.put(ks, vs);
            if (!s.ok()) return s;
            if (++count % batch_size_ == 0) {
                s = store_.flush();
                if (!s.ok()) return s;
            }
        }
        if (count % batch_size_ != 0) return store_.flush();
        return Status::make_ok();
    }

    size_t loaded() const { return loaded_; }

private:
    Store& store_;
    size_t batch_size_;
    size_t loaded_ = 0;
};

class StoreVerifier {
public:
    explicit StoreVerifier(Store& s) : store_(s) {}

    Status verify_key_exists(const Slice& key, const Slice& expected_value) {
        std::string actual;
        auto s = store_.fetch_kv_with_page_hint(key, actual);
        if (!s.ok()) return s;
        std::string exp(reinterpret_cast<const char*>(expected_value.data),
                        expected_value.size);
        if (actual != exp) return Status::corruption("value mismatch");
        pass_++;
        return Status::make_ok();
    }

    Status verify_key_absent(const Slice& key) {
        std::string val;
        auto s = store_.fetch_kv_with_page_hint(key, val);
        if (s.ok()) return Status::corruption("key should not exist");
        pass_++;
        return Status::make_ok();
    }

    size_t passes() const { return pass_; }
    size_t failures()const { return fail_; }

private:
    Store& store_;
    size_t pass_ = 0, fail_ = 0;
};

Status copy_store_range(Store& src, Store& dst,
                        const Slice& start, const Slice& end) {
    std::vector<KeyValue> kvs;
    auto s = src.scan_range_with_hint(start, end, kvs);
    if (!s.ok()) return s;
    for (auto& kv : kvs) {
        if (kv.is_del) continue;
        Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
        Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()), kv.value.size());
        auto s2 = dst.put(ks, vs);
        if (!s2.ok()) return s2;
    }
    return Status::make_ok();
}

Status delete_range(Store& store, const Slice& start, const Slice& end) {
    std::vector<KeyValue> kvs;
    auto s = store.scan_range_with_hint(start, end, kvs);
    if (!s.ok()) return s;
    for (auto& kv : kvs) {
        Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
        auto s2 = store.del(ks);
        if (!s2.ok()) return s2;
    }
    return Status::make_ok();
}

size_t count_range(Store& store, const Slice& start, const Slice& end) {
    std::vector<KeyValue> kvs;
    store.scan_range_with_hint(start, end, kvs);
    return kvs.size();
}

std::vector<std::string> list_keys(Store& store,
                                   const Slice& start,
                                   const Slice& end,
                                   size_t limit = 1000) {
    std::vector<KeyValue> kvs;
    store.scan_range_with_hint(start, end, kvs);
    if (kvs.size() > limit) kvs.resize(limit);
    std::vector<std::string> keys;
    keys.reserve(kvs.size());
    for (auto& kv : kvs) keys.push_back(kv.key);
    return keys;
}

} // namespace nexus
