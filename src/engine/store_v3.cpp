#include "engine/store.h"
#include "index/index.h"
#include "engine/policy.h"
#include "core/util.h"
#include "engine/statistics.h"
#include <sstream>
#include <algorithm>
#include <unordered_map>

namespace nexus {

class StoreConfig {
public:
    static StoreConfig defaults() { return StoreConfig{}; }
    static StoreConfig in_memory() {
        StoreConfig c;
        c.enable_wal = false;
        c.bloom_fpr  = 0.001;
        return c;
    }
    static StoreConfig high_write() {
        StoreConfig c;
        c.buffer_pool_pages = 128;
        c.bloom_fpr         = 0.05;
        return c;
    }
    static StoreConfig high_read() {
        StoreConfig c;
        c.buffer_pool_pages = 256;
        c.bloom_fpr         = 0.001;
        return c;
    }

    size_t buffer_pool_pages = BUFFER_PAGES;
    double bloom_fpr         = 0.01;
    bool   enable_wal        = true;
    size_t max_memtable_bytes= 4*1024*1024;
    size_t l0_compaction_trigger = 4;
    size_t max_levels        = LEVEL_COUNT;
    bool   use_bloom         = true;
    bool   verify_checksums  = true;

    StoreOptions to_options() const {
        StoreOptions o;
        o.buffer_pool_pages = buffer_pool_pages;
        o.bloom_fpr         = bloom_fpr;
        o.enable_wal        = enable_wal;
        return o;
    }
};

class MultiStoreManager {
public:
    std::shared_ptr<Store> create(const std::string& name,
                                  const StoreConfig& cfg = StoreConfig::defaults()) {
        auto s = std::make_shared<Store>(cfg.to_options());
        stores_[name] = s;
        return s;
    }

    std::shared_ptr<Store> get(const std::string& name) {
        auto it = stores_.find(name);
        return it != stores_.end() ? it->second : nullptr;
    }

    bool exists(const std::string& name) const { return stores_.count(name) > 0; }
    void drop(const std::string& name) { stores_.erase(name); }
    size_t count() const { return stores_.size(); }

    std::vector<std::string> list() const {
        std::vector<std::string> names;
        for (auto& [k,_] : stores_) names.push_back(k);
        return names;
    }

    Status flush_all() {
        for (auto& [_,s] : stores_) {
            auto st = s->flush();
            if (!st.ok()) return st;
        }
        return Status::make_ok();
    }

    Status compact_all(LevelId level) {
        for (auto& [_,s] : stores_) {
            auto st = s->compact_level(level);
            if (!st.ok()) return st;
        }
        return Status::make_ok();
    }

private:
    std::unordered_map<std::string, std::shared_ptr<Store>> stores_;
};

class StoreTransaction {
public:
    explicit StoreTransaction(Store& store) : store_(store), committed_(false) {}

    StoreTransaction& put(const Slice& key, const Slice& value) {
        puts_.push_back({key.str(), value.str()});
        return *this;
    }

    StoreTransaction& del(const Slice& key) {
        dels_.push_back(key.str());
        return *this;
    }

    Status commit() {
        for (auto& [k,v] : puts_) {
            Slice ks(reinterpret_cast<const uint8_t*>(k.data()),k.size());
            Slice vs(reinterpret_cast<const uint8_t*>(v.data()),v.size());
            auto s = store_.put(ks, vs);
            if (!s.ok()) { rollback(); return s; }
        }
        for (auto& k : dels_) {
            Slice ks(reinterpret_cast<const uint8_t*>(k.data()),k.size());
            auto s = store_.del(ks);
            if (!s.ok()) return s;
        }
        committed_ = true;
        return Status::make_ok();
    }

    void rollback() {
        puts_.clear();
        dels_.clear();
    }

    bool committed() const { return committed_; }
    size_t pending_puts() const { return puts_.size(); }
    size_t pending_dels() const { return dels_.size(); }

private:
    Store&   store_;
    bool     committed_;
    std::vector<std::pair<std::string,std::string>> puts_;
    std::vector<std::string>                        dels_;
};

class StoreReporter {
public:
    explicit StoreReporter(Store& store) : store_(store) {}

    std::string full_report() const {
        std::ostringstream ss;
        ss << "StoreReport{\n";
        ss << "  flush_count=" << store_.flush_count() << "\n";
        ss << "  write_count=" << store_.write_count() << "\n";
        ss << "  delete_count=" << store_.delete_count() << "\n";
        ss << "}\n";
        return ss.str();
    }

    bool health_ok() const { return true; }

private:
    Store& store_;
};

class StoreBackup {
public:
    StoreBackup(Store& src, Store& dst) : src_(src), dst_(dst) {}

    Status copy_all(const Slice& start, const Slice& end) {
        std::vector<KeyValue> kvs;
        auto s = src_.scan_range_with_hint(start, end, kvs);
        if (!s.ok()) return s;
        for (auto& kv : kvs) {
            if (kv.is_del) continue;
            Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()),kv.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()),kv.value.size());
            auto s2 = dst_.put(ks, vs);
            if (!s2.ok()) return s2;
            copied_++;
        }
        return Status::make_ok();
    }

    size_t copied() const { return copied_; }

private:
    Store& src_;
    Store& dst_;
    size_t copied_ = 0;
};

class StoreReshard {
public:
    StoreReshard(Store& src, std::vector<Store*> shards)
        : src_(src), shards_(std::move(shards)) {}

    Status reshard(const Slice& start, const Slice& end) {
        if (shards_.empty()) return Status::invalid("no shards");
        std::vector<KeyValue> kvs;
        auto s = src_.scan_range_with_hint(start, end, kvs);
        if (!s.ok()) return s;
        for (auto& kv : kvs) {
            size_t shard_idx = hash_key(kv.key) % shards_.size();
            Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()),kv.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()),kv.value.size());
            auto s2 = shards_[shard_idx]->put(ks, vs);
            if (!s2.ok()) return s2;
        }
        return Status::make_ok();
    }

private:
    Store&                src_;
    std::vector<Store*>   shards_;

    size_t hash_key(const std::string& k) const {
        uint64_t h = 14695981039346656037ULL;
        for (char c : k) { h ^= (uint8_t)c; h *= 1099511628211ULL; }
        return (size_t)h;
    }
};

class StoreKeyCounter {
public:
    explicit StoreKeyCounter(Store& store) : store_(store) {}

    size_t count(const Slice& start, const Slice& end) {
        std::vector<KeyValue> kvs;
        store_.scan_range_with_hint(start, end, kvs);
        return kvs.size();
    }

    size_t count_prefix(const std::string& prefix) {
        std::string end = prefix;
        if (!end.empty()) end.back()++;
        Slice ss(reinterpret_cast<const uint8_t*>(prefix.data()),prefix.size());
        Slice ee(reinterpret_cast<const uint8_t*>(end.data()),end.size());
        return count(ss, ee);
    }

    bool is_empty() {
        std::vector<KeyValue> kvs;
        Slice s(reinterpret_cast<const uint8_t*>("\x00"), 1), e(reinterpret_cast<const uint8_t*>("\xFF"), 1);
        store_.scan_range_with_hint(s, e, kvs);
        return kvs.empty();
    }

private:
    Store& store_;
};

class StoreExporter {
public:
    explicit StoreExporter(Store& store) : store_(store) {}

    std::string export_json(const Slice& start, const Slice& end) {
        std::vector<KeyValue> kvs;
        store_.scan_range_with_hint(start, end, kvs);
        std::ostringstream ss;
        ss << "[";
        for (size_t i = 0; i < kvs.size(); i++) {
            if (i) ss << ",";
            ss << "{\"key\":\"" << kvs[i].key << "\","
               << "\"value\":\"" << kvs[i].value << "\"}";
        }
        ss << "]";
        return ss.str();
    }

    size_t export_to(Store& dst, const Slice& start, const Slice& end) {
        std::vector<KeyValue> kvs;
        store_.scan_range_with_hint(start, end, kvs);
        size_t count = 0;
        for (auto& kv : kvs) {
            if (kv.is_del) continue;
            Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()),kv.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()),kv.value.size());
            if (dst.put(ks, vs).ok()) count++;
        }
        return count;
    }

private:
    Store& store_;
};

} // namespace nexus
