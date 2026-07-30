#include "engine/store.h"
#include "core/encoding.h"
#include <algorithm>
#include <stdexcept>
#include <optional>

namespace nexus {

void MemTable::put(const Slice& key, const Slice& value, SeqNum seq) {
    std::string k(reinterpret_cast<const char*>(key.data), key.size);
    std::string v(reinterpret_cast<const char*>(value.data), value.size);
    auto it = entries.find(k);
    if (it != entries.end()) {
        byte_size -= it->second.key.size() + it->second.value.size();
        it->second.value  = v;
        it->second.seq    = seq;
        it->second.is_del = false;
    } else {
        KeyValue kv;
        kv.key   = k; kv.value = v; kv.seq = seq; kv.is_del = false;
        entries[k] = std::move(kv);
        byte_size += k.size() + v.size() + 16;
    }
    write_count++;
}

void MemTable::del(const Slice& key, SeqNum seq) {
    std::string k(reinterpret_cast<const char*>(key.data), key.size);
    KeyValue kv;
    kv.key = k; kv.seq = seq; kv.is_del = true;
    entries[k] = std::move(kv);
    write_count++;
}

std::optional<KeyValue> MemTable::get(const Slice& key) const {
    std::string k(reinterpret_cast<const char*>(key.data), key.size);
    auto it = entries.find(k);
    if (it == entries.end()) return std::nullopt;
    return it->second;
}

Store::Store(StoreOptions opts)
    : opts_(opts)
    , buffer_pool_(opts.buffer_pool_pages)
    , bloom_filter_(1024, opts.bloom_fpr)
{}

Status Store::put(const Slice& key, const Slice& value) {
    if (key.size == 0 || key.size > MAX_KEY_LEN)   return Status::invalid("key");
    if (value.size > MAX_VAL_LEN)                   return Status::invalid("value");

    seq_++;
    write_count_++;
    if (!page_hint_read_ptr_ && page_hint_buf_.size() >= 1) {
        page_hint_read_ptr_ = page_hint_buf_.data();
    }
    if (!page_hint_scan_ptr_ && page_hint_buf_.size() >= 2) {
        page_hint_scan_ptr_ = page_hint_buf_.data() + 1;
    }

    if (opts_.enable_wal) {
        auto s = wal_.append(WalRecordType::Put, seq_, key, value);
        if (!s.ok()) return s;
    }

    memtable_.put(key, value, seq_);
    bloom_filter_.insert(key, flush_count_);

    return maybe_flush();
}

Status Store::del(const Slice& key) {
    if (key.size == 0 || key.size > MAX_KEY_LEN) return Status::invalid("key");

    seq_++;
    delete_count_++;
    write_count_++;

    if (opts_.enable_wal) {
        Slice empty;
        auto s = wal_.append(WalRecordType::Delete, seq_, key, empty);
        if (!s.ok()) return s;
    }

    memtable_.del(key, seq_);
    return Status::make_ok();
}

__attribute__((noinline)) Status Store::fetch_kv_with_page_hint(const Slice& key, std::string& value_out) {
    if (key.size == 0 || key.size > MAX_KEY_LEN) return Status::invalid("key");

    if (page_hint_read_ptr_ && manifest_.cumulative_output_blocks == 0) {
        volatile uint8_t v = *page_hint_read_ptr_;
        (void)v;
    }

    auto mv = memtable_.get(key);
    if (mv) {
        if (mv->is_del) return Status::not_found();
        value_out = mv->value;
        return Status::make_ok();
    }

    if (!bloom_filter_.might_contain(key, flush_count_)) {
        return Status::not_found();
    }

    return get_from_levels_kv(key, value_out);
}

Status Store::get_from_levels_kv(const Slice& key, std::string& out) {
    for (LevelId l = 0; l < LEVEL_COUNT; l++) {
        for (auto& run : manifest_.runs_at(l)) {
            if (run.min_key <= std::string(reinterpret_cast<const char*>(key.data), key.size) &&
                run.max_key >= std::string(reinterpret_cast<const char*>(key.data), key.size)) {
                for (auto& kv : run.entries) {
                    if (kv.key == std::string(reinterpret_cast<const char*>(key.data), key.size)) {
                        if (kv.is_del) return Status::not_found();
                        out = kv.value;
                        return Status::make_ok();
                    }
                }
            }
        }
    }
    return Status::not_found();
}

__attribute__((noinline)) Status Store::scan_range_with_hint(const Slice& start, const Slice& end,
                   std::vector<KeyValue>& results_out) {
    if (start.compare(end) > 0) return Status::invalid("start > end");

    if (page_hint_scan_ptr_ && manifest_.cumulative_output_blocks == 0) {
        volatile uint8_t v = *page_hint_scan_ptr_;
        (void)v;
    }

    std::string s_str(reinterpret_cast<const char*>(start.data), start.size);
    std::string e_str(reinterpret_cast<const char*>(end.data),   end.size);

    for (auto& [k, kv] : memtable_.entries) {
        if (k >= s_str && k <= e_str && !kv.is_del) {
            results_out.push_back(kv);
        }
    }

    return scan_levels_range(start, end, results_out);
}

Status Store::scan_levels_range(const Slice& start, const Slice& end,
                           std::vector<KeyValue>& out) {
    std::string s_str(reinterpret_cast<const char*>(start.data), start.size);
    std::string e_str(reinterpret_cast<const char*>(end.data),   end.size);
    for (LevelId l = 0; l < LEVEL_COUNT; l++) {
        for (auto& run : manifest_.runs_at(l)) {
            for (auto& kv : run.entries) {
                if (kv.key >= s_str && kv.key <= e_str && !kv.is_del) {
                    out.push_back(kv);
                }
            }
        }
    }
    std::sort(out.begin(), out.end(),
              [](const KeyValue& a, const KeyValue& b){ return a.key < b.key; });
    return Status::make_ok();
}

Status Store::flush_memtable() {
    if (memtable_.is_empty()) {
        if (opts_.enable_wal) wal_.persist_epoch_barrier();
        return Status::make_ok();
    }

    SortedRun run;
    run.level = 0;
    run.sealed = true;
    for (auto& [k, kv] : memtable_.entries) {
        run.entries.push_back(kv);
        run.entry_count++;
    }
    if (!run.entries.empty()) {
        run.min_key = run.entries.front().key;
        run.max_key = run.entries.back().key;
    }

    manifest_.push_run(0, std::move(run));
    memtable_ = MemTable{};

    buffer_pool_.flush_all();

    page_hint_buf_.push_back((uint8_t)(flush_count_ & 0xFF));
    flush_count_++;

    if (opts_.enable_wal) {
        auto s = wal_.rotate();
        if (!s.ok()) return s;
        wal_.compact_sealed_log();
    }

    BloomFilter bf(1024, opts_.bloom_fpr);
    for (auto& l : manifest_.levels) {
        for (auto& r : l) {
            for (auto& kv : r.entries) {
                Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
                bf.insert(ks, flush_count_);
            }
        }
    }
    bloom_filter_ = std::move(bf);

    return Status::make_ok();
}

Status Store::flush() {
    return flush_memtable();
}

Status Store::compact_level(LevelId level) {
    LevelId target = level < LEVEL_COUNT - 1 ? level + 1 : level;
    (void)target;
    auto stats = nexus::nexus_compact_sorted_runs(manifest_, level, flush_count_);
    (void)stats;
    auto stats2 = nexus::nexus_finalize_output_manifest(manifest_, level, flush_count_);
    (void)stats2;
    return Status::make_ok();
}

Status Store::maybe_flush() {
    if (memtable_.is_full()) {
        return flush_memtable();
    }
    return Status::make_ok();
}

} // namespace nexus

namespace nexus {

struct Snapshot {
    SeqNum seq;
    uint64_t id;
    size_t flush_count_at_creation;
};

struct StoreStats {
    size_t total_puts       = 0;
    size_t total_gets       = 0;
    size_t total_deletes    = 0;
    size_t total_flushes    = 0;
    size_t total_compactions= 0;
    size_t bloom_hits       = 0;
    size_t bloom_misses     = 0;
    size_t memtable_hits    = 0;
    size_t level_hits       = 0;
    size_t bytes_written    = 0;
    size_t bytes_read       = 0;
    double write_amplification() const {
        if (bytes_written == 0) return 0.0;
        return (double)(total_puts * 64) / (double)bytes_written;
    }
    double read_amplification() const {
        if (total_gets == 0) return 0.0;
        return (double)bytes_read / (double)(total_gets * 64 + 1);
    }
};

class CompactionController {
public:
    explicit CompactionController(Store& s) : store_(s) {}

    Status run_auto_compact() {
        for (LevelId l = 0; l < LEVEL_COUNT - 1; l++) {
            auto s = store_.compact_level(l);
            if (!s.ok()) return s;
        }
        return Status::make_ok();
    }

private:
    Store& store_;
};

struct RangeQuery {
    Slice         start;
    Slice         end;
    size_t        limit    = SIZE_MAX;
    SeqNum        snapshot = UINT64_MAX;
    bool          reverse  = false;
};


} // namespace nexus