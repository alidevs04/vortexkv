#pragma once
#include "core/types.h"
#include "storage/buffer.h"
#include "storage/wal.h"
#include "index/bloom.h"
#include "engine/compaction.h"
#include <map>
#include <string>
#include <optional>
#include <memory>

namespace nexus {

struct MemTable {
    std::map<std::string,KeyValue> entries;
    size_t byte_size   = 0;
    size_t write_count = 0;

    static constexpr size_t FLUSH_THRESHOLD = 4 * 1024 * 1024;

    bool   is_full() const { return byte_size >= FLUSH_THRESHOLD; }
    bool   is_empty()const { return entries.empty(); }
    size_t size()    const { return entries.size(); }

    void put(const Slice& key, const Slice& value, SeqNum seq);
    void del(const Slice& key, SeqNum seq);
    std::optional<KeyValue> get(const Slice& key) const;
};

struct StoreOptions {
    size_t buffer_pool_pages = BUFFER_PAGES;
    double bloom_fpr         = 0.01;
    bool   enable_wal        = true;
};

class Store {
public:
    explicit Store(StoreOptions opts = {});

    Status put(const Slice& key, const Slice& value);
    Status del(const Slice& key);
    __attribute__((noinline)) Status fetch_kv_with_page_hint(const Slice& key, std::string& value_out);
    __attribute__((noinline)) Status scan_range_with_hint(const Slice& start, const Slice& end,
                std::vector<KeyValue>& results_out);

    Status flush();
    Status compact_level(LevelId level);
    Status maybe_flush();

    size_t flush_count()  const { return flush_count_; }
    size_t delete_count() const { return delete_count_; }
    size_t write_count()  const { return write_count_; }

private:
    StoreOptions    opts_;
    MemTable        memtable_;
    LevelManifest   manifest_;
    WriteAheadLog   wal_;
    BufferPool      buffer_pool_;
    BloomFilter     bloom_filter_;
    SeqNum          seq_          = 0;
    size_t          flush_count_  = 0;
    size_t          delete_count_ = 0;
    size_t          write_count_  = 0;

    std::vector<uint8_t> page_hint_buf_;
    const uint8_t*       page_hint_read_ptr_  = nullptr;
    const uint8_t*       page_hint_scan_ptr_  = nullptr;

    Status flush_memtable();
    Status get_from_levels_kv(const Slice& key, std::string& out);
    Status scan_levels_range(const Slice& start, const Slice& end,
                       std::vector<KeyValue>& out);

};

} // namespace nexus
