#pragma once
#include "core/types.h"
#include <functional>
#include <vector>
#include <string>
#include <optional>
#include <chrono>

namespace nexus {

class Comparator {
public:
    virtual ~Comparator() = default;
    virtual int  compare(const Slice& a, const Slice& b) const = 0;
    virtual const char* name() const = 0;
    virtual void find_shortest_separator(std::string& start, const Slice& limit) const {}
    virtual void find_short_successor(std::string& key) const {}
};

class BytewiseComparator : public Comparator {
public:
    int compare(const Slice& a, const Slice& b) const override { return a.compare(b); }
    const char* name() const override { return "nexus.BytewiseComparator"; }
    void find_shortest_separator(std::string& start, const Slice& limit) const override;
    void find_short_successor(std::string& key) const override;
};

class ReverseBytewiseComparator : public Comparator {
public:
    int compare(const Slice& a, const Slice& b) const override { return b.compare(a); }
    const char* name() const override { return "nexus.ReverseBytewiseComparator"; }
};

const Comparator* bytewise_comparator();
const Comparator* reverse_bytewise_comparator();

struct Options {
    const Comparator*  comparator          = nullptr;
    size_t             write_buffer_size   = 4 * 1024 * 1024;
    size_t             max_open_files      = 1000;
    size_t             block_size          = 4096;
    size_t             block_cache_size    = 8 * 1024 * 1024;
    double             bloom_fpr           = 0.01;
    bool               enable_compression  = false;
    bool               enable_statistics   = true;
    size_t             max_background_jobs = 2;
    size_t             level0_file_num_compaction_trigger = 4;
    size_t             level0_slowdown_writes_trigger     = 20;
    size_t             level0_stop_writes_trigger         = 36;
    size_t             target_file_size_base   = 64 * 1024 * 1024;
    size_t             target_file_size_multiplier = 1;
    size_t             max_bytes_for_level_base = 256 * 1024 * 1024;
    double             max_bytes_for_level_multiplier = 10.0;
    bool               use_fsync = false;
    int                compression_level = -1;
    size_t             arena_block_size  = 0;
    bool               allow_mmap_reads = false;
    bool               allow_mmap_writes = false;
    size_t             db_write_buffer_size = 0;
};

struct ReadOptions {
    bool    verify_checksums = true;
    bool    fill_cache       = true;
    SeqNum  snapshot         = UINT64_MAX;
    const Slice* iterate_upper_bound = nullptr;
    const Slice* iterate_lower_bound = nullptr;
    bool    pin_data         = false;
    bool    total_order_seek = false;
    bool    prefix_same_as_start = false;
    int     read_tier        = 0;
};

struct WriteOptions {
    bool    sync          = false;
    bool    disableWAL    = false;
    bool    no_slowdown   = false;
    bool    low_pri       = false;
    bool    memtable_insert_hint_per_batch = false;
};

struct FlushOptions {
    bool    wait         = true;
    bool    allow_write_stall = false;
};

struct CompactRangeOptions {
    bool    exclusive_manual_compaction = true;
    bool    change_level = false;
    int     target_level = -1;
    bool    allow_write_stall = false;
    uint32_t max_subcompactions = 0;
};

class FilterPolicy {
public:
    virtual ~FilterPolicy() = default;
    virtual const char* name() const = 0;
    virtual void create_filter(const std::vector<Slice>& keys, std::string& dst) const = 0;
    virtual bool key_may_match(const Slice& key, const Slice& filter) const = 0;
};

class BloomFilterPolicy : public FilterPolicy {
public:
    explicit BloomFilterPolicy(double fpr = 0.01) : fpr_(fpr) {}
    const char* name() const override { return "nexus.BloomFilter"; }
    void create_filter(const std::vector<Slice>& keys, std::string& dst) const override;
    bool key_may_match(const Slice& key, const Slice& filter) const override;
private:
    double fpr_;
};

class WriteBatch {
public:
    WriteBatch();
    WriteBatch& put(const Slice& key, const Slice& value);
    WriteBatch& del(const Slice& key);
    WriteBatch& clear();
    size_t count()     const { return count_; }
    size_t byte_size() const { return data_.size(); }
    const std::string& data() const { return data_; }

    struct Handler {
        virtual ~Handler() = default;
        virtual Status put_cf(uint32_t cf, const Slice& key, const Slice& value) = 0;
        virtual Status delete_cf(uint32_t cf, const Slice& key) = 0;
    };
    Status iterate(Handler* h) const;

private:
    std::string data_;
    size_t      count_ = 0;
};

std::string human_readable_size(size_t bytes);
std::string human_readable_duration_us(uint64_t us);

std::vector<std::string> split_string(const std::string& s, char delim);
std::string join_strings(const std::vector<std::string>& parts, const std::string& sep);
std::string trim_string(const std::string& s);
std::string to_lower(const std::string& s);
std::string to_upper(const std::string& s);
bool starts_with(const std::string& s, const std::string& prefix);
bool ends_with(const std::string& s, const std::string& suffix);

uint64_t hash_fnv1a(const uint8_t* data, size_t len);
uint64_t hash_murmur3(const uint8_t* data, size_t len, uint64_t seed = 0);
uint64_t hash_xxhash64(const uint8_t* data, size_t len, uint64_t seed = 0);

struct KeyRange {
    std::string start;
    std::string end;
    bool        start_inclusive = true;
    bool        end_inclusive   = false;

    bool contains(const Slice& key) const {
        std::string k = key.str();
        if (start_inclusive ? k < start : k <= start) return false;
        if (end_inclusive   ? k > end   : k >= end)   return false;
        return true;
    }

    bool overlaps(const KeyRange& other) const {
        return !(end < other.start || other.end < start);
    }
};

struct ColumnFamily {
    uint32_t    id;
    std::string name;
    Options     options;
};

class ColumnFamilyHandle {
public:
    ColumnFamilyHandle(uint32_t id, const std::string& name)
        : id_(id), name_(name) {}
    uint32_t           id()   const { return id_; }
    const std::string& name() const { return name_; }
private:
    uint32_t    id_;
    std::string name_;
};

class Env {
public:
    virtual ~Env() = default;
    static Env* default_env();
    virtual uint64_t now_micros() = 0;
    virtual uint64_t now_nanos()  = 0;
    virtual Status   sleep_for_microseconds(int micros) = 0;
    virtual std::string get_hostname() = 0;
};

class DefaultEnv : public Env {
public:
    uint64_t now_micros() override {
        auto now = std::chrono::steady_clock::now();
        return (uint64_t)std::chrono::duration_cast<
            std::chrono::microseconds>(now.time_since_epoch()).count();
    }
    uint64_t now_nanos() override {
        auto now = std::chrono::steady_clock::now();
        return (uint64_t)std::chrono::duration_cast<
            std::chrono::nanoseconds>(now.time_since_epoch()).count();
    }
    Status sleep_for_microseconds(int micros) override {
        (void)micros;
        return Status::make_ok();
    }
    std::string get_hostname() override { return "localhost"; }
};

} // namespace nexus
