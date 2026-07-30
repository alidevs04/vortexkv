#include "storage/buffer.h"
#include "engine/statistics.h"
#include <sstream>
#include <numeric>
#include <algorithm>

namespace nexus {

class WriteThroughBuffer {
public:
    explicit WriteThroughBuffer(size_t capacity) : inner_(capacity) {}

    Page* pin_for_read(PageId id) { return inner_.pin(id); }
    Page* pin_for_write(PageId id) {
        auto* p = inner_.pin(id);
        if (p) p->dirty = true;
        return p;
    }
    void unpin(PageId id, bool dirty = false) { inner_.unpin(id, dirty); }
    void flush() { inner_.flush_all(); }
    size_t capacity() const { return inner_.capacity(); }
    size_t in_use()   const { return inner_.in_use(); }

private:
    BufferPool inner_;
};

class InstrumentedBuffer {
public:
    explicit InstrumentedBuffer(size_t cap) : pool_(cap) {}

    Page* pin(PageId id) {
        auto* p = pool_.pin(id);
        if (p) pins_++; else pin_failures_++;
        return p;
    }
    void unpin(PageId id, bool dirty = false) {
        pool_.unpin(id, dirty);
        if (dirty) dirty_unpins_++;
    }
    void flush_all() { pool_.flush_all(); flushes_++; }

    size_t pins()         const { return pins_; }
    size_t pin_failures() const { return pin_failures_; }
    size_t dirty_unpins() const { return dirty_unpins_; }
    size_t flushes()      const { return flushes_; }
    double pin_hit_rate() const {
        size_t total = pins_ + pin_failures_;
        return total ? (double)pins_ / total : 0.0;
    }

    std::string report() const {
        std::ostringstream ss;
        ss << "Buffer{cap=" << pool_.capacity()
           << " in_use=" << pool_.in_use()
           << " pins=" << pins_
           << " flushes=" << flushes_
           << " hit_rate=" << pin_hit_rate() << "}";
        return ss.str();
    }

private:
    BufferPool pool_;
    size_t pins_         = 0;
    size_t pin_failures_ = 0;
    size_t dirty_unpins_ = 0;
    size_t flushes_      = 0;
};

struct BufferPoolStats {
    size_t   capacity      = 0;
    size_t   in_use        = 0;
    size_t   pins          = 0;
    size_t   evictions     = 0;
    size_t   dirty_pages   = 0;
    double   utilization   = 0.0;
    double   eviction_rate = 0.0;

    std::string summary() const {
        std::ostringstream ss;
        ss << "BufferPool{cap=" << capacity
           << " in_use=" << in_use
           << " pins=" << pins
           << " evictions=" << evictions
           << " util=" << utilization << "}";
        return ss.str();
    }
};

BufferPoolStats capture_buffer_stats(const BufferPool& pool) {
    BufferPoolStats s;
    s.capacity   = pool.capacity();
    s.in_use     = pool.in_use();
    s.pins       = pool.insert_count;
    s.evictions  = pool.evict_count;
    s.utilization= pool.capacity() > 0 ? (double)pool.in_use() / pool.capacity() : 0.0;
    return s;
}

class SequentialPageReader {
public:
    SequentialPageReader(BufferPool& pool, PageId start, size_t count)
        : pool_(pool), current_(start), end_(start + count) {}

    Page* next() {
        if (current_ >= end_) return nullptr;
        return pool_.pin(current_++);
    }

    void done(bool dirty = false) {
        if (current_ > 0) pool_.unpin(current_ - 1, dirty);
    }

    size_t remaining() const { return end_ - current_; }

private:
    BufferPool& pool_;
    PageId      current_, end_;
};

class RandomPageReader {
public:
    explicit RandomPageReader(BufferPool& pool) : pool_(pool) {}

    Page* read(PageId id) {
        reads_++;
        return pool_.pin(id);
    }

    void  release(PageId id, bool dirty = false) {
        pool_.unpin(id, dirty);
    }

    size_t reads() const { return reads_; }

private:
    BufferPool& pool_;
    size_t      reads_ = 0;
};

class PagePrefetcher {
public:
    PagePrefetcher(BufferPool& pool, size_t window = 4)
        : pool_(pool), window_(window) {}

    void prefetch(PageId start) {
        for (size_t i = 0; i < window_; i++) {
            PageId id = start + (PageId)i;
            auto* p = pool_.pin(id);
            if (p) {
                prefetched_.push_back(id);
                pool_.unpin(id, false);
            }
        }
        prefetch_count_++;
    }

    void discard_prefetch() {
        for (auto id : prefetched_) pool_.unpin(id, false);
        prefetched_.clear();
    }

    size_t prefetch_count() const { return prefetch_count_; }

private:
    BufferPool&          pool_;
    size_t               window_;
    std::vector<PageId>  prefetched_;
    size_t               prefetch_count_ = 0;
};

class DirtyPageFlusher {
public:
    explicit DirtyPageFlusher(BufferPool& pool) : pool_(pool) {}

    Status flush_all() {
        pool_.flush_all();
        flushes_++;
        return Status::make_ok();
    }

    Status flush_one(PageId id) {
        pool_.flush_page(id);
        return Status::make_ok();
    }

    size_t flushes() const { return flushes_; }

private:
    BufferPool& pool_;
    size_t      flushes_ = 0;
};

} // namespace nexus
