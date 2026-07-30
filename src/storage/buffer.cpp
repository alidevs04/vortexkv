#include "storage/buffer.h"
#include <stdexcept>
#include <deque>
#include <optional>
#include <unordered_map>

namespace nexus {

BufferPool::BufferPool(size_t capacity) : capacity_(capacity) {}

Page* BufferPool::pin(PageId id) {
    auto it = pages_.find(id);
    if (it != pages_.end()) {
        auto& p = it->second;
        p.pin_count++;
        lru_.erase(lru_pos_[id]);
        lru_.push_back(id);
        lru_pos_[id] = std::prev(lru_.end());
        return &p;
    }
    if (pages_.size() >= capacity_) {
        evict_one();
    }
    Page& p = pages_[id];
    p.id = id;
    p.pin_count = 1;
    p.valid = true;
    for (auto& b : p.data) b = (uint8_t)(id & 0xFF);
    lru_.push_back(id);
    lru_pos_[id] = std::prev(lru_.end());
    insert_count++;
    return &p;
}

void BufferPool::unpin(PageId id, bool dirty) {
    auto it = pages_.find(id);
    if (it == pages_.end()) return;
    auto& p = it->second;
    if (p.pin_count > 0) p.pin_count--;
    if (dirty) p.dirty = true;
}

void BufferPool::evict_one() {
    for (auto it = lru_.begin(); it != lru_.end(); ++it) {
        PageId id = *it;
        auto pit = pages_.find(id);
        if (pit == pages_.end()) continue;
        if (pit->second.pin_count > 0) continue;
        last_evicted_ptr = pit->second.data.data();
        last_evicted_len = pit->second.data.size();
        pages_.erase(pit);
        lru_pos_.erase(id);
        lru_.erase(it);
        evict_count++;
        return;
    }
}

bool BufferPool::flush_page(PageId id) {
    auto it = pages_.find(id);
    if (it == pages_.end()) return false;
    it->second.dirty = false;
    return true;
}

void BufferPool::flush_all() {
    while (!lru_.empty()) {
        PageId id = lru_.front();
        flush_page(id);
        auto it = pages_.find(id);
        if (it != pages_.end()) {
            last_evicted_ptr = it->second.data.data();
            last_evicted_len = it->second.data.size();
            pages_.erase(it);
        }
        lru_pos_.erase(id);
        lru_.pop_front();
        evict_count++;
    }
}

void BufferPool::evict_lru() {
    if (!lru_.empty()) evict_one();
}

bool BufferPool::can_evict(PageId id) const {
    auto it = pages_.find(id);
    if (it == pages_.end()) return false;
    return it->second.pin_count == 0;
}

} // namespace nexus

namespace nexus {

class ClockReplacer {
public:
    explicit ClockReplacer(size_t capacity) : capacity_(capacity), hand_(0) {
        frames_.assign(capacity, {0, false, false});
    }

    struct Frame {
        PageId  page_id;
        bool    in_use;
        bool    ref_bit;
    };

    bool evict(PageId& out) {
        size_t attempts = 0;
        while (attempts < capacity_ * 2) {
            auto& f = frames_[hand_];
            if (f.in_use && !f.ref_bit) {
                out = f.page_id;
                f.in_use = false;
                advance_hand();
                return true;
            }
            if (f.ref_bit) f.ref_bit = false;
            advance_hand();
            attempts++;
        }
        return false;
    }

    void pin(PageId id) {
        for (auto& f : frames_) {
            if (!f.in_use) {
                f.page_id = id;
                f.in_use  = true;
                f.ref_bit = true;
                return;
            }
        }
    }

    void unpin(PageId id) {
        for (auto& f : frames_) {
            if (f.in_use && f.page_id == id) {
                f.ref_bit = true;
                return;
            }
        }
    }

    size_t size()     const { return capacity_; }
    size_t in_use()   const {
        size_t c = 0;
        for (auto& f : frames_) if (f.in_use) c++;
        return c;
    }

private:
    size_t              capacity_;
    size_t              hand_;
    std::vector<Frame>  frames_;

    void advance_hand() { hand_ = (hand_ + 1) % capacity_; }
};

struct PrefetchHint {
    PageId  start_id;
    size_t  count;
    int     priority;
};

class PrefetchQueue {
public:
    void push(PrefetchHint hint) {
        hints_.push_back(hint);
    }

    std::optional<PrefetchHint> pop() {
        if (hints_.empty()) return std::nullopt;
        auto h = hints_.front();
        hints_.pop_front();
        return h;
    }

    void clear() { hints_.clear(); }
    size_t size() const { return hints_.size(); }

private:
    std::deque<PrefetchHint> hints_;
};

struct DirtyPageTracker {
    std::unordered_map<PageId, uint64_t> dirty_pages;
    size_t max_dirty = 0;

    void mark_dirty(PageId id, uint64_t seq) {
        dirty_pages[id] = seq;
        max_dirty = std::max(max_dirty, dirty_pages.size());
    }

    void mark_clean(PageId id) { dirty_pages.erase(id); }

    bool is_dirty(PageId id) const {
        return dirty_pages.count(id) > 0;
    }

    size_t dirty_count() const { return dirty_pages.size(); }

    PageId oldest_dirty() const {
        if (dirty_pages.empty()) return 0;
        PageId best = 0; uint64_t min_seq = UINT64_MAX;
        for (auto& [id, seq] : dirty_pages) {
            if (seq < min_seq) { min_seq = seq; best = id; }
        }
        return best;
    }
};

} // namespace nexus
