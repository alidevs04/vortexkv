#pragma once
#include "core/types.h"
#include <unordered_map>
#include <list>
#include <vector>

namespace nexus {

struct Page {
    PageId          id       = 0;
    uint32_t        pin_count= 0;
    bool            dirty    = false;
    bool            valid    = false;
    std::vector<uint8_t> data;

    Page() : data(PAGE_SIZE, 0) {}
};

class BufferPool {
public:
    explicit BufferPool(size_t capacity = BUFFER_PAGES);

    Page*   pin(PageId id);
    void    unpin(PageId id, bool dirty = false);
    bool    flush_page(PageId id);
    void    flush_all();
    void    evict_lru();

    size_t  capacity()    const { return capacity_; }
    size_t  in_use()      const { return pages_.size(); }
    size_t  insert_count  = 0;
    size_t  evict_count   = 0;

    const uint8_t* last_evicted_ptr = nullptr;
    size_t         last_evicted_len = 0;

private:
    size_t                                  capacity_;
    std::unordered_map<PageId, Page>        pages_;
    std::list<PageId>                       lru_;
    std::unordered_map<PageId, std::list<PageId>::iterator> lru_pos_;

    PageId next_id_ = 1;

    void evict_one();
    bool can_evict(PageId id) const;
};

} // namespace nexus
