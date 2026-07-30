#pragma once
#include "core/types.h"
#include "core/util.h"
#include <map>
#include <vector>
#include <memory>
#include <atomic>

namespace nexus {

static constexpr size_t SKIPLIST_MAX_HEIGHT = 12;

struct SkipNode {
    std::string              key;
    std::string              value;
    SeqNum                   seq    = 0;
    bool                     is_del = false;
    int                      height = 1;
    std::vector<SkipNode*>   next;

    explicit SkipNode(int h) : height(h), next(h, nullptr) {}
};

class SkipList {
public:
    explicit SkipList(const Comparator* cmp = nullptr)
        : cmp_(cmp ? cmp : bytewise_comparator())
        , head_(new SkipNode(SKIPLIST_MAX_HEIGHT))
        , height_(1)
        , count_(0)
    {}

    ~SkipList() { clear_nodes(head_); }

    void put(const Slice& key, const Slice& value, SeqNum seq);
    void del(const Slice& key, SeqNum seq);
    bool get(const Slice& key, std::string& out, SeqNum snapshot) const;
    bool contains(const Slice& key) const;

    size_t count()   const { return count_; }
    int    height()  const { return height_; }

    struct Iterator {
        const SkipList* list;
        SkipNode*       node;

        explicit Iterator(const SkipList* l) : list(l), node(nullptr) {}

        bool   valid()   const { return node != nullptr; }
        Slice  key()     const { return Slice(reinterpret_cast<const uint8_t*>(node->key.data()), node->key.size()); }
        Slice  value()   const { return Slice(reinterpret_cast<const uint8_t*>(node->value.data()), node->value.size()); }
        SeqNum seq()     const { return node->seq; }
        bool   is_del()  const { return node->is_del; }

        void seek_first() { node = list->head_->next[0]; }
        void seek(const Slice& target);
        void next() { if (node) node = node->next[0]; }
    };

    Iterator new_iterator() const { return Iterator(this); }

private:
    const Comparator* cmp_;
    SkipNode*         head_;
    int               height_;
    size_t            count_;

    int  random_height();
    SkipNode* find_ge(const Slice& key, std::vector<SkipNode*>* prev) const;
    void clear_nodes(SkipNode* n);
};

class MemTable2 {
public:
    explicit MemTable2(const Options& opts, const Comparator* cmp = nullptr)
        : opts_(opts), table_(cmp)
    {}

    void put(const Slice& key, const Slice& value, SeqNum seq) {
        table_.put(key, value, seq);
        byte_size_ += key.size + value.size + 16;
        write_count_++;
    }

    void del(const Slice& key, SeqNum seq) {
        Slice empty;
        table_.del(key, seq);
        byte_size_ += key.size + 16;
        write_count_++;
    }

    bool get(const Slice& key, std::string& out, SeqNum snapshot = UINT64_MAX) const {
        return table_.get(key, out, snapshot);
    }

    bool is_full()  const { return byte_size_ >= opts_.write_buffer_size; }
    bool is_empty() const { return table_.count() == 0; }
    size_t byte_size()   const { return byte_size_; }
    size_t write_count() const { return write_count_; }

    SkipList::Iterator new_iterator() const { return table_.new_iterator(); }

    std::vector<KeyValue> to_sorted_vec() const;

private:
    Options  opts_;
    SkipList table_;
    size_t   byte_size_   = 0;
    size_t   write_count_ = 0;
};

class ImmutableMemTable {
public:
    ImmutableMemTable() = default;
    explicit ImmutableMemTable(std::unique_ptr<MemTable2> m) : mem_(std::move(m)) {}

    bool get(const Slice& key, std::string& out, SeqNum snap) const {
        if (!mem_) return false;
        return mem_->get(key, out, snap);
    }

    bool empty() const { return !mem_ || mem_->is_empty(); }
    const MemTable2* get_mem() const { return mem_.get(); }

private:
    std::unique_ptr<MemTable2> mem_;
};

struct MemTableList {
    std::unique_ptr<MemTable2>           mutable_mem;
    std::vector<ImmutableMemTable>       immutable_mems;
    size_t                               max_immutable = 2;

    bool should_flush() const {
        return immutable_mems.size() >= max_immutable;
    }

    void switch_memtable(const Options& opts, const Comparator* cmp) {
        if (mutable_mem) {
            immutable_mems.emplace_back(std::move(mutable_mem));
        }
        mutable_mem = std::make_unique<MemTable2>(opts, cmp);
    }

    bool get(const Slice& key, std::string& out, SeqNum snap) const {
        if (mutable_mem && mutable_mem->get(key, out, snap)) return true;
        for (auto it = immutable_mems.rbegin(); it != immutable_mems.rend(); ++it) {
            if (it->get(key, out, snap)) return true;
        }
        return false;
    }
};

} // namespace nexus
