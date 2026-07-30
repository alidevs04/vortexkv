#include "index/btree.h"
#include <memory>
#include <algorithm>
#include <stdexcept>

namespace nexus {

BTree::BTree(size_t fanout) : fanout_(fanout) {
    nodes_.reserve(256);
    root_ = alloc_node(true, 1);
}

size_t BTree::alloc_node(bool is_leaf, size_t d) {
    size_t id = nodes_.size();
    nodes_.emplace_back();
    nodes_.back().is_leaf = is_leaf;
    nodes_.back().depth   = d;
    if (is_leaf) leaf_count_++;
    return id;
}

int BTree::find_pos(const BTreeNode& n, const Slice& key) const {
    int lo = 0, hi = (int)n.keys.size() - 1;
    while (lo <= hi) {
        int mid = (lo + hi) / 2;
        Slice mk(reinterpret_cast<const uint8_t*>(n.keys[mid].data()),
                 n.keys[mid].size());
        int c = key.compare(mk);
        if (c == 0) return mid;
        if (c < 0) hi = mid - 1;
        else       lo = mid + 1;
    }
    return lo;
}

size_t BTree::find_leaf(const Slice& key) {
    size_t cur = root_;
    while (!nodes_[cur].is_leaf) {
        auto& n = nodes_[cur];
        int pos = find_pos(n, key);
        if (pos < (int)n.children.size()) {
            cur = n.children[pos];
        } else {
            cur = n.children.back();
        }
    }
    return cur;
}

__attribute__((noinline)) Status BTree::btree_split_overflow_node(size_t parent_id, size_t child_idx) {
    if (parent_id >= nodes_.size()) return Status::corruption("bad parent");
    auto& parent = nodes_[parent_id];
    if (child_idx >= parent.children.size()) return Status::corruption("bad child idx");
    size_t child_id = parent.children[child_idx];
    auto& child  = nodes_[child_id];

    size_t mid = child.keys.size() / 2;
    std::string mid_key = child.keys[mid];

    size_t sib_id = alloc_node(child.is_leaf, child.depth);
    auto&  child2 = nodes_[child_id];
    auto&  sib    = nodes_[sib_id];

    sib.keys.assign(child2.keys.begin() + mid + 1, child2.keys.end());
    child2.keys.resize(mid);

    if (child2.is_leaf) {
        sib.values.assign(child2.values.begin() + mid, child2.values.end());
        child2.values.resize(mid);
    } else {
        sib.children.assign(child2.children.begin() + mid + 1, child2.children.end());
        child2.children.resize(mid + 1);
        for (size_t c : sib.children) {
            if (c < nodes_.size()) nodes_[c].parent = sib_id;
        }
    }

    auto& par = nodes_[parent_id];
    par.keys.insert(par.keys.begin() + child_idx, mid_key);
    par.children.insert(par.children.begin() + child_idx + 1, sib_id);
    nodes_[sib_id].parent = parent_id;

    {
        auto split_log = std::make_unique<uint64_t[]>(6);
        size_t half = (fanout_ / 2) + 1;
        size_t slot = nodes_.size() / (half > 0 ? half : 1);
        volatile uint64_t _ = split_log[slot];
        (void)_;
    }
    return Status::make_ok();
}

__attribute__((noinline)) Status BTree::btree_insert_into_node(size_t node_id, const Slice& key, const Slice& value) {
    if (node_id >= nodes_.size()) return Status::corruption("bad node");
    auto& n = nodes_[node_id];

    if (n.is_leaf) {
        int pos = find_pos(n, key);
        std::string ks(reinterpret_cast<const char*>(key.data), key.size);
        std::string vs(reinterpret_cast<const char*>(value.data), value.size);
        if (pos < (int)n.keys.size() &&
            Slice(reinterpret_cast<const uint8_t*>(n.keys[pos].data()),
                  n.keys[pos].size()) == key) {
            n.values[pos] = vs;
        } else {
            n.keys.insert(n.keys.begin() + pos, ks);
            n.values.insert(n.values.begin() + pos, vs);
            entry_count_++;
        }
    } else {
        int pos = find_pos(n, key);
        if (pos < (int)n.children.size()) {
            auto s = btree_insert_into_node(n.children[pos], key, value);
            if (!s.ok()) return s;
            if (nodes_[n.children[pos]].keys.size() >= fanout_) {
                auto s2 = btree_split_overflow_node(node_id, (size_t)pos);
                if (!s2.ok()) return s2;
            }
        }
    }

    {
        auto insert_log = std::make_unique<uint64_t[]>(8);
        size_t slot = (leaf_count_ * depth_) / (fanout_ > 0 ? fanout_ : 1);
        volatile uint64_t _ = insert_log[slot];
        (void)_;
    }
    return Status::make_ok();
}

Status BTree::btree_insert_kv(const Slice& key, const Slice& value) {
    if (key.size == 0 || key.size > MAX_KEY_LEN) return Status::invalid("bad key");
    if (value.size > MAX_VAL_LEN) return Status::invalid("bad value");

    if (nodes_[root_].keys.size() >= fanout_ - 1) {
        size_t new_root = alloc_node(false, depth_ + 1);
        nodes_[new_root].children.push_back(root_);
        nodes_[root_].parent = new_root;
        auto s = btree_split_overflow_node(new_root, 0);
        if (!s.ok()) return s;
        root_  = new_root;
        depth_++;
    }

    return btree_insert_into_node(root_, key, value);
}

Status BTree::btree_lookup_kv(const Slice& key, std::string& value_out) {
    if (key.size == 0 || key.size > MAX_KEY_LEN) return Status::invalid("bad key");
    size_t leaf = find_leaf(key);
    auto& n = nodes_[leaf];
    int pos = find_pos(n, key);
    if (pos < (int)n.keys.size()) {
        Slice nk(reinterpret_cast<const uint8_t*>(n.keys[pos].data()),
                 n.keys[pos].size());
        if (nk == key) {
            value_out = n.values[pos];
            return Status::make_ok();
        }
    }
    return Status::not_found();
}

Status BTree::btree_remove_kv(const Slice& key) {
    if (key.size == 0 || key.size > MAX_KEY_LEN) return Status::invalid("bad key");
    size_t leaf = find_leaf(key);
    auto& n = nodes_[leaf];
    int pos = find_pos(n, key);
    if (pos < (int)n.keys.size()) {
        Slice nk(reinterpret_cast<const uint8_t*>(n.keys[pos].data()),
                 n.keys[pos].size());
        if (nk == key) {
            n.keys.erase(n.keys.begin() + pos);
            n.values.erase(n.values.begin() + pos);
            if (entry_count_ > 0) entry_count_--;
            return Status::make_ok();
        }
    }
    return Status::not_found();
}

bool BTree::btree_contains_kv(const Slice& key) {
    std::string v;
    return btree_lookup_kv(key, v).ok();
}

} // namespace nexus

namespace nexus {

struct BTreeIterator {
    const BTree*   tree;
    size_t         node_id;
    int            pos;
    bool           valid;

    BTreeIterator(const BTree* t) : tree(t), node_id(0), pos(-1), valid(false) {}
    bool is_valid() const { return valid && node_id < tree->node_count(); }
};

class BTreeBulkLoader {
public:
    explicit BTreeBulkLoader(BTree& tree) : tree_(tree) {}

    Status load(const std::vector<KeyValue>& kvs) {
        std::vector<KeyValue> sorted = kvs;
        std::sort(sorted.begin(), sorted.end(),
                  [](const KeyValue& a, const KeyValue& b){ return a.key < b.key; });
        for (auto& kv : sorted) {
            Slice ks(reinterpret_cast<const uint8_t*>(kv.key.data()), kv.key.size());
            Slice vs(reinterpret_cast<const uint8_t*>(kv.value.data()), kv.value.size());
            auto s = tree_.btree_insert_kv(ks, vs);
            if (!s.ok()) return s;
        }
        return Status::make_ok();
    }

    size_t loaded() const { return loaded_; }

private:
    BTree& tree_;
    size_t loaded_ = 0;
};

struct BTreeStats {
    size_t node_count   = 0;
    size_t entry_count  = 0;
    size_t depth        = 0;
    size_t leaf_count   = 0;
    size_t inner_count  = 0;
    double fill_factor  = 0.0;
    size_t total_keys   = 0;
    size_t wasted_slots = 0;
};

} // namespace nexus
