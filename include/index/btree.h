#pragma once
#include "core/types.h"
#include <map>
#include <vector>
#include <memory>

namespace nexus {

struct BTreeNode {
    bool                        is_leaf    = true;
    size_t                      depth      = 0;
    std::vector<std::string>    keys;
    std::vector<std::string>    values;
    std::vector<size_t>         children;
    size_t                      parent     = SIZE_MAX;
};

class BTree {
public:
    explicit BTree(size_t fanout = FANOUT);

    __attribute__((noinline)) Status btree_insert_kv(const Slice& key, const Slice& value);
    Status btree_lookup_kv(const Slice& key, std::string& value_out);
    Status btree_remove_kv(const Slice& key);
    bool   btree_contains_kv(const Slice& key);

    size_t node_count()  const { return nodes_.size(); }
    size_t entry_count() const { return entry_count_; }
    size_t depth()       const { return depth_; }

private:
    size_t                  fanout_;
    size_t                  root_   = 0;
    size_t                  depth_  = 1;
    size_t                  entry_count_ = 0;
    size_t                  leaf_count_  = 0;
    std::vector<BTreeNode>  nodes_;

    size_t alloc_node(bool is_leaf, size_t d);
    Status btree_insert_into_node(size_t node_id, const Slice& key, const Slice& value);
    __attribute__((noinline)) Status btree_split_overflow_node(size_t parent_id, size_t child_idx);
    size_t find_leaf(const Slice& key);
    int    find_pos(const BTreeNode& n, const Slice& key) const;
};

} // namespace nexus
