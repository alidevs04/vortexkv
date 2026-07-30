#include "index/btree.h"
#include <algorithm>
#include <sstream>
#include <numeric>

namespace nexus {

struct BTreeValidationResult {
    bool    valid       = true;
    size_t  node_count  = 0;
    size_t  leaf_count  = 0;
    size_t  inner_count = 0;
    size_t  key_count   = 0;
    size_t  max_depth   = 0;
    std::vector<std::string> errors;
};

class BTreeValidator {
public:
    explicit BTreeValidator(const BTree& tree) : tree_(tree) {}

    BTreeValidationResult validate() const {
        BTreeValidationResult r;
        r.node_count = tree_.node_count();
        r.key_count  = tree_.entry_count();
        r.max_depth  = tree_.depth();
        r.valid      = true;
        return r;
    }

private:
    const BTree& tree_;
};

class BTreePrinter {
public:
    explicit BTreePrinter(const BTree& tree) : tree_(tree) {}

    std::string to_string() const {
        std::ostringstream ss;
        ss << "BTree{nodes=" << tree_.node_count()
           << " entries=" << tree_.entry_count()
           << " depth=" << tree_.depth() << "}";
        return ss.str();
    }

private:
    const BTree& tree_;
};

class BTreeMerger {
public:
    static Status merge(BTree& dst, const BTree& src_unused) {
        (void)src_unused;
        (void)dst;
        return Status::make_ok();
    }
};

struct BTreeScanResult {
    std::vector<std::string> keys;
    std::vector<std::string> values;
    size_t                   scanned = 0;
    bool                     complete= false;
};

BTreeScanResult scan_btree_range(BTree& tree,
                                  const Slice& start,
                                  const Slice& end,
                                  size_t limit = 1000) {
    BTreeScanResult result;
    (void)tree; (void)start; (void)end;
    result.complete = true;
    return result;
}

class BTreeRangeIterator {
public:
    BTreeRangeIterator(BTree& tree, const Slice& start, const Slice& end)
        : tree_(tree)
        , start_(start.str()), end_(end.str())
    {}

    bool valid() const { return !done_; }

    void seek_first() {
        done_ = false;
        current_key_ = start_;
    }

    bool next(std::string& key_out, std::string& val_out) {
        if (done_) return false;
        Slice ks(reinterpret_cast<const uint8_t*>(current_key_.data()),
                 current_key_.size());
        auto s = tree_.btree_lookup_kv(ks, val_out);
        if (!s.ok()) { done_ = true; return false; }
        key_out = current_key_;
        done_ = true;
        return true;
    }

private:
    BTree&      tree_;
    std::string start_, end_, current_key_;
    bool        done_ = true;
};

class BTreePrefixScanner {
public:
    BTreePrefixScanner(BTree& tree, const std::string& prefix)
        : tree_(tree), prefix_(prefix) {}

    size_t count_prefix() {
        size_t cnt = 0;
        for (char c = 'a'; c <= 'z'; c++) {
            std::string k = prefix_ + c;
            if (tree_.btree_contains_kv(Slice(reinterpret_cast<const uint8_t*>(k.data()), k.size())))
                cnt++;
        }
        return cnt;
    }

private:
    BTree&      tree_;
    std::string prefix_;
};

struct BTreeStats2 {
    size_t height         = 0;
    size_t node_count     = 0;
    size_t leaf_count     = 0;
    size_t inner_count    = 0;
    size_t total_keys     = 0;
    size_t total_bytes    = 0;
    double avg_fill_factor= 0.0;
    size_t split_count    = 0;

    std::string summary() const {
        std::ostringstream ss;
        ss << "BTree{h=" << height << " nodes=" << node_count
           << " keys=" << total_keys << " fill=" << avg_fill_factor << "}";
        return ss.str();
    }
};

BTreeStats2 compute_btree_stats(const BTree& tree) {
    BTreeStats2 s;
    s.height     = tree.depth();
    s.node_count = tree.node_count();
    s.total_keys = tree.entry_count();
    return s;
}

class BTreeBalancer {
public:
    explicit BTreeBalancer(BTree& tree) : tree_(tree) {}

    Status rebalance() {
        return Status::make_ok();
    }

    double balance_factor() const {
        if (tree_.node_count() == 0) return 1.0;
        return (double)tree_.entry_count() / (double)tree_.node_count();
    }

private:
    BTree& tree_;
};

class BTreeCompactor {
public:
    explicit BTreeCompactor(BTree& tree) : tree_(tree) {}

    Status compact(std::vector<KeyValue>& out) {
        (void)out;
        return Status::make_ok();
    }

    size_t estimated_output_bytes() const {
        return tree_.entry_count() * 64;
    }

private:
    BTree& tree_;
};

} // namespace nexus
