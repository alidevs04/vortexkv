#include "index/memtable2.h"
#include <random>
#include <algorithm>

namespace nexus {

thread_local std::mt19937 g_rng{std::random_device{}()};

int SkipList::random_height() {
    int h = 1;
    while (h < SKIPLIST_MAX_HEIGHT && (g_rng() & 1)) h++;
    return h;
}

void SkipList::clear_nodes(SkipNode* n) {
    if (!n) return;
    SkipNode* cur = n->next[0];
    while (cur) {
        SkipNode* next = cur->next[0];
        delete cur;
        cur = next;
    }
    delete n;
}

SkipNode* SkipList::find_ge(const Slice& key, std::vector<SkipNode*>* prev) const {
    SkipNode* cur = head_;
    for (int level = height_ - 1; level >= 0; level--) {
        while (cur->next[level]) {
            SkipNode* nxt = cur->next[level];
            Slice nk(reinterpret_cast<const uint8_t*>(nxt->key.data()), nxt->key.size());
            if (cmp_->compare(nk, key) < 0) {
                cur = nxt;
            } else {
                break;
            }
        }
        if (prev) (*prev)[level] = cur;
    }
    return cur->next[0];
}

void SkipList::put(const Slice& key, const Slice& value, SeqNum seq) {
    std::vector<SkipNode*> prev(SKIPLIST_MAX_HEIGHT, head_);
    SkipNode* existing = find_ge(key, &prev);

    if (existing) {
        Slice ek(reinterpret_cast<const uint8_t*>(existing->key.data()), existing->key.size());
        if (cmp_->compare(ek, key) == 0) {
            existing->value  = value.str();
            existing->seq    = seq;
            existing->is_del = false;
            return;
        }
    }

    int h = random_height();
    if (h > height_) {
        for (int i = height_; i < h; i++) prev[i] = head_;
        height_ = h;
    }

    auto* node = new SkipNode(h);
    node->key   = key.str();
    node->value = value.str();
    node->seq   = seq;

    for (int i = 0; i < h; i++) {
        node->next[i]   = prev[i]->next[i];
        prev[i]->next[i] = node;
    }
    count_++;
}

void SkipList::del(const Slice& key, SeqNum seq) {
    std::vector<SkipNode*> prev(SKIPLIST_MAX_HEIGHT, head_);
    SkipNode* existing = find_ge(key, &prev);

    if (existing) {
        Slice ek(reinterpret_cast<const uint8_t*>(existing->key.data()), existing->key.size());
        if (cmp_->compare(ek, key) == 0) {
            existing->is_del = true;
            existing->seq    = seq;
            return;
        }
    }

    int h = 1;
    auto* node = new SkipNode(h);
    node->key    = key.str();
    node->is_del = true;
    node->seq    = seq;

    for (int i = 0; i < h; i++) {
        node->next[i]    = prev[i]->next[i];
        prev[i]->next[i] = node;
    }
    count_++;
}

bool SkipList::get(const Slice& key, std::string& out, SeqNum snapshot) const {
    SkipNode* n = find_ge(key, nullptr);
    if (!n) return false;
    Slice nk(reinterpret_cast<const uint8_t*>(n->key.data()), n->key.size());
    if (cmp_->compare(nk, key) != 0) return false;
    if (n->seq > snapshot) return false;
    if (n->is_del) return false;
    out = n->value;
    return true;
}

bool SkipList::contains(const Slice& key) const {
    std::string v;
    return get(key, v, UINT64_MAX);
}

void SkipList::Iterator::seek(const Slice& target) {
    node = list->find_ge(target, nullptr);
}

std::vector<KeyValue> MemTable2::to_sorted_vec() const {
    std::vector<KeyValue> result;
    auto it = table_.new_iterator();
    for (it.seek_first(); it.valid(); it.next()) {
        KeyValue kv;
        kv.key    = it.key().str();
        kv.value  = it.value().str();
        kv.seq    = it.seq();
        kv.is_del = it.is_del();
        result.push_back(std::move(kv));
    }
    return result;
}

} // namespace nexus
