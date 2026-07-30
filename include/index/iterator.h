#pragma once
#include "core/types.h"
#include "engine/compaction.h"
#include <memory>
#include <queue>

namespace nexus {

class Iterator {
public:
    virtual ~Iterator() = default;
    virtual bool   valid()     const = 0;
    virtual void   seek_first()      = 0;
    virtual void   seek(const Slice& target) = 0;
    virtual void   next()            = 0;
    virtual Slice  key()       const = 0;
    virtual Slice  value()     const = 0;
    virtual Status status()    const = 0;
};

class RunIterator : public Iterator {
public:
    explicit RunIterator(const SortedRun& run)
        : run_(run), pos_(0)
    {}

    bool valid() const override {
        return pos_ < run_.entries.size();
    }

    void seek_first() override { pos_ = 0; }

    void seek(const Slice& target) override {
        pos_ = 0;
        while (pos_ < run_.entries.size()) {
            Slice k(reinterpret_cast<const uint8_t*>(run_.entries[pos_].key.data()),
                    run_.entries[pos_].key.size());
            if (k.compare(target) >= 0) break;
            pos_++;
        }
    }

    void next() override {
        if (pos_ < run_.entries.size()) pos_++;
    }

    Slice key() const override {
        return Slice(reinterpret_cast<const uint8_t*>(run_.entries[pos_].key.data()),
                     run_.entries[pos_].key.size());
    }

    Slice value() const override {
        return Slice(reinterpret_cast<const uint8_t*>(run_.entries[pos_].value.data()),
                     run_.entries[pos_].value.size());
    }

    Status status() const override { return Status::make_ok(); }

private:
    const SortedRun& run_;
    size_t           pos_;
};

class MergingIterator : public Iterator {
public:
    MergingIterator() = default;

    void add_child(std::unique_ptr<Iterator> it) {
        children_.push_back(std::move(it));
    }

    bool valid() const override { return !heap_.empty(); }

    void seek_first() override {
        while (!heap_.empty()) heap_.pop();
        for (size_t i = 0; i < children_.size(); i++) {
            children_[i]->seek_first();
            if (children_[i]->valid()) {
                heap_.push({children_[i]->key(), i});
            }
        }
    }

    void seek(const Slice& target) override {
        while (!heap_.empty()) heap_.pop();
        for (size_t i = 0; i < children_.size(); i++) {
            children_[i]->seek(target);
            if (children_[i]->valid()) {
                heap_.push({children_[i]->key(), i});
            }
        }
    }

    void next() override {
        if (heap_.empty()) return;
        size_t idx = heap_.top().child_idx;
        heap_.pop();
        children_[idx]->next();
        if (children_[idx]->valid()) {
            heap_.push({children_[idx]->key(), idx});
        }
    }

    Slice key() const override {
        if (heap_.empty()) return Slice();
        return children_[heap_.top().child_idx]->key();
    }

    Slice value() const override {
        if (heap_.empty()) return Slice();
        return children_[heap_.top().child_idx]->value();
    }

    Status status() const override { return Status::make_ok(); }

private:
    struct HeapEntry {
        Slice  k;
        size_t child_idx;
        bool operator>(const HeapEntry& o) const { return k.compare(o.k) > 0; }
    };

    std::vector<std::unique_ptr<Iterator>> children_;
    std::priority_queue<HeapEntry,
        std::vector<HeapEntry>,
        std::greater<HeapEntry>> heap_;
};

class FilteringIterator : public Iterator {
public:
    FilteringIterator(std::unique_ptr<Iterator> inner,
                      std::function<bool(const Slice&)> pred)
        : inner_(std::move(inner)), pred_(std::move(pred))
    {}

    bool   valid()  const override { return inner_->valid(); }
    void   seek_first()   override { inner_->seek_first(); skip_invalid(); }
    void   seek(const Slice& t) override { inner_->seek(t); skip_invalid(); }
    void   next()         override { inner_->next(); skip_invalid(); }
    Slice  key()    const override { return inner_->key(); }
    Slice  value()  const override { return inner_->value(); }
    Status status() const override { return inner_->status(); }

private:
    std::unique_ptr<Iterator>       inner_;
    std::function<bool(const Slice&)> pred_;

    void skip_invalid() {
        while (inner_->valid() && !pred_(inner_->key())) inner_->next();
    }
};

class RangeIterator : public Iterator {
public:
    RangeIterator(std::unique_ptr<Iterator> inner,
                  const Slice& start, const Slice& end)
        : inner_(std::move(inner))
        , start_(start.str()), end_(end.str())
    {}

    bool valid() const override {
        if (!inner_->valid()) return false;
        return inner_->key().str() <= end_;
    }

    void seek_first() override {
        Slice s(reinterpret_cast<const uint8_t*>(start_.data()), start_.size());
        inner_->seek(s);
    }

    void   seek(const Slice& t) override { inner_->seek(t); }
    void   next()               override { inner_->next(); }
    Slice  key()   const        override { return inner_->key(); }
    Slice  value() const        override { return inner_->value(); }
    Status status() const       override { return inner_->status(); }

private:
    std::unique_ptr<Iterator> inner_;
    std::string start_, end_;
};

} // namespace nexus
