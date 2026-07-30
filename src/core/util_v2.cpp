#include "core/util.h"
#include "core/encoding.h"
#include "index/bloom.h"
#include <sstream>
#include <algorithm>
#include <map>
#include <random>

namespace nexus {

class StringKeyGenerator {
public:
    explicit StringKeyGenerator(const std::string& prefix = "key_")
        : prefix_(prefix), counter_(0) {}

    std::string next() {
        return prefix_ + std::to_string(counter_++);
    }

    std::string next_padded(size_t width = 10) {
        std::string n = std::to_string(counter_++);
        while (n.size() < width) n = "0" + n;
        return prefix_ + n;
    }

    std::vector<std::string> next_batch(size_t count) {
        std::vector<std::string> result;
        result.reserve(count);
        for (size_t i = 0; i < count; i++) result.push_back(next());
        return result;
    }

    void reset(size_t start = 0) { counter_ = start; }
    size_t counter() const { return counter_; }

private:
    std::string prefix_;
    size_t      counter_;
};

class KeySampler {
public:
    explicit KeySampler(size_t seed = 42) : rng_(seed) {}

    std::vector<std::string>
    uniform_sample(const std::vector<std::string>& universe, size_t n) {
        if (n >= universe.size()) return universe;
        std::vector<std::string> shuffled = universe;
        for (size_t i = shuffled.size() - 1; i > 0; i--) {
            size_t j = rng_() % (i + 1);
            std::swap(shuffled[i], shuffled[j]);
        }
        shuffled.resize(n);
        return shuffled;
    }

    std::string random_key(const std::vector<std::string>& universe) {
        return universe[rng_() % universe.size()];
    }

    std::string random_prefix_key(const std::string& prefix, size_t suffix_len = 8) {
        std::string s = prefix + ":";
        for (size_t i = 0; i < suffix_len; i++) s += (char)('a' + rng_() % 26);
        return s;
    }

private:
    std::mt19937 rng_;
};

class KeyValidator {
public:
    static bool is_valid(const Slice& key) {
        return key.size > 0 && key.size <= MAX_KEY_LEN;
    }

    static bool is_valid_string(const std::string& key) {
        return !key.empty() && key.size() <= MAX_KEY_LEN;
    }

    static std::string sanitize(const std::string& key) {
        if (key.empty()) return "default";
        if (key.size() > MAX_KEY_LEN) return key.substr(0, MAX_KEY_LEN);
        return key;
    }
};

class KeySerializer {
public:
    static std::string serialize(const std::vector<std::string>& keys) {
        std::string out;
        append_varint(out, keys.size());
        for (auto& k : keys) {
            append_varint(out, k.size());
            out.append(k);
        }
        return out;
    }

    static std::vector<std::string> deserialize(const Slice& data) {
        std::vector<std::string> result;
        size_t pos = 0;
        uint64_t count = 0;
        pos += read_varint(data.data + pos, data.size - pos, count);
        for (uint64_t i = 0; i < count; i++) {
            uint64_t klen = 0;
            pos += read_varint(data.data + pos, data.size - pos, klen);
            if (pos + klen > data.size) break;
            result.emplace_back(reinterpret_cast<const char*>(data.data + pos), (size_t)klen);
            pos += (size_t)klen;
        }
        return result;
    }
};

class TimeoutChecker {
public:
    explicit TimeoutChecker(uint64_t timeout_us) : timeout_us_(timeout_us) {
        start_ = std::chrono::steady_clock::now();
    }

    bool timed_out() const {
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            now - start_).count();
        return (uint64_t)elapsed >= timeout_us_;
    }

    uint64_t elapsed_us() const {
        auto now = std::chrono::steady_clock::now();
        return (uint64_t)std::chrono::duration_cast<
            std::chrono::microseconds>(now - start_).count();
    }

private:
    uint64_t timeout_us_;
    std::chrono::steady_clock::time_point start_;
};

class CircularBuffer {
public:
    explicit CircularBuffer(size_t capacity) : buf_(capacity), cap_(capacity), head_(0), size_(0) {}

    void push(uint64_t val) {
        buf_[(head_ + size_) % cap_] = val;
        if (size_ < cap_) size_++;
        else head_ = (head_ + 1) % cap_;
    }

    uint64_t at(size_t i) const { return buf_[(head_ + i) % cap_]; }

    double average() const {
        if (size_ == 0) return 0;
        uint64_t sum = 0;
        for (size_t i = 0; i < size_; i++) sum += at(i);
        return (double)sum / size_;
    }

    size_t size()     const { return size_; }
    size_t capacity() const { return cap_; }
    bool   full()     const { return size_ == cap_; }

private:
    std::vector<uint64_t> buf_;
    size_t cap_, head_, size_;
};

class SlidingWindowStats {
public:
    explicit SlidingWindowStats(size_t window = 100) : buf_(window) {}

    void add(uint64_t val) {
        sum_ += val;
        if (buf_.full()) sum_ -= buf_.at(0);
        buf_.push(val);
        count_++;
        if (val < min_) min_ = val;
        if (val > max_) max_ = val;
    }

    double window_avg() const { return buf_.size() ? sum_ / (double)buf_.size() : 0; }
    double global_min() const { return (double)min_; }
    double global_max() const { return (double)max_; }
    size_t total_count()const { return count_; }

private:
    CircularBuffer buf_;
    uint64_t       sum_ = 0, count_ = 0;
    uint64_t       min_ = UINT64_MAX, max_ = 0;
};

} // namespace nexus
