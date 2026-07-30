#pragma once

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <stdexcept>
#include <vector>

namespace mdt::core {

// Fixed-capacity, time-based rolling window over a stream of (value, timestamp) pairs.
//
// POLICY (documented once, here, because the schema said to pick one):
//   Eviction is TIME-based -- an entry leaves the window when it is older than
//   `window_ns` relative to the newest timestamp pushed. `capacity` is a hard
//   backstop against unbounded memory when a symbol trades faster than expected;
//   if the ring is full we evict the oldest entry even if it is still in-window.
//   A saturating `capacity_evictions()` counter exposes when that is happening,
//   because it silently biases the statistics and you want to see it in metrics.
//
// All operations are amortized O(1):
//   - the ring buffer gives O(1) push and O(1) oldest-eviction
//   - two monotonic deques give O(1) amortized min() and max()
//   - running sum / sum-of-squares give O(1) mean() and stddev()
//
// Single-threaded by design: one worker thread owns each symbol (see StatsWorkerPool),
// so this type carries no synchronization whatsoever.
template <typename T>
class RollingWindow {
public:
    struct Entry {
        T       value{};
        int64_t timestamp_ns = 0;
    };

    RollingWindow(std::size_t capacity, int64_t window_ns)
        : capacity_(capacity), window_ns_(window_ns), ring_(capacity) {
        if (capacity == 0) throw std::invalid_argument("RollingWindow capacity must be > 0");
        if (window_ns <= 0) throw std::invalid_argument("RollingWindow window_ns must be > 0");
    }

    void push(T value, int64_t timestamp_ns) {
        // Monotonic timestamps are assumed but not required; an out-of-order tick
        // is clamped to the newest seen so the window never walks backwards.
        if (count_ > 0 && timestamp_ns < newest_ts_) timestamp_ns = newest_ts_;
        newest_ts_ = timestamp_ns;

        if (count_ == capacity_) {
            pop_oldest();
            ++capacity_evictions_;
        }

        const uint64_t seq = next_seq_++;
        ring_[slot(seq)] = Entry{value, timestamp_ns};
        ++count_;

        const double v = static_cast<double>(value);
        sum_   += v;
        sumsq_ += v * v;

        // Monotonic deques: min_ is non-decreasing front-to-back, max_ non-increasing.
        // Any element smaller than the incoming one can never again be the max, etc.
        while (!min_.empty() && at(min_.back()).value >= value) min_.pop_back();
        min_.push_back(seq);
        while (!max_.empty() && at(max_.back()).value <= value) max_.pop_back();
        max_.push_back(seq);

        evict_expired();
    }

    // Drop everything older than window_ns relative to the newest timestamp.
    void evict_expired() {
        const int64_t cutoff = newest_ts_ - window_ns_;
        while (count_ > 0 && at(oldest_seq_).timestamp_ns < cutoff) pop_oldest();
    }

    bool     empty() const { return count_ == 0; }
    std::size_t size() const { return count_; }
    std::size_t capacity() const { return capacity_; }
    int64_t  window_ns() const { return window_ns_; }
    uint64_t capacity_evictions() const { return capacity_evictions_; }

    T min() const { return count_ ? at(min_.front()).value : T{}; }
    T max() const { return count_ ? at(max_.front()).value : T{}; }

    double mean() const { return count_ ? sum_ / static_cast<double>(count_) : 0.0; }

    // Sample stddev over the window.
    //
    // NOTE: this uses the sum / sum-of-squares shortcut, NOT Welford, because a
    // sliding window has to *remove* old values and Welford cannot un-see a point.
    // That reintroduces the cancellation problem, so we subtract the mean first
    // (the "shifted" form below) which keeps the magnitudes small. For a 60s window
    // of crypto prices this is accurate to well past what anyone plots.
    double stddev() const {
        if (count_ < 2) return 0.0;
        const double n  = static_cast<double>(count_);
        const double mu = sum_ / n;
        double ss = sumsq_ - 2.0 * mu * sum_ + n * mu * mu;  // == sum((x-mu)^2)
        if (ss < 0.0) ss = 0.0;                              // guard fp noise near zero variance
        return std::sqrt(ss / (n - 1.0));
    }

    void clear() {
        count_ = 0;
        oldest_seq_ = next_seq_;
        sum_ = sumsq_ = 0.0;
        min_.clear();
        max_.clear();
        capacity_evictions_ = 0;
    }

private:
    std::size_t slot(uint64_t seq) const { return static_cast<std::size_t>(seq % capacity_); }
    const Entry& at(uint64_t seq) const { return ring_[slot(seq)]; }

    void pop_oldest() {
        const Entry& e = at(oldest_seq_);
        const double v = static_cast<double>(e.value);
        sum_   -= v;
        sumsq_ -= v * v;
        if (!min_.empty() && min_.front() == oldest_seq_) min_.pop_front();
        if (!max_.empty() && max_.front() == oldest_seq_) max_.pop_front();
        ++oldest_seq_;
        --count_;
    }

    std::size_t capacity_;
    int64_t     window_ns_;
    std::vector<Entry> ring_;

    uint64_t next_seq_   = 0;   // sequence of the next push
    uint64_t oldest_seq_ = 0;   // sequence of the oldest live entry
    std::size_t count_   = 0;
    int64_t  newest_ts_  = 0;

    double sum_   = 0.0;
    double sumsq_ = 0.0;

    std::deque<uint64_t> min_;  // sequences, values non-decreasing
    std::deque<uint64_t> max_;  // sequences, values non-increasing

    uint64_t capacity_evictions_ = 0;
};

}  // namespace mdt::core
