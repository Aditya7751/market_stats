#pragma once

#include <cmath>
#include <cstdint>

namespace mdt::core {

// Streaming mean/variance in O(1) space (Welford, 1962).
//
// The naive approach -- accumulate sum(x) and sum(x^2), then compute
// variance = E[x^2] - E[x]^2 -- is catastrophically unstable for market data:
// prices cluster tightly around a large mean (e.g. 65000.12 +/- 12.3), so the
// two terms are huge and nearly equal, and the subtraction annihilates most of
// the significant digits. Welford instead updates around the running mean, so
// every quantity it touches stays on the order of the *deviation*, not the price.
class WelfordAccumulator {
public:
    void update(double x) {
        ++count_;
        const double delta = x - mean_;
        mean_ += delta / static_cast<double>(count_);
        const double delta2 = x - mean_;  // deliberately re-read AFTER the mean update
        m2_ += delta * delta2;
    }

    void reset() {
        count_ = 0;
        mean_  = 0.0;
        m2_    = 0.0;
    }

    uint64_t count() const { return count_; }
    double   mean() const { return count_ > 0 ? mean_ : 0.0; }

    // Sample variance (Bessel-corrected, n-1). Undefined for n < 2; we return 0.
    double variance() const {
        return count_ > 1 ? m2_ / static_cast<double>(count_ - 1) : 0.0;
    }

    // Population variance (n). Useful when the window *is* the whole population.
    double population_variance() const {
        return count_ > 0 ? m2_ / static_cast<double>(count_) : 0.0;
    }

    double stddev() const { return std::sqrt(variance()); }

private:
    uint64_t count_ = 0;
    double   mean_  = 0.0;
    double   m2_    = 0.0;  // sum of squares of differences from the current mean
};

}  // namespace mdt::core
