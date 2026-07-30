#include <catch.hpp>

#include <cmath>
#include <numeric>
#include <random>
#include <vector>

#include "mdt/core/rolling_window.hpp"

using mdt::core::RollingWindow;

namespace {
constexpr int64_t kSec = 1'000'000'000LL;

double ref_stddev(const std::vector<double>& v) {
    if (v.size() < 2) return 0.0;
    const double mean = std::accumulate(v.begin(), v.end(), 0.0) / static_cast<double>(v.size());
    double ss = 0.0;
    for (double x : v) ss += (x - mean) * (x - mean);
    return std::sqrt(ss / static_cast<double>(v.size() - 1));
}
}  // namespace

TEST_CASE("RollingWindow: rejects nonsense construction", "[window]") {
    REQUIRE_THROWS_AS(RollingWindow<double>(0, kSec), std::invalid_argument);
    REQUIRE_THROWS_AS(RollingWindow<double>(10, 0), std::invalid_argument);
}

TEST_CASE("RollingWindow: empty window reports neutral values", "[window]") {
    RollingWindow<double> w(8, 10 * kSec);
    REQUIRE(w.empty());
    REQUIRE(w.size() == 0);
    REQUIRE(w.stddev() == Approx(0.0));
    REQUIRE(w.mean() == Approx(0.0));
}

TEST_CASE("RollingWindow: evicts strictly by age", "[window]") {
    RollingWindow<double> w(100, 10 * kSec);  // 10 second window

    for (int i = 0; i < 10; ++i) w.push(static_cast<double>(i), i * kSec);  // t=0..9s
    REQUIRE(w.size() == 10);
    REQUIRE(w.min() == Approx(0.0));
    REQUIRE(w.max() == Approx(9.0));

    // t=15s: cutoff is 5s, so entries at t=0..4 (values 0..4) must be gone.
    w.push(99.0, 15 * kSec);
    REQUIRE(w.size() == 6);  // values 5,6,7,8,9,99
    REQUIRE(w.min() == Approx(5.0));
    REQUIRE(w.max() == Approx(99.0));

    // Far future: everything but the newest entry ages out.
    w.push(1.0, 100 * kSec);
    REQUIRE(w.size() == 1);
    REQUIRE(w.min() == Approx(1.0));
    REQUIRE(w.max() == Approx(1.0));
}

TEST_CASE("RollingWindow: capacity acts as a hard backstop", "[window]") {
    RollingWindow<double> w(4, 1000 * kSec);  // window far longer than the test

    for (int i = 0; i < 10; ++i) w.push(static_cast<double>(i), i * kSec);

    REQUIRE(w.size() == 4);                  // capped by capacity, not by time
    REQUIRE(w.capacity_evictions() == 6);    // and it tells us it happened
    REQUIRE(w.min() == Approx(6.0));
    REQUIRE(w.max() == Approx(9.0));
}

TEST_CASE("RollingWindow: min/max survive monotonic deque churn", "[window]") {
    RollingWindow<double> w(100, 100 * kSec);

    // Strictly decreasing: every push evicts the previous max candidate.
    for (int i = 10; i >= 1; --i) w.push(static_cast<double>(i), (10 - i) * kSec);
    REQUIRE(w.min() == Approx(1.0));
    REQUIRE(w.max() == Approx(10.0));

    // Now strictly increasing on top of that.
    for (int i = 11; i <= 20; ++i) w.push(static_cast<double>(i), i * kSec);
    REQUIRE(w.max() == Approx(20.0));
}

TEST_CASE("RollingWindow: min/max stay correct when the extreme ages out", "[window]") {
    RollingWindow<double> w(100, 5 * kSec);

    w.push(100.0, 0);        // the max, will expire
    w.push(1.0, 1 * kSec);   // the min, will expire
    w.push(50.0, 2 * kSec);
    REQUIRE(w.max() == Approx(100.0));
    REQUIRE(w.min() == Approx(1.0));

    // t=8s -> cutoff 3s, so the 100.0 and 1.0 entries are both gone.
    w.push(60.0, 8 * kSec);
    REQUIRE(w.size() == 1);
    REQUIRE(w.max() == Approx(60.0));
    REQUIRE(w.min() == Approx(60.0));
}

TEST_CASE("RollingWindow: stddev matches two-pass reference over live contents",
          "[window]") {
    RollingWindow<double> w(1000, 10 * kSec);
    std::mt19937 rng(99);
    std::normal_distribution<double> dist(65000.0, 12.0);

    std::vector<double> live;
    for (int i = 0; i < 500; ++i) {
        const double x = dist(rng);
        w.push(x, i * (kSec / 100));  // 100 pushes per second -> all within 10s? no
        live.push_back(x);
    }
    // Recompute which values are still in-window, mirroring the eviction rule.
    const int64_t newest = 499 * (kSec / 100);
    const int64_t cutoff = newest - 10 * kSec;
    std::vector<double> expected;
    for (int i = 0; i < 500; ++i) {
        if (i * (kSec / 100) >= cutoff) expected.push_back(live[static_cast<std::size_t>(i)]);
    }

    REQUIRE(w.size() == expected.size());
    REQUIRE(w.stddev() == Approx(ref_stddev(expected)).epsilon(1e-6));
}

TEST_CASE("RollingWindow: constant values give zero stddev, not fp noise", "[window]") {
    RollingWindow<double> w(500, 1000 * kSec);
    for (int i = 0; i < 400; ++i) w.push(65000.12, i * kSec);
    // The sum/sumsq shortcut can go slightly negative here; the guard in stddev()
    // is what keeps this from becoming NaN.
    REQUIRE(w.stddev() == Approx(0.0).margin(1e-6));
    REQUIRE(!std::isnan(w.stddev()));
}

TEST_CASE("RollingWindow: out-of-order timestamps do not rewind the window",
          "[window]") {
    RollingWindow<double> w(100, 5 * kSec);
    w.push(1.0, 10 * kSec);
    w.push(2.0, 3 * kSec);  // late arrival, clamped to 10s rather than moving time back
    REQUIRE(w.size() == 2);
    REQUIRE(w.max() == Approx(2.0));
}

TEST_CASE("RollingWindow: clear resets to a usable empty state", "[window]") {
    RollingWindow<double> w(10, 10 * kSec);
    for (int i = 0; i < 10; ++i) w.push(i, i * kSec);
    w.clear();
    REQUIRE(w.empty());
    REQUIRE(w.stddev() == Approx(0.0));

    w.push(5.0, 100 * kSec);
    REQUIRE(w.size() == 1);
    REQUIRE(w.min() == Approx(5.0));
}
