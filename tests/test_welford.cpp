#include <catch.hpp>

#include <cmath>
#include <numeric>
#include <random>
#include <vector>

#include "mdt/core/welford.hpp"

using mdt::core::WelfordAccumulator;

namespace {

// Deliberately naive two-pass reference. Slow and memory-hungry, which is why
// production uses Welford -- but it is unambiguously correct, so it is the right
// thing to test against.
double reference_stddev(const std::vector<double>& v) {
    if (v.size() < 2) return 0.0;
    const double mean = std::accumulate(v.begin(), v.end(), 0.0) / static_cast<double>(v.size());
    double ss = 0.0;
    for (double x : v) ss += (x - mean) * (x - mean);
    return std::sqrt(ss / static_cast<double>(v.size() - 1));
}

}  // namespace

TEST_CASE("WelfordAccumulator: empty and single-sample edge cases", "[welford]") {
    WelfordAccumulator w;
    REQUIRE(w.count() == 0);
    REQUIRE(w.mean() == Approx(0.0));
    REQUIRE(w.variance() == Approx(0.0));
    REQUIRE(w.stddev() == Approx(0.0));

    w.update(42.0);
    REQUIRE(w.count() == 1);
    REQUIRE(w.mean() == Approx(42.0));
    // Sample variance of one point is undefined; we define it as 0 rather than NaN.
    REQUIRE(w.variance() == Approx(0.0));
}

TEST_CASE("WelfordAccumulator: known closed-form input", "[welford]") {
    // {2,4,4,4,5,5,7,9}: mean 5, population sd 2, sample sd = sqrt(32/7).
    const std::vector<double> data{2, 4, 4, 4, 5, 5, 7, 9};
    WelfordAccumulator w;
    for (double x : data) w.update(x);

    REQUIRE(w.count() == 8);
    REQUIRE(w.mean() == Approx(5.0));
    REQUIRE(w.population_variance() == Approx(4.0));
    REQUIRE(std::sqrt(w.population_variance()) == Approx(2.0));
    REQUIRE(w.variance() == Approx(32.0 / 7.0));
    REQUIRE(w.stddev() == Approx(std::sqrt(32.0 / 7.0)));
}

TEST_CASE("WelfordAccumulator: constant input has exactly zero variance", "[welford]") {
    WelfordAccumulator w;
    for (int i = 0; i < 1000; ++i) w.update(65000.12);
    REQUIRE(w.mean() == Approx(65000.12));
    // Not just "small" -- the algebra makes this exactly zero, and if it drifts
    // the dashboard would show phantom volatility on a flat market.
    REQUIRE(w.variance() == 0.0);
}

TEST_CASE("WelfordAccumulator: matches two-pass reference on random data", "[welford]") {
    std::mt19937 rng(7);
    std::normal_distribution<double> dist(65000.0, 15.0);

    std::vector<double> data;
    data.reserve(10000);
    WelfordAccumulator w;
    for (int i = 0; i < 10000; ++i) {
        const double x = dist(rng);
        data.push_back(x);
        w.update(x);
    }
    REQUIRE(w.stddev() == Approx(reference_stddev(data)).epsilon(1e-9));
}

TEST_CASE("WelfordAccumulator: survives large offset that breaks naive sum-of-squares",
          "[welford]") {
    // This is the whole reason Welford is here. Values are ~1e9 apart from each
    // other by only 1.0, so E[x^2] - E[x]^2 loses every significant digit to
    // cancellation in double precision.
    const double offset = 1e9;
    const std::vector<double> data{offset + 1.0, offset + 2.0, offset + 3.0,
                                   offset + 4.0, offset + 5.0};

    WelfordAccumulator w;
    for (double x : data) w.update(x);
    REQUIRE(w.variance() == Approx(2.5));  // variance of {1,2,3,4,5}

    // Demonstrate the failure being avoided: the naive formula on the same input.
    double sum = 0.0, sumsq = 0.0;
    for (double x : data) { sum += x; sumsq += x * x; }
    const double n = static_cast<double>(data.size());
    const double naive_pop_var = sumsq / n - (sum / n) * (sum / n);
    const double naive_var = naive_pop_var * n / (n - 1.0);
    // Welford is accurate; the naive result is visibly wrong at this magnitude.
    REQUIRE(std::abs(w.variance() - 2.5) < 1e-6);
    REQUIRE(std::abs(naive_var - 2.5) > 1e-3);
}

TEST_CASE("WelfordAccumulator: reset clears all state", "[welford]") {
    WelfordAccumulator w;
    for (int i = 0; i < 100; ++i) w.update(i);
    w.reset();
    REQUIRE(w.count() == 0);
    REQUIRE(w.mean() == Approx(0.0));
    REQUIRE(w.variance() == Approx(0.0));
}
