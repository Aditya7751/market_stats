#include <catch.hpp>

#include "mdt/core/symbol_stats.hpp"

using mdt::core::Side;
using mdt::core::StatsConfig;
using mdt::core::SymbolStats;
using mdt::core::Tick;

namespace {
constexpr int64_t kSec = 1'000'000'000LL;

Tick mk(double price, double qty, int64_t ts_ns, Side side = Side::Buy) {
    Tick t;
    t.symbol       = "BTC-USD";
    t.price        = price;
    t.quantity     = qty;
    t.timestamp_ns = ts_ns;
    t.side         = side;
    return t;
}
}  // namespace

TEST_CASE("SymbolStats: fresh object is all zeros", "[stats]") {
    SymbolStats s("BTC-USD");
    REQUIRE(s.symbol() == "BTC-USD");
    REQUIRE(s.trade_count() == 0);
    REQUIRE(s.volume() == Approx(0.0));
    REQUIRE(s.last() == Approx(0.0));
}

TEST_CASE("SymbolStats: first tick seeds OHLC from that single price", "[stats]") {
    SymbolStats s("BTC-USD");
    s.apply(mk(65000.0, 1.0, 0));

    // The subtle bug this guards against: initializing high=0 / low=0 at
    // construction. Then the first tick can never set a low below 0, and low
    // stays pinned at 0 forever.
    REQUIRE(s.open() == Approx(65000.0));
    REQUIRE(s.high() == Approx(65000.0));
    REQUIRE(s.low() == Approx(65000.0));
    REQUIRE(s.last() == Approx(65000.0));
}

TEST_CASE("SymbolStats: hand-computed OHLCV and VWAP over a scripted sequence",
          "[stats]") {
    SymbolStats s("BTC-USD");
    // (price, qty)
    s.apply(mk(100.0, 2.0, 0 * kSec));
    s.apply(mk(110.0, 1.0, 1 * kSec));
    s.apply(mk( 90.0, 3.0, 2 * kSec));
    s.apply(mk(105.0, 4.0, 3 * kSec));

    REQUIRE(s.open() == Approx(100.0));
    REQUIRE(s.high() == Approx(110.0));
    REQUIRE(s.low()  == Approx(90.0));
    REQUIRE(s.last() == Approx(105.0));
    REQUIRE(s.trade_count() == 4);
    REQUIRE(s.volume() == Approx(10.0));  // 2+1+3+4

    // VWAP = sum(p*q)/sum(q) = (200 + 110 + 270 + 420) / 10 = 1000/10 = 100
    REQUIRE(s.vwap() == Approx(100.0));

    // Unweighted session mean = (100+110+90+105)/4 = 101.25 -- deliberately
    // different from VWAP, to prove the two are not accidentally the same code.
    REQUIRE(s.mean_session() == Approx(101.25));
}

TEST_CASE("SymbolStats: VWAP is weighted, not a simple average", "[stats]") {
    SymbolStats s("BTC-USD");
    s.apply(mk(100.0, 1.0, 0));
    s.apply(mk(200.0, 99.0, 1 * kSec));
    // Simple average would be 150; the 99-unit fill at 200 dominates.
    REQUIRE(s.vwap() == Approx((100.0 * 1 + 200.0 * 99) / 100.0));
    REQUIRE(s.vwap() == Approx(199.0));
}

TEST_CASE("SymbolStats: zero-quantity ticks do not divide by zero", "[stats]") {
    SymbolStats s("BTC-USD");
    s.apply(mk(65000.0, 0.0, 0));
    REQUIRE(s.volume() == Approx(0.0));
    REQUIRE(s.vwap() == Approx(65000.0));  // falls back to last price
    REQUIRE(!std::isnan(s.vwap()));
}

TEST_CASE("SymbolStats: high and low only ever move outward", "[stats]") {
    SymbolStats s("BTC-USD");
    s.apply(mk(100.0, 1.0, 0));
    s.apply(mk(150.0, 1.0, 1 * kSec));
    s.apply(mk( 50.0, 1.0, 2 * kSec));
    s.apply(mk(100.0, 1.0, 3 * kSec));  // back inside the range

    REQUIRE(s.high() == Approx(150.0));
    REQUIRE(s.low() == Approx(50.0));
    REQUIRE(s.last() == Approx(100.0));
}

TEST_CASE("SymbolStats: window stddev ages out but session stddev does not",
          "[stats]") {
    StatsConfig cfg;
    cfg.rolling_window_ns = 5 * kSec;
    SymbolStats s("BTC-USD", cfg);

    s.apply(mk(100.0, 1.0, 0 * kSec));
    s.apply(mk(200.0, 1.0, 1 * kSec));
    REQUIRE(s.stddev_window() > 0.0);

    // Jump far past the window: the two volatile prices expire, and the single
    // remaining sample has no dispersion.
    s.apply(mk(150.0, 1.0, 100 * kSec));
    REQUIRE(s.window_size() == 1);
    REQUIRE(s.stddev_window() == Approx(0.0));

    // The session accumulator still remembers all three.
    REQUIRE(s.stddev_session() > 0.0);
    REQUIRE(s.trade_count() == 3);
}

TEST_CASE("SymbolStats: last timestamp tracks the newest tick", "[stats]") {
    SymbolStats s("BTC-USD");
    s.apply(mk(100.0, 1.0, 42 * kSec));
    REQUIRE(s.last_timestamp_ns() == 42 * kSec);
}
