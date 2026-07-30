#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "mdt/core/rolling_window.hpp"
#include "mdt/core/tick.hpp"
#include "mdt/core/welford.hpp"

namespace mdt::core {

// Tuning knobs for the per-symbol rolling window. Phase 8 will source these
// from config.yaml; for now they are the documented defaults.
struct StatsConfig {
    int64_t     rolling_window_ns = 60LL * 1000 * 1000 * 1000;  // 60s
    std::size_t rolling_capacity  = 8192;                       // backstop, see RollingWindow
};

// All statistics for one symbol.
//
// THREADING CONTRACT: this object has exactly one writer for the entire life of
// the process -- the worker thread that owns hash(symbol) % worker_count. That
// single-writer guarantee is the whole reason there is not a single mutex or
// atomic in here. Do not call apply() from anywhere but the owning worker.
class SymbolStats {
public:
    SymbolStats() : window_(StatsConfig{}.rolling_capacity, StatsConfig{}.rolling_window_ns) {}

    explicit SymbolStats(std::string symbol, const StatsConfig& cfg = {})
        : symbol_(std::move(symbol)), window_(cfg.rolling_capacity, cfg.rolling_window_ns) {}

    void apply(const Tick& tick) {
        if (trade_count_ == 0) {
            open_ = high_ = low_ = tick.price;
        } else {
            if (tick.price > high_) high_ = tick.price;
            if (tick.price < low_)  low_  = tick.price;
        }

        last_price_ = tick.price;
        volume_    += tick.quantity;
        ++trade_count_;
        last_ts_ns_ = tick.timestamp_ns;

        // VWAP is kept as numerator/denominator rather than an incrementally
        // updated ratio so it stays exact regardless of update order.
        vwap_numerator_   += tick.price * tick.quantity;
        vwap_denominator_ += tick.quantity;

        price_stats_.update(tick.price);
        window_.push(tick.price, tick.timestamp_ns);
    }

    const std::string& symbol() const { return symbol_; }
    double   last() const { return last_price_; }
    double   open() const { return open_; }
    double   high() const { return high_; }
    double   low() const { return low_; }
    double   volume() const { return volume_; }
    uint64_t trade_count() const { return trade_count_; }
    int64_t  last_timestamp_ns() const { return last_ts_ns_; }

    // Volume-weighted average price over the whole session.
    // Falls back to last price when total volume is zero (e.g. only zero-qty ticks).
    double vwap() const {
        return vwap_denominator_ > 0.0 ? vwap_numerator_ / vwap_denominator_ : last_price_;
    }

    double stddev_session() const { return price_stats_.stddev(); }
    double mean_session() const { return price_stats_.mean(); }

    // Window-local statistics. Non-const because reading them first evicts
    // entries that have aged out -- otherwise a symbol that stopped trading
    // would report a stale stddev forever.
    double stddev_window() { window_.evict_expired(); return window_.stddev(); }
    double min_window() { window_.evict_expired(); return window_.min(); }
    double max_window() { window_.evict_expired(); return window_.max(); }
    std::size_t window_size() { window_.evict_expired(); return window_.size(); }

    const RollingWindow<double>& window() const { return window_; }

private:
    std::string symbol_;

    double   last_price_  = 0.0;
    double   open_        = 0.0;
    double   high_        = 0.0;
    double   low_         = 0.0;
    double   volume_      = 0.0;
    uint64_t trade_count_ = 0;
    int64_t  last_ts_ns_  = 0;

    double vwap_numerator_   = 0.0;
    double vwap_denominator_ = 0.0;

    WelfordAccumulator   price_stats_;
    RollingWindow<double> window_;
};

}  // namespace mdt::core
