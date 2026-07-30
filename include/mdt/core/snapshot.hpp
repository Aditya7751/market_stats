#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace mdt::core {

// A single symbol's statistics, frozen at one instant.
struct SymbolSnapshot {
    std::string symbol;
    double      last          = 0.0;
    double      open          = 0.0;
    double      high          = 0.0;
    double      low           = 0.0;
    double      vwap          = 0.0;
    double      volume        = 0.0;
    double      stddev_window = 0.0;
    uint64_t    trade_count   = 0;
};

// An immutable view of the entire market at one instant.
//
// Immutability is load-bearing: the snapshot thread builds a fresh Snapshot and
// publishes it by swapping a std::shared_ptr<const Snapshot> atomically. Server
// threads load the pointer and read it without any lock, and because nobody ever
// mutates a published Snapshot, a reader holding an old one stays correct even
// while the next one is being built.
struct Snapshot {
    int64_t                     timestamp_ns = 0;
    std::vector<SymbolSnapshot> symbols;
    uint64_t                    ticks_ingested = 0;
    uint64_t                    ticks_dropped  = 0;
};

}  // namespace mdt::core
