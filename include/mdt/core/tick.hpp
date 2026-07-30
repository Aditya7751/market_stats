#pragma once

#include <cstdint>
#include <string>

namespace mdt::core {

enum class Side { Buy, Sell, Unknown };

inline const char* to_string(Side s) {
    switch (s) {
        case Side::Buy:  return "buy";
        case Side::Sell: return "sell";
        default:         return "unknown";
    }
}

// One normalized trade. Every exchange adapter produces this and nothing else,
// so the pipeline downstream of ingestion never knows which venue a tick came from.
struct Tick {
    std::string symbol;
    double      price        = 0.0;
    double      quantity     = 0.0;
    int64_t     timestamp_ns = 0;
    Side        side         = Side::Unknown;
};

}  // namespace mdt::core
