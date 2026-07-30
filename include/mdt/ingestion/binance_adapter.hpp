#pragma once

#include <simdjson.h>

#include <string>

#include "mdt/ingestion/exchange_adapter.hpp"

namespace mdt::ingestion {

// Binance spot trade stream.
//
// Chosen as the first adapter (schema phase 2) because it is the simplest real
// feed available: no auth, subscription is encoded in the URL path, timestamps
// are already integer epoch milliseconds, and every trade arrives as one flat
// JSON object.
//
// Raw stream frame (wss://stream.binance.com:9443/ws/btcusdt@trade):
//   {"e":"trade","E":1700000000000,"s":"BTCUSDT","t":123,"p":"65000.10",
//    "q":"0.01","T":1700000000000,"m":false,...}
//
// Combined stream frames (/stream?streams=a@trade/b@trade) wrap the same object
// as {"stream":"...","data":{...}}; parse() accepts both shapes.
class BinanceAdapter final : public IExchangeAdapter {
public:
    std::string name() const override { return "binance"; }
    std::string ws_url(const std::vector<std::string>& symbols) const override;
    std::string subscribe_message(const std::vector<std::string>& symbols) const override;
    std::optional<core::Tick> parse(std::string_view raw_message) const override;

private:
    // Reused across every frame so the steady state does zero allocation.
    // Safe because one adapter belongs to one ingestion thread (see base class).
    mutable simdjson::ondemand::parser parser_;
    mutable std::string                buffer_;
};

}  // namespace mdt::ingestion
