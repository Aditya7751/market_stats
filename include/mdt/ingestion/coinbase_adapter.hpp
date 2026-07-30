#pragma once

#include <simdjson.h>

#include <string>

#include "mdt/ingestion/exchange_adapter.hpp"

namespace mdt::ingestion {

// Coinbase Exchange public "matches" channel.
//
// Second adapter, added to prove the IExchangeAdapter seam actually earns its
// keep -- Coinbase differs from Binance in every surface detail:
//   - subscription is a JSON message sent after the handshake, not a URL path
//   - timestamps are ISO-8601 strings, not epoch millis
//   - the "side" field describes the MAKER, so it must be inverted
//
// Frame: {"type":"match","trade_id":1,"time":"2024-01-01T00:00:00.123456Z",
//         "product_id":"BTC-USD","size":"0.01","price":"65000.10","side":"sell"}
class CoinbaseAdapter final : public IExchangeAdapter {
public:
    std::string name() const override { return "coinbase"; }
    std::string ws_url(const std::vector<std::string>& symbols) const override;
    std::string subscribe_message(const std::vector<std::string>& symbols) const override;
    std::optional<core::Tick> parse(std::string_view raw_message) const override;

    // Exposed for unit testing: "2024-01-01T00:00:00.123456Z" -> epoch nanoseconds.
    // Returns false on anything that is not that exact shape.
    static bool parse_iso8601_ns(std::string_view ts, int64_t& out_ns);

private:
    mutable simdjson::ondemand::parser parser_;
    mutable std::string                buffer_;
};

}  // namespace mdt::ingestion
