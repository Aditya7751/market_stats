#include "mdt/ingestion/binance_adapter.hpp"

#include <algorithm>
#include <charconv>

#include "mdt/util/metrics.hpp"

namespace mdt::ingestion {
namespace {

std::string to_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

// Binance sends prices and quantities as JSON *strings* ("65000.10") to avoid
// float precision arguments with clients. from_chars is the cheap way back:
// no locale, no allocation, no exceptions.
bool parse_double(std::string_view sv, double& out) {
    if (sv.empty()) return false;
    const auto* first = sv.data();
    const auto* last  = sv.data() + sv.size();
    auto [ptr, ec] = std::from_chars(first, last, out);
    return ec == std::errc{} && ptr == last;
}

}  // namespace

std::string BinanceAdapter::ws_url(const std::vector<std::string>& symbols) const {
    // Single symbol -> raw stream (flat frames). Multiple -> combined stream.
    if (symbols.size() == 1) {
        return "wss://stream.binance.com:9443/ws/" + to_lower(symbols.front()) + "@trade";
    }
    std::string url = "wss://stream.binance.com:9443/stream?streams=";
    for (std::size_t i = 0; i < symbols.size(); ++i) {
        if (i) url += '/';
        url += to_lower(symbols[i]) + "@trade";
    }
    return url;
}

std::string BinanceAdapter::subscribe_message(const std::vector<std::string>&) const {
    return {};  // subscription lives in the URL
}

std::optional<core::Tick> BinanceAdapter::parse(std::string_view raw) const {
    if (raw.empty()) return std::nullopt;

    // simdjson's on-demand API requires SIMDJSON_PADDING bytes of slack past the
    // end so its SIMD loads can overrun safely. We keep one std::string alive and
    // reuse its capacity, so this assign() does not allocate in the steady state.
    buffer_.assign(raw.begin(), raw.end());
    buffer_.reserve(buffer_.size() + simdjson::SIMDJSON_PADDING);

    simdjson::padded_string_view view(buffer_.data(), buffer_.size(), buffer_.capacity());

    try {
        simdjson::ondemand::document doc = parser_.iterate(view);
        simdjson::ondemand::object root  = doc.get_object();

        // Combined-stream frames nest the payload under "data".
        auto data_field = root.find_field_unordered("data");
        simdjson::ondemand::object obj;
        if (data_field.error() == simdjson::SUCCESS) {
            obj = data_field.get_object();
        } else {
            // find_field_unordered consumed part of the doc; restart cleanly.
            doc = parser_.iterate(view);
            obj = doc.get_object();
        }

        std::string_view event_type;
        if (obj["e"].get_string().get(event_type) != simdjson::SUCCESS) return std::nullopt;
        if (event_type != "trade") return std::nullopt;  // ack / heartbeat / other stream

        std::string_view symbol, price_s, qty_s;
        int64_t trade_time_ms = 0;
        bool    buyer_is_maker = false;

        if (obj["s"].get_string().get(symbol) != simdjson::SUCCESS) return std::nullopt;
        if (obj["p"].get_string().get(price_s) != simdjson::SUCCESS) return std::nullopt;
        if (obj["q"].get_string().get(qty_s) != simdjson::SUCCESS) return std::nullopt;
        if (obj["T"].get_int64().get(trade_time_ms) != simdjson::SUCCESS) return std::nullopt;
        if (obj["m"].get_bool().get(buyer_is_maker) != simdjson::SUCCESS) return std::nullopt;

        core::Tick tick;
        if (!parse_double(price_s, tick.price)) return std::nullopt;
        if (!parse_double(qty_s, tick.quantity)) return std::nullopt;

        tick.symbol       = std::string(symbol);
        tick.timestamp_ns = trade_time_ms * 1'000'000;

        // "m" is true when the BUYER was the maker (resting order), which means
        // the incoming aggressive order was a sell. We always report the
        // aggressor's side, so this is inverted on purpose.
        tick.side = buyer_is_maker ? core::Side::Sell : core::Side::Buy;

        return tick;
    } catch (const simdjson::simdjson_error&) {
        util::Metrics::inc(util::Metrics::instance().parse_failures);
        return std::nullopt;
    }
}

}  // namespace mdt::ingestion
