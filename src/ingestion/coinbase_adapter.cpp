#include "mdt/ingestion/coinbase_adapter.hpp"

#include <charconv>
#include <nlohmann/json.hpp>

#include "mdt/util/metrics.hpp"

namespace mdt::ingestion {
namespace {

bool parse_double(std::string_view sv, double& out) {
    if (sv.empty()) return false;
    auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), out);
    return ec == std::errc{} && ptr == sv.data() + sv.size();
}

bool parse_uint(std::string_view sv, int& out) {
    auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), out);
    return ec == std::errc{} && ptr == sv.data() + sv.size();
}

// Days from 1970-01-01 to y-m-d, using Howard Hinnant's civil_from_days inverse.
// This is the standard branch-free algorithm; it is exact for the full range we
// care about and avoids timegm(), which is not portable to MSVC.
int64_t days_from_civil(int y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);            // [0, 399]
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;  // [0, 365]
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;           // [0, 146096]
    return era * 146097 + static_cast<int64_t>(doe) - 719468;
}

}  // namespace

bool CoinbaseAdapter::parse_iso8601_ns(std::string_view ts, int64_t& out_ns) {
    // Minimum accepted form: "YYYY-MM-DDTHH:MM:SSZ" (20 chars)
    if (ts.size() < 20 || ts[4] != '-' || ts[7] != '-' || ts[10] != 'T' ||
        ts[13] != ':' || ts[16] != ':') {
        return false;
    }

    int year = 0, mon = 0, day = 0, hour = 0, min = 0, sec = 0;
    if (!parse_uint(ts.substr(0, 4), year) || !parse_uint(ts.substr(5, 2), mon) ||
        !parse_uint(ts.substr(8, 2), day) || !parse_uint(ts.substr(11, 2), hour) ||
        !parse_uint(ts.substr(14, 2), min) || !parse_uint(ts.substr(17, 2), sec)) {
        return false;
    }
    if (mon < 1 || mon > 12 || day < 1 || day > 31 || hour > 23 || min > 59 || sec > 60) {
        return false;
    }

    int64_t frac_ns = 0;
    if (ts.size() > 20 && ts[19] == '.') {
        std::size_t i = 20;
        int64_t scale = 100'000'000;  // first digit after '.' is 1e8 ns
        while (i < ts.size() && ts[i] >= '0' && ts[i] <= '9') {
            if (scale > 0) {
                frac_ns += static_cast<int64_t>(ts[i] - '0') * scale;
                scale /= 10;
            }
            ++i;  // extra digits beyond nanosecond resolution are discarded
        }
        if (i >= ts.size() || ts[i] != 'Z') return false;
    } else if (ts[19] != 'Z') {
        return false;
    }

    const int64_t days = days_from_civil(year, static_cast<unsigned>(mon),
                                         static_cast<unsigned>(day));
    const int64_t secs = days * 86400 + hour * 3600 + min * 60 + sec;
    out_ns = secs * 1'000'000'000LL + frac_ns;
    return true;
}

std::string CoinbaseAdapter::ws_url(const std::vector<std::string>&) const {
    return "wss://ws-feed.exchange.coinbase.com";
}

std::string CoinbaseAdapter::subscribe_message(const std::vector<std::string>& symbols) const {
    // Outgoing messages are low-rate (one per connection), so nlohmann's
    // ergonomics beat simdjson's speed here. This is the split the schema calls for.
    nlohmann::json j;
    j["type"]        = "subscribe";
    j["product_ids"] = symbols;
    j["channels"]    = nlohmann::json::array({"matches"});
    return j.dump();
}

std::optional<core::Tick> CoinbaseAdapter::parse(std::string_view raw) const {
    if (raw.empty()) return std::nullopt;

    buffer_.assign(raw.begin(), raw.end());
    buffer_.reserve(buffer_.size() + simdjson::SIMDJSON_PADDING);
    simdjson::padded_string_view view(buffer_.data(), buffer_.size(), buffer_.capacity());

    try {
        simdjson::ondemand::document doc = parser_.iterate(view);
        simdjson::ondemand::object obj   = doc.get_object();

        std::string_view type;
        if (obj["type"].get_string().get(type) != simdjson::SUCCESS) return std::nullopt;
        // "last_match" is the snapshot Coinbase sends on subscribe; "match" is live.
        if (type != "match" && type != "last_match") return std::nullopt;

        std::string_view product, price_s, size_s, time_s, side_s;
        if (obj["product_id"].get_string().get(product) != simdjson::SUCCESS) return std::nullopt;
        if (obj["price"].get_string().get(price_s) != simdjson::SUCCESS) return std::nullopt;
        if (obj["size"].get_string().get(size_s) != simdjson::SUCCESS) return std::nullopt;
        if (obj["time"].get_string().get(time_s) != simdjson::SUCCESS) return std::nullopt;

        const bool have_side = obj["side"].get_string().get(side_s) == simdjson::SUCCESS;

        core::Tick tick;
        if (!parse_double(price_s, tick.price)) return std::nullopt;
        if (!parse_double(size_s, tick.quantity)) return std::nullopt;
        if (!parse_iso8601_ns(time_s, tick.timestamp_ns)) return std::nullopt;

        tick.symbol = std::string(product);

        // Coinbase's "side" is the side of the MAKER order that was resting on the
        // book. The aggressor is therefore the opposite side. We normalize to the
        // aggressor so Binance and Coinbase ticks mean the same thing.
        if (!have_side)              tick.side = core::Side::Unknown;
        else if (side_s == "sell")   tick.side = core::Side::Buy;
        else if (side_s == "buy")    tick.side = core::Side::Sell;
        else                         tick.side = core::Side::Unknown;

        return tick;
    } catch (const simdjson::simdjson_error&) {
        util::Metrics::inc(util::Metrics::instance().parse_failures);
        return std::nullopt;
    }
}

}  // namespace mdt::ingestion
