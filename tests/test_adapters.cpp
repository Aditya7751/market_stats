#include <catch.hpp>

#include "mdt/ingestion/binance_adapter.hpp"
#include "mdt/ingestion/coinbase_adapter.hpp"
#include "mdt/ingestion/ws_client.hpp"

using mdt::core::Side;
using mdt::ingestion::BinanceAdapter;
using mdt::ingestion::CoinbaseAdapter;

// ---------------------------------------------------------------------------
// Binance -- payloads copied from the real stream
// ---------------------------------------------------------------------------
TEST_CASE("BinanceAdapter: parses a real trade frame", "[adapter][binance]") {
    BinanceAdapter a;
    const char* raw = R"({"e":"trade","E":1700000000123,"s":"BTCUSDT","t":3456789,)"
                      R"("p":"65000.10000000","q":"0.01230000","b":1,"a":2,)"
                      R"("T":1700000000100,"m":false,"M":true})";

    auto tick = a.parse(raw);
    REQUIRE(tick.has_value());
    REQUIRE(tick->symbol == "BTCUSDT");
    REQUIRE(tick->price == Approx(65000.10));
    REQUIRE(tick->quantity == Approx(0.0123));
    REQUIRE(tick->timestamp_ns == 1700000000100LL * 1'000'000);
    // "m":false -> buyer was the taker -> aggressor bought.
    REQUIRE(tick->side == Side::Buy);
}

TEST_CASE("BinanceAdapter: inverts the maker flag to get aggressor side",
          "[adapter][binance]") {
    BinanceAdapter a;
    const char* raw = R"({"e":"trade","E":1,"s":"ETHUSDT","t":1,"p":"3000.5",)"
                      R"("q":"1.0","T":1700000000000,"m":true,"M":true})";

    auto tick = a.parse(raw);
    REQUIRE(tick.has_value());
    // "m":true -> the BUYER was the resting maker -> the aggressor was selling.
    REQUIRE(tick->side == Side::Sell);
}

TEST_CASE("BinanceAdapter: unwraps combined-stream frames", "[adapter][binance]") {
    BinanceAdapter a;
    const char* raw = R"({"stream":"btcusdt@trade","data":{"e":"trade","E":1,)"
                      R"("s":"BTCUSDT","t":1,"p":"64999.99","q":"2.5",)"
                      R"("T":1700000000000,"m":false,"M":true}})";

    auto tick = a.parse(raw);
    REQUIRE(tick.has_value());
    REQUIRE(tick->symbol == "BTCUSDT");
    REQUIRE(tick->price == Approx(64999.99));
    REQUIRE(tick->quantity == Approx(2.5));
}

TEST_CASE("BinanceAdapter: ignores non-trade traffic", "[adapter][binance]") {
    BinanceAdapter a;
    REQUIRE(!a.parse(R"({"result":null,"id":1})").has_value());          // subscribe ack
    REQUIRE(!a.parse(R"({"e":"kline","s":"BTCUSDT"})").has_value());     // wrong channel
    REQUIRE(!a.parse("").has_value());                                    // empty frame
    REQUIRE(!a.parse("not json at all").has_value());                     // garbage
    REQUIRE(!a.parse(R"({"e":"trade","s":"BTCUSDT"})").has_value());      // missing fields
}

TEST_CASE("BinanceAdapter: builds correct stream URLs", "[adapter][binance]") {
    BinanceAdapter a;
    REQUIRE(a.ws_url({"BTCUSDT"}) == "wss://stream.binance.com:9443/ws/btcusdt@trade");
    REQUIRE(a.ws_url({"BTCUSDT", "ethusdt"}) ==
            "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade");
    REQUIRE(a.subscribe_message({"BTCUSDT"}).empty());  // encoded in the URL
}

TEST_CASE("BinanceAdapter: reuses its buffer across many frames", "[adapter][binance]") {
    // Exercises the mutable-scratch-buffer path enough to catch state corruption
    // between successive parses.
    BinanceAdapter a;
    for (int i = 0; i < 1000; ++i) {
        const int digit = i % 10;  // price string is "6500<digit>.5"
        const std::string raw =
            R"({"e":"trade","E":1,"s":"BTCUSDT","t":1,"p":"6500)" +
            std::to_string(digit) + R"(.5","q":"1.0","T":1700000000000,"m":false,"M":true})";
        auto tick = a.parse(raw);
        REQUIRE(tick.has_value());
        REQUIRE(tick->price == Approx(65000.5 + digit));
    }

    // Interleaving a rejected frame must not poison the buffer for the next one.
    REQUIRE(!a.parse("{garbage").has_value());
    auto after = a.parse(R"({"e":"trade","E":1,"s":"BTCUSDT","t":1,"p":"1.25",)"
                         R"("q":"1.0","T":1700000000000,"m":false,"M":true})");
    REQUIRE(after.has_value());
    REQUIRE(after->price == Approx(1.25));
}

// ---------------------------------------------------------------------------
// Coinbase
// ---------------------------------------------------------------------------
TEST_CASE("CoinbaseAdapter: parses a real match frame", "[adapter][coinbase]") {
    CoinbaseAdapter a;
    const char* raw = R"({"type":"match","trade_id":12345,"maker_order_id":"a",)"
                      R"("taker_order_id":"b","side":"sell","size":"0.01","price":"65000.10",)"
                      R"("product_id":"BTC-USD","sequence":1,"time":"2024-01-01T00:00:00.123456Z"})";

    auto tick = a.parse(raw);
    REQUIRE(tick.has_value());
    REQUIRE(tick->symbol == "BTC-USD");
    REQUIRE(tick->price == Approx(65000.10));
    REQUIRE(tick->quantity == Approx(0.01));
    // Coinbase "side" describes the maker; a resting sell means the aggressor bought.
    REQUIRE(tick->side == Side::Buy);
}

TEST_CASE("CoinbaseAdapter: accepts last_match and ignores other types",
          "[adapter][coinbase]") {
    CoinbaseAdapter a;
    const char* last = R"({"type":"last_match","side":"buy","size":"1","price":"100",)"
                       R"("product_id":"ETH-USD","time":"2024-01-01T00:00:00Z"})";
    REQUIRE(a.parse(last).has_value());

    REQUIRE(!a.parse(R"({"type":"subscriptions","channels":[]})").has_value());
    REQUIRE(!a.parse(R"({"type":"heartbeat","product_id":"BTC-USD"})").has_value());
    REQUIRE(!a.parse(R"({"type":"error","message":"bad"})").has_value());
}

TEST_CASE("CoinbaseAdapter: ISO-8601 timestamps", "[adapter][coinbase]") {
    int64_t ns = 0;

    // Unix epoch itself.
    REQUIRE(CoinbaseAdapter::parse_iso8601_ns("1970-01-01T00:00:00Z", ns));
    REQUIRE(ns == 0);

    // One second past the epoch.
    REQUIRE(CoinbaseAdapter::parse_iso8601_ns("1970-01-01T00:00:01Z", ns));
    REQUIRE(ns == 1'000'000'000LL);

    // A known instant: 2024-01-01T00:00:00Z == 1704067200 epoch seconds.
    REQUIRE(CoinbaseAdapter::parse_iso8601_ns("2024-01-01T00:00:00Z", ns));
    REQUIRE(ns == 1704067200LL * 1'000'000'000LL);

    // Fractional seconds at microsecond resolution.
    REQUIRE(CoinbaseAdapter::parse_iso8601_ns("2024-01-01T00:00:00.123456Z", ns));
    REQUIRE(ns == 1704067200LL * 1'000'000'000LL + 123'456'000LL);

    // Leap day, to catch a broken civil-days calculation.
    REQUIRE(CoinbaseAdapter::parse_iso8601_ns("2024-02-29T12:00:00Z", ns));
    REQUIRE(ns == 1709208000LL * 1'000'000'000LL);

    // Malformed inputs must be rejected, not silently misparsed.
    REQUIRE(!CoinbaseAdapter::parse_iso8601_ns("", ns));
    REQUIRE(!CoinbaseAdapter::parse_iso8601_ns("2024-01-01", ns));
    REQUIRE(!CoinbaseAdapter::parse_iso8601_ns("2024/01/01T00:00:00Z", ns));
    REQUIRE(!CoinbaseAdapter::parse_iso8601_ns("2024-13-01T00:00:00Z", ns));  // month 13
    REQUIRE(!CoinbaseAdapter::parse_iso8601_ns("2024-01-01T25:00:00Z", ns));  // hour 25
    REQUIRE(!CoinbaseAdapter::parse_iso8601_ns("2024-01-01T00:00:00", ns));   // no Z
}

TEST_CASE("CoinbaseAdapter: subscribe message matches the documented schema",
          "[adapter][coinbase]") {
    CoinbaseAdapter a;
    const std::string msg = a.subscribe_message({"BTC-USD", "ETH-USD"});
    REQUIRE(msg.find("\"type\":\"subscribe\"") != std::string::npos);
    REQUIRE(msg.find("BTC-USD") != std::string::npos);
    REQUIRE(msg.find("ETH-USD") != std::string::npos);
    REQUIRE(msg.find("matches") != std::string::npos);
    REQUIRE(a.ws_url({}) == "wss://ws-feed.exchange.coinbase.com");
}

// ---------------------------------------------------------------------------
// URL parsing
// ---------------------------------------------------------------------------
TEST_CASE("parse_ws_url: handles the shapes the adapters produce", "[url]") {
    using mdt::ingestion::parse_ws_url;
    mdt::ingestion::ParsedUrl u;

    REQUIRE(parse_ws_url("wss://stream.binance.com:9443/ws/btcusdt@trade", u));
    REQUIRE(u.secure);
    REQUIRE(u.host == "stream.binance.com");
    REQUIRE(u.port == "9443");
    REQUIRE(u.target == "/ws/btcusdt@trade");

    // No explicit port -> default by scheme.
    REQUIRE(parse_ws_url("wss://ws-feed.exchange.coinbase.com", u));
    REQUIRE(u.port == "443");
    REQUIRE(u.target == "/");

    REQUIRE(parse_ws_url("ws://localhost:9001/ws", u));
    REQUIRE(!u.secure);
    REQUIRE(u.port == "9001");

    // Query strings belong to the target, not the host.
    REQUIRE(parse_ws_url("wss://h.com/stream?streams=a@trade/b@trade", u));
    REQUIRE(u.host == "h.com");
    REQUIRE(u.target == "/stream?streams=a@trade/b@trade");

    REQUIRE(!parse_ws_url("http://example.com", u));
    REQUIRE(!parse_ws_url("", u));
    REQUIRE(!parse_ws_url("wss://", u));
}
