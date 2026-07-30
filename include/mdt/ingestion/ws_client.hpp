#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "mdt/ingestion/exchange_adapter.hpp"

namespace mdt::ingestion {

struct ParsedUrl {
    bool        secure = true;   // wss vs ws
    std::string host;
    std::string port;
    std::string target;          // path + query, always starts with '/'
};

// Split "wss://stream.binance.com:9443/ws/btcusdt@trade" into its parts.
// Returns false on anything that is not a ws:// or wss:// URL.
bool parse_ws_url(const std::string& url, ParsedUrl& out);

// Tuning knobs for WsClient.
//
// Deliberately at namespace scope rather than nested inside WsClient: a nested
// class's default member initializers are not usable in a default argument of
// the enclosing class, because the enclosing class is still incomplete at that
// point. WsClient::Options remains spelled the same via the alias below.
struct WsClientOptions {
    std::chrono::milliseconds initial_backoff{500};
    std::chrono::milliseconds max_backoff{30000};
    std::chrono::seconds      read_timeout{60};
};

// One exchange connection, running on one dedicated thread.
//
// Uses Beast's SYNCHRONOUS API rather than the async one. That looks like the
// less sophisticated choice, so it is worth being explicit about why: this thread
// has exactly one job -- read frames from one socket and push Ticks -- and there
// is no second source of work to interleave. Async buys you the ability to
// multiplex many sockets onto few threads; with one socket per thread there is
// nothing to multiplex, and the sync code is dramatically easier to prove correct.
// The WS *server* is async, because there the multiplexing is the entire point.
//
// The thread never touches shared statistics state. It only calls the on_tick
// callback, which pushes into the lock-free queue.
class WsClient {
public:
    using Options = WsClientOptions;

    WsClient(std::shared_ptr<IExchangeAdapter> adapter,
             std::vector<std::string> symbols,
             std::function<void(core::Tick&&)> on_tick,
             Options opts = Options{});

    ~WsClient();

    WsClient(const WsClient&) = delete;
    WsClient& operator=(const WsClient&) = delete;

    void start();
    void stop();

    bool connected() const { return connected_.load(std::memory_order_relaxed); }
    uint64_t reconnects() const { return reconnects_.load(std::memory_order_relaxed); }

private:
    void run(std::stop_token st);
    // One connect-subscribe-read cycle. Returns when the connection ends for any
    // reason; throws nothing -- errors are logged and turned into a reconnect.
    void session(std::stop_token st);

    std::shared_ptr<IExchangeAdapter>  adapter_;
    std::vector<std::string>           symbols_;
    std::function<void(core::Tick&&)>  on_tick_;
    Options                            opts_;

    std::atomic<bool>     connected_{false};
    std::atomic<uint64_t> reconnects_{0};
    std::jthread          thread_;
    bool                  running_ = false;
};

}  // namespace mdt::ingestion
