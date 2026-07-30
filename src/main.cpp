#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "mdt/ingestion/binance_adapter.hpp"
#include "mdt/ingestion/coinbase_adapter.hpp"
#include "mdt/ingestion/ws_client.hpp"
#include "mdt/net/ws_server.hpp"
#include "mdt/stats/snapshotter.hpp"
#include "mdt/stats/worker_pool.hpp"
#include "mdt/util/log.hpp"
#include "mdt/util/metrics.hpp"

namespace {

// A signal handler may only touch a volatile sig_atomic_t (or a lock-free
// atomic). It must NOT call request_stop(), allocate, or log -- so it flips this
// flag and main's poll loop does the real shutdown work.
std::atomic<bool> g_shutdown{false};

extern "C" void handle_signal(int) { g_shutdown.store(true, std::memory_order_relaxed); }

struct Options {
    std::string exchange   = "binance";
    std::vector<std::string> symbols;
    uint16_t    port       = 9001;
    std::size_t workers    = 0;      // 0 = auto
    int         snapshot_ms = 100;
    int         window_sec = 60;
    std::size_t queue_cap  = 65536;
    int         io_threads = 1;
    bool        synthetic  = false;
    bool        verbose    = false;
};

void print_usage() {
    std::cout <<
        "market_stats -- live market data statistics tracker\n\n"
        "Usage: market_stats [options]\n\n"
        "  --exchange <binance|coinbase>  Feed to connect to (default: binance)\n"
        "  --symbols <a,b,c>              Comma-separated symbols\n"
        "                                 (default: btcusdt,ethusdt / BTC-USD,ETH-USD)\n"
        "  --port <n>                     HTTP + WebSocket port (default: 9001)\n"
        "  --workers <n>                  Stats worker threads, 0 = auto (default: 0)\n"
        "  --snapshot-ms <n>              Snapshot interval (default: 100)\n"
        "  --window-sec <n>               Rolling window length (default: 60)\n"
        "  --queue-cap <n>                Per-worker queue capacity (default: 65536)\n"
        "  --io-threads <n>               Server I/O threads (default: 1)\n"
        "  --synthetic                    Generate fake ticks instead of connecting\n"
        "                                 (works with no network; good for testing)\n"
        "  --verbose                      Debug logging\n"
        "  --help\n";
}

std::vector<std::string> split_csv(const std::string& s) {
    std::vector<std::string> out;
    std::size_t start = 0;
    while (start <= s.size()) {
        const std::size_t comma = s.find(',', start);
        const std::size_t end   = (comma == std::string::npos) ? s.size() : comma;
        if (end > start) out.push_back(s.substr(start, end - start));
        if (comma == std::string::npos) break;
        start = comma + 1;
    }
    return out;
}

bool parse_args(int argc, char** argv, Options& o) {
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto next = [&](const char* what) -> const char* {
            if (i + 1 >= argc) {
                std::cerr << "error: " << what << " requires a value\n";
                return nullptr;
            }
            return argv[++i];
        };

        if (a == "--help" || a == "-h")   { print_usage(); std::exit(0); }
        else if (a == "--synthetic")      { o.synthetic = true; }
        else if (a == "--verbose")        { o.verbose = true; }
        else if (a == "--exchange")       { auto v = next("--exchange"); if (!v) return false; o.exchange = v; }
        else if (a == "--symbols")        { auto v = next("--symbols"); if (!v) return false; o.symbols = split_csv(v); }
        else if (a == "--port")           { auto v = next("--port"); if (!v) return false; o.port = static_cast<uint16_t>(std::atoi(v)); }
        else if (a == "--workers")        { auto v = next("--workers"); if (!v) return false; o.workers = static_cast<std::size_t>(std::atoll(v)); }
        else if (a == "--snapshot-ms")    { auto v = next("--snapshot-ms"); if (!v) return false; o.snapshot_ms = std::atoi(v); }
        else if (a == "--window-sec")     { auto v = next("--window-sec"); if (!v) return false; o.window_sec = std::atoi(v); }
        else if (a == "--queue-cap")      { auto v = next("--queue-cap"); if (!v) return false; o.queue_cap = static_cast<std::size_t>(std::atoll(v)); }
        else if (a == "--io-threads")     { auto v = next("--io-threads"); if (!v) return false; o.io_threads = std::atoi(v); }
        else {
            std::cerr << "error: unknown argument '" << a << "'\n\n";
            print_usage();
            return false;
        }
    }

    if (o.symbols.empty()) {
        o.symbols = (o.exchange == "coinbase")
                        ? std::vector<std::string>{"BTC-USD", "ETH-USD"}
                        : std::vector<std::string>{"btcusdt", "ethusdt"};
    }
    if (o.snapshot_ms < 10)  { std::cerr << "error: --snapshot-ms must be >= 10\n"; return false; }
    if (o.window_sec < 1)    { std::cerr << "error: --window-sec must be >= 1\n"; return false; }
    if (o.port == 0)         { std::cerr << "error: --port must be non-zero\n"; return false; }
    return true;
}

// Offline tick source: a geometric random walk per symbol. Exists so the whole
// pipeline can be exercised (and load-tested) with no network and no exchange
// rate limits -- and so `--synthetic` gives a reviewer something to look at.
void synthetic_feed(std::stop_token st,
                    std::vector<std::string> symbols,
                    const std::function<void(mdt::core::Tick&&)>& on_tick) {
    std::mt19937_64 rng(12345);
    std::normal_distribution<double>       ret(0.0, 0.0004);
    std::uniform_real_distribution<double> qty(0.001, 2.5);
    std::uniform_int_distribution<int>     pick(0, static_cast<int>(symbols.size()) - 1);

    std::vector<double> price(symbols.size());
    for (std::size_t i = 0; i < symbols.size(); ++i) price[i] = 100.0 * (i + 1) * 65.0;

    while (!st.stop_requested()) {
        for (int burst = 0; burst < 50 && !st.stop_requested(); ++burst) {
            const int idx = pick(rng);
            price[idx] *= std::exp(ret(rng));

            mdt::core::Tick t;
            t.symbol   = symbols[idx];
            t.price    = price[idx];
            t.quantity = qty(rng);
            t.timestamp_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                 std::chrono::system_clock::now().time_since_epoch())
                                 .count();
            t.side = (ret(rng) > 0) ? mdt::core::Side::Buy : mdt::core::Side::Sell;
            on_tick(std::move(t));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

}  // namespace

int main(int argc, char** argv) {
    using namespace mdt;

    Options opt;
    if (!parse_args(argc, argv, opt)) return 2;
    util::set_log_level(opt.verbose ? util::LogLevel::Debug : util::LogLevel::Info);

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    core::StatsConfig stats_cfg;
    stats_cfg.rolling_window_ns = static_cast<int64_t>(opt.window_sec) * 1'000'000'000LL;

    // ---- Build the pipeline back to front, so every stage exists before the
    // ---- stage that feeds it is allowed to start producing.
    stats::StatsWorkerPool pool(opt.workers, opt.queue_cap, stats_cfg,
                                stats::OverflowPolicy::DropOldest,
                                std::chrono::milliseconds(opt.snapshot_ms));

    stats::Snapshotter snapshotter(pool, std::chrono::milliseconds(opt.snapshot_ms));

    // doc_root is resolved relative to the binary, which CMake stages frontend/ into.
    net::WsServer server(opt.port, "frontend", opt.io_threads);

    snapshotter.on_publish([&server](stats::SnapshotPtr snap) { server.broadcast(snap); });

    try {
        server.start();
    } catch (const std::exception& e) {
        util::log_error("failed to start server: %s", e.what());
        return 1;
    }

    pool.start();
    snapshotter.start();

    auto on_tick = [&pool](core::Tick&& t) { pool.submit(std::move(t)); };

    std::unique_ptr<ingestion::WsClient> client;
    std::jthread synth;

    if (opt.synthetic) {
        util::log_info("synthetic feed: %zu symbols", opt.symbols.size());
        synth = std::jthread([&, syms = opt.symbols](std::stop_token st) {
            synthetic_feed(st, syms, on_tick);
        });
    } else {
        std::shared_ptr<ingestion::IExchangeAdapter> adapter;
        if (opt.exchange == "binance")       adapter = std::make_shared<ingestion::BinanceAdapter>();
        else if (opt.exchange == "coinbase") adapter = std::make_shared<ingestion::CoinbaseAdapter>();
        else {
            util::log_error("unknown exchange '%s' (expected binance or coinbase)",
                            opt.exchange.c_str());
            return 2;
        }
        client = std::make_unique<ingestion::WsClient>(adapter, opt.symbols, on_tick);
        client->start();
    }

    util::log_info("open http://localhost:%u in a browser  (Ctrl-C to stop)", opt.port);

    // ---- Supervise until a signal arrives, printing a heartbeat.
    auto& m = util::Metrics::instance();
    uint64_t last_ingested = 0;
    auto last_report = std::chrono::steady_clock::now();

    while (!g_shutdown.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        const auto now = std::chrono::steady_clock::now();
        if (now - last_report >= std::chrono::seconds(5)) {
            const uint64_t ingested = util::Metrics::get(m.ticks_ingested);
            const double   elapsed  = std::chrono::duration<double>(now - last_report).count();
            util::log_info(
                "ticks=%llu (%.0f/s) dropped=%llu parse_fail=%llu queue=%zu clients=%zu snaps=%llu",
                static_cast<unsigned long long>(ingested),
                static_cast<double>(ingested - last_ingested) / elapsed,
                static_cast<unsigned long long>(util::Metrics::get(m.ticks_dropped)),
                static_cast<unsigned long long>(util::Metrics::get(m.parse_failures)),
                pool.queue_depth(),
                server.client_count(),
                static_cast<unsigned long long>(util::Metrics::get(m.snapshots_published)));
            last_ingested = ingested;
            last_report   = now;
        }
    }

    // ---- Graceful shutdown, in strict reverse order of construction: stop
    // ---- producing, then stop aggregating, then stop serving. Doing this in the
    // ---- wrong order would let a stage push into one that has already stopped.
    util::log_info("shutting down...");
    if (client) client->stop();
    if (synth.joinable()) {
        synth.request_stop();
        synth.join();
    }
    pool.stop();          // drains queues before joining
    snapshotter.stop();
    server.stop();

    util::log_info("final: ticks=%llu dropped=%llu snapshots=%llu",
                   static_cast<unsigned long long>(util::Metrics::get(m.ticks_ingested)),
                   static_cast<unsigned long long>(util::Metrics::get(m.ticks_dropped)),
                   static_cast<unsigned long long>(util::Metrics::get(m.snapshots_published)));
    return 0;
}
