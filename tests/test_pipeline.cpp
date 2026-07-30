#include <catch.hpp>

#include <atomic>
#include <chrono>
#include <set>
#include <thread>
#include <vector>

#include "mdt/net/ws_server.hpp"
#include "mdt/stats/snapshotter.hpp"
#include "mdt/stats/tick_queue.hpp"
#include "mdt/stats/worker_pool.hpp"

using namespace std::chrono_literals;
using mdt::core::Side;
using mdt::core::Tick;
using mdt::stats::OverflowPolicy;
using mdt::stats::StatsWorkerPool;
using mdt::stats::TickQueue;

namespace {

Tick mk(const std::string& sym, double price, double qty) {
    Tick t;
    t.symbol   = sym;
    t.price    = price;
    t.quantity = qty;
    t.timestamp_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    t.side = Side::Buy;
    return t;
}

// Poll until `pred` holds or we give up. Concurrency tests must never assert
// immediately after a push -- the worker may not have drained the queue yet --
// and a fixed sleep is both slower and flakier than polling.
template <typename Pred>
bool wait_for(Pred pred, std::chrono::milliseconds timeout = 5s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(5ms);
    }
    return pred();
}

}  // namespace

TEST_CASE("fnv1a: symbol hashing is deterministic and spreads load", "[pipeline]") {
    using mdt::stats::fnv1a;
    // Determinism is the point -- std::hash would not guarantee this across runs.
    REQUIRE(fnv1a("BTC-USD") == fnv1a("BTC-USD"));
    REQUIRE(fnv1a("BTC-USD") != fnv1a("ETH-USD"));

    // With 100 symbols over 8 buckets, every bucket should get something.
    std::set<uint64_t> buckets;
    for (int i = 0; i < 100; ++i) buckets.insert(fnv1a("SYM" + std::to_string(i)) % 8);
    REQUIRE(buckets.size() == 8);
}

TEST_CASE("TickQueue: DropNewest refuses work once full", "[pipeline][queue]") {
    TickQueue q(4, OverflowPolicy::DropNewest);
    for (int i = 0; i < 4; ++i) REQUIRE(q.push(mk("A", 100.0 + i, 1.0)));
    REQUIRE(q.size_approx() == 4);

    REQUIRE(!q.push(mk("A", 999.0, 1.0)));  // rejected
    REQUIRE(q.size_approx() == 4);

    Tick out;
    REQUIRE(q.try_pop(out));
    REQUIRE(out.price == Approx(100.0));  // oldest survived
}

TEST_CASE("TickQueue: DropOldest evicts to make room for the newest",
          "[pipeline][queue]") {
    TickQueue q(4, OverflowPolicy::DropOldest);
    for (int i = 0; i < 4; ++i) REQUIRE(q.push(mk("A", 100.0 + i, 1.0)));

    REQUIRE(q.push(mk("A", 999.0, 1.0)));  // accepted, at the cost of the oldest
    REQUIRE(q.size_approx() == 4);

    Tick out;
    REQUIRE(q.try_pop(out));
    REQUIRE(out.price == Approx(101.0));  // 100.0 was discarded
}

TEST_CASE("StatsWorkerPool: a symbol always lands on the same worker",
          "[pipeline][pool]") {
    StatsWorkerPool pool(4, 1024);
    const std::size_t a = pool.index_for("BTC-USD");
    for (int i = 0; i < 100; ++i) REQUIRE(pool.index_for("BTC-USD") == a);
    REQUIRE(pool.worker_count() == 4);
}

TEST_CASE("StatsWorkerPool: worker_count 0 auto-sizes to something sane",
          "[pipeline][pool]") {
    StatsWorkerPool pool(0, 1024);
    REQUIRE(pool.worker_count() >= 1);
    REQUIRE(pool.worker_count() <= std::thread::hardware_concurrency());
}

TEST_CASE("StatsWorkerPool: end-to-end tick accounting is exact",
          "[pipeline][pool]") {
    StatsWorkerPool pool(4, 1 << 16, {}, OverflowPolicy::Block, 20ms);
    pool.start();

    constexpr int kSymbols = 8;
    constexpr int kPer     = 500;
    for (int s = 0; s < kSymbols; ++s) {
        for (int i = 0; i < kPer; ++i) {
            pool.submit(mk("SYM" + std::to_string(s), 100.0 + i, 1.0));
        }
    }

    // Block policy means nothing may be dropped, so every symbol must end up with
    // exactly kPer trades and volume kPer.
    REQUIRE(wait_for([&] {
        auto snaps = pool.collect();
        if (snaps.size() != kSymbols) return false;
        for (const auto& s : snaps) {
            if (s.trade_count != kPer) return false;
        }
        return true;
    }));

    auto snaps = pool.collect();
    REQUIRE(snaps.size() == kSymbols);
    for (const auto& s : snaps) {
        REQUIRE(s.trade_count == kPer);
        REQUIRE(s.volume == Approx(static_cast<double>(kPer)));
        REQUIRE(s.open == Approx(100.0));
        REQUIRE(s.high == Approx(100.0 + kPer - 1));
        REQUIRE(s.low == Approx(100.0));
        REQUIRE(s.last == Approx(100.0 + kPer - 1));
    }
    pool.stop();
}

TEST_CASE("StatsWorkerPool: stop() drains everything already submitted",
          "[pipeline][pool]") {
    StatsWorkerPool pool(2, 1 << 16, {}, OverflowPolicy::Block, 10ms);
    pool.start();

    constexpr int kN = 2000;
    for (int i = 0; i < kN; ++i) pool.submit(mk("DRAIN", 100.0, 1.0));

    pool.stop();  // must drain the backlog, and publish a final partial

    auto snaps = pool.collect();
    REQUIRE(snaps.size() == 1);
    REQUIRE(snaps[0].symbol == "DRAIN");
    REQUIRE(snaps[0].trade_count == kN);
}

TEST_CASE("StatsWorkerPool: concurrent producers lose nothing under Block",
          "[pipeline][pool]") {
    StatsWorkerPool pool(4, 1 << 16, {}, OverflowPolicy::Block, 20ms);
    pool.start();

    constexpr int kProducers = 4;
    constexpr int kPer       = 2000;
    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&pool] {
            for (int i = 0; i < kPer; ++i) pool.submit(mk("SHARED", 100.0, 1.0));
        });
    }
    for (auto& t : producers) t.join();

    pool.stop();

    auto snaps = pool.collect();
    REQUIRE(snaps.size() == 1);
    // All four producers hash "SHARED" to the same worker; the queue is MPSC here
    // and must not lose or duplicate a single tick.
    REQUIRE(snaps[0].trade_count == kProducers * kPer);
}

TEST_CASE("Snapshotter: publishes immutable snapshots on a timer",
          "[pipeline][snapshot]") {
    StatsWorkerPool pool(2, 1 << 14, {}, OverflowPolicy::Block, 10ms);
    mdt::stats::Snapshotter snap(pool, 20ms);

    std::atomic<int> callbacks{0};
    snap.on_publish([&](mdt::stats::SnapshotPtr) { callbacks.fetch_add(1); });

    pool.start();
    snap.start();

    for (int i = 0; i < 100; ++i) pool.submit(mk("BTC-USD", 65000.0 + i, 0.5));

    REQUIRE(wait_for([&] {
        auto s = snap.latest();
        return s && !s->symbols.empty();
    }));

    auto s = snap.latest();
    REQUIRE(s != nullptr);
    REQUIRE(s->timestamp_ns > 0);
    REQUIRE(s->symbols.size() == 1);
    REQUIRE(s->symbols[0].symbol == "BTC-USD");

    // A previously handed-out snapshot must stay valid and unchanged even as new
    // ones are published -- that immutability is what makes the read side lock-free.
    const auto pinned = s;
    const auto pinned_count = pinned->symbols[0].trade_count;
    std::this_thread::sleep_for(60ms);
    REQUIRE(pinned->symbols[0].trade_count == pinned_count);

    REQUIRE(callbacks.load() > 0);

    snap.stop();
    pool.stop();
}

TEST_CASE("Snapshotter: symbols come out in a stable sorted order",
          "[pipeline][snapshot]") {
    StatsWorkerPool pool(4, 1 << 14, {}, OverflowPolicy::Block, 10ms);
    mdt::stats::Snapshotter snap(pool, 20ms);
    pool.start();
    snap.start();

    for (const char* s : {"ZZZ", "AAA", "MMM", "BBB"}) pool.submit(mk(s, 1.0, 1.0));

    REQUIRE(wait_for([&] {
        auto s = snap.latest();
        return s && s->symbols.size() == 4;
    }));

    auto s = snap.latest();
    std::vector<std::string> names;
    for (const auto& sym : s->symbols) names.push_back(sym.symbol);
    REQUIRE(names == std::vector<std::string>{"AAA", "BBB", "MMM", "ZZZ"});

    snap.stop();
    pool.stop();
}

TEST_CASE("serialize_snapshot: emits the documented wire format",
          "[pipeline][net]") {
    mdt::core::Snapshot snap;
    snap.timestamp_ns = 1732900000123456789LL;
    snap.ticks_ingested = 4242;
    snap.symbols.push_back(mdt::core::SymbolSnapshot{
        "BTC-USD", 65000.12, 64950.0, 65100.0, 64900.0, 65010.55, 123.45, 12.3, 452});

    const std::string js = mdt::net::serialize_snapshot(snap);

    REQUIRE(js.find("\"type\":\"snapshot\"") != std::string::npos);
    REQUIRE(js.find("1732900000123456789") != std::string::npos);
    REQUIRE(js.find("\"BTC-USD\"") != std::string::npos);
    REQUIRE(js.find("\"trade_count\":452") != std::string::npos);
    REQUIRE(js.find("\"ticks_ingested\":4242") != std::string::npos);
}
