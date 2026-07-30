#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "mdt/core/snapshot.hpp"
#include "mdt/core/symbol_stats.hpp"
#include "mdt/core/tick.hpp"
#include "mdt/stats/tick_queue.hpp"

namespace mdt::stats {

// Stable across runs and across platforms, unlike std::hash<std::string> whose
// value is implementation-defined. We need determinism because "which worker owns
// BTC-USD" must not change between a test run and a production run.
inline uint64_t fnv1a(std::string_view s) {
    uint64_t h = 1469598103934665603ULL;
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

using PartialSnapshot = std::vector<core::SymbolSnapshot>;
using PartialPtr      = std::shared_ptr<const PartialSnapshot>;

// N worker threads, each owning a disjoint slice of the symbol universe.
//
// THE CENTRAL DESIGN DECISION:
// A symbol's SymbolStats is only ever touched by worker hash(symbol) % N. That
// single-writer invariant is what lets SymbolStats contain no mutex, no atomic,
// and no synchronization of any kind -- the expensive part of a stats pipeline
// becomes ordinary single-threaded code. The cost is that load is only as even
// as the hash: one extremely hot symbol pins one core and cannot be spread.
//
// Each worker has its OWN queue rather than sharing one. With a single shared
// queue a worker would pop ticks it does not own and have to forward them,
// reintroducing cross-thread traffic on the hot path. Routing at push time
// instead means a tick is enqueued exactly once, to exactly the thread that
// will consume it.
//
// HOW SNAPSHOTS GET OUT WITHOUT A LOCK:
// The obvious approach -- have the snapshot thread walk each worker's symbol map
// directly -- is undefined behaviour, not merely a racy read: the worker inserts
// into that unordered_map when it sees a new symbol, and a concurrent insert can
// rehash the table out from under the reader. So instead each worker builds its
// OWN partial snapshot on its own thread (where the single-writer rule still
// holds) and publishes it via an atomic shared_ptr. The snapshot thread only ever
// loads immutable, already-published vectors. Nothing is shared mutably at all.
class StatsWorkerPool {
public:
    // worker_count == 0 means auto: hardware_concurrency - 2, leaving one core for
    // the exchange reader and one for the snapshot/server threads.
    StatsWorkerPool(std::size_t worker_count,
                    std::size_t queue_capacity_per_worker,
                    core::StatsConfig stats_cfg = {},
                    OverflowPolicy policy = OverflowPolicy::DropOldest,
                    std::chrono::milliseconds publish_interval = std::chrono::milliseconds(100));

    ~StatsWorkerPool();

    StatsWorkerPool(const StatsWorkerPool&) = delete;
    StatsWorkerPool& operator=(const StatsWorkerPool&) = delete;

    void start();
    void stop();  // idempotent; drains what is already queued, then joins

    // Called from ingestion threads. Routes by symbol hash. Returns false if dropped.
    bool submit(core::Tick&& tick);

    std::size_t worker_count() const { return workers_.size(); }
    std::size_t index_for(std::string_view symbol) const {
        return static_cast<std::size_t>(fnv1a(symbol) % workers_.size());
    }

    // Gather the most recently published partial from every worker. Lock-free and
    // safe from any thread. Partials are published independently, so entries may
    // differ in age by up to one publish_interval -- documented and accepted, see
    // the note in snapshotter.hpp about what that skew does and does not mean.
    std::vector<core::SymbolSnapshot> collect();

    std::size_t queue_depth() const;

private:
    struct Worker {
        std::unique_ptr<TickQueue> queue;
        std::unordered_map<std::string, core::SymbolStats> symbols;  // owned by `thread`
        std::atomic<PartialPtr> published{};                         // read by anyone
        std::jthread thread;
    };

    void run(Worker& w, std::stop_token st);
    static void apply_batch(Worker& w, core::Tick* batch, std::size_t n,
                            const core::StatsConfig& cfg);
    static void publish(Worker& w);

    std::vector<std::unique_ptr<Worker>> workers_;
    core::StatsConfig         stats_cfg_;
    std::chrono::milliseconds publish_interval_;
    bool running_ = false;
};

}  // namespace mdt::stats
