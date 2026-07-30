#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <thread>

#include "mdt/core/snapshot.hpp"
#include "mdt/stats/worker_pool.hpp"

namespace mdt::stats {

using SnapshotPtr = std::shared_ptr<const core::Snapshot>;

// Periodically assembles worker partials into one whole-market Snapshot and
// publishes it as an immutable object behind an atomic pointer.
//
// WHY ATOMIC SHARED_PTR AND NOT A READER-WRITER LOCK:
// With a shared_mutex, every broadcast would take the read lock, and the writer
// would have to wait for all readers to drain before swapping. Here the writer
// builds a completely separate object and swaps one pointer; readers never block
// the writer, the writer never blocks readers, and a reader that grabbed the
// previous snapshot keeps a valid object alive via the refcount until it is done.
//
// ON TIMESTAMP SKEW: workers publish their partials on independent timers, so one
// Snapshot can mix symbols observed up to publish_interval apart. This is a
// deliberate accepted cost. It does NOT mean any individual symbol's numbers are
// inconsistent -- each SymbolSnapshot is internally coherent because it was built
// atomically on its owning thread. It only means two symbols in the same frame
// may be from slightly different instants, which for a human-facing dashboard at
// 100ms is invisible. A cross-symbol arbitrage signal would need a real barrier.
class Snapshotter {
public:
    Snapshotter(StatsWorkerPool& pool, std::chrono::milliseconds interval);
    ~Snapshotter();

    Snapshotter(const Snapshotter&) = delete;
    Snapshotter& operator=(const Snapshotter&) = delete;

    void start();
    void stop();

    // Lock-free, callable from any thread. Never returns null after start().
    SnapshotPtr latest() const { return latest_.load(std::memory_order_acquire); }

    // Invoked on the snapshot thread every time a new Snapshot is published.
    // Used by the WS server to fan out to clients.
    void on_publish(std::function<void(SnapshotPtr)> cb) { on_publish_ = std::move(cb); }

private:
    void run(std::stop_token st);

    StatsWorkerPool&          pool_;
    std::chrono::milliseconds interval_;
    std::atomic<SnapshotPtr>  latest_{};
    std::function<void(SnapshotPtr)> on_publish_;
    std::jthread              thread_;
    bool                      running_ = false;
};

}  // namespace mdt::stats
