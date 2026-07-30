#include "mdt/stats/snapshotter.hpp"

#include <algorithm>

#include "mdt/util/log.hpp"
#include "mdt/util/metrics.hpp"

namespace mdt::stats {

Snapshotter::Snapshotter(StatsWorkerPool& pool, std::chrono::milliseconds interval)
    : pool_(pool), interval_(interval) {
    latest_.store(std::make_shared<const core::Snapshot>(), std::memory_order_release);
}

Snapshotter::~Snapshotter() { stop(); }

void Snapshotter::start() {
    if (running_) return;
    running_ = true;
    thread_  = std::jthread([this](std::stop_token st) { run(st); });
    util::log_info("Snapshotter: publishing every %lldms",
                   static_cast<long long>(interval_.count()));
}

void Snapshotter::stop() {
    if (!running_) return;
    running_ = false;
    thread_.request_stop();
    if (thread_.joinable()) thread_.join();
    util::log_info("Snapshotter: stopped");
}

void Snapshotter::run(std::stop_token st) {
    auto next = std::chrono::steady_clock::now();

    while (!st.stop_requested()) {
        next += interval_;
        // Sleeping to an absolute deadline rather than sleep_for(interval) keeps
        // the publish cadence from drifting by however long the build took.
        std::this_thread::sleep_until(next);
        if (st.stop_requested()) break;

        auto snap = std::make_shared<core::Snapshot>();
        snap->timestamp_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                 std::chrono::system_clock::now().time_since_epoch())
                                 .count();
        snap->symbols = pool_.collect();

        auto& m = util::Metrics::instance();
        snap->ticks_ingested = util::Metrics::get(m.ticks_ingested);
        snap->ticks_dropped  = util::Metrics::get(m.ticks_dropped);

        // Stable ordering so the frontend's chart series do not jump around
        // between frames (unordered_map iteration order is not stable).
        std::sort(snap->symbols.begin(), snap->symbols.end(),
                  [](const core::SymbolSnapshot& a, const core::SymbolSnapshot& b) {
                      return a.symbol < b.symbol;
                  });

        SnapshotPtr published = std::move(snap);
        latest_.store(published, std::memory_order_release);
        util::Metrics::inc(m.snapshots_published);

        if (on_publish_) on_publish_(published);
    }
}

}  // namespace mdt::stats
