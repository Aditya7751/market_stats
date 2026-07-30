#include "mdt/stats/worker_pool.hpp"

#include <array>

#include "mdt/util/log.hpp"
#include "mdt/util/metrics.hpp"

namespace mdt::stats {

StatsWorkerPool::StatsWorkerPool(std::size_t worker_count,
                                 std::size_t queue_capacity_per_worker,
                                 core::StatsConfig stats_cfg,
                                 OverflowPolicy policy,
                                 std::chrono::milliseconds publish_interval)
    : stats_cfg_(stats_cfg), publish_interval_(publish_interval) {
    if (worker_count == 0) {
        const unsigned hc = std::thread::hardware_concurrency();
        worker_count = hc > 3 ? hc - 2 : 1;
    }
    workers_.reserve(worker_count);
    for (std::size_t i = 0; i < worker_count; ++i) {
        auto w   = std::make_unique<Worker>();
        w->queue = std::make_unique<TickQueue>(queue_capacity_per_worker, policy);
        w->published.store(std::make_shared<const PartialSnapshot>(), std::memory_order_release);
        workers_.push_back(std::move(w));
    }
    util::log_info("StatsWorkerPool: %zu workers, queue capacity %zu each, publish every %lldms",
                   worker_count, queue_capacity_per_worker,
                   static_cast<long long>(publish_interval.count()));
}

StatsWorkerPool::~StatsWorkerPool() { stop(); }

void StatsWorkerPool::start() {
    if (running_) return;
    running_ = true;
    for (auto& w : workers_) {
        w->thread = std::jthread([this, wp = w.get()](std::stop_token st) { run(*wp, st); });
    }
}

void StatsWorkerPool::stop() {
    if (!running_) return;
    running_ = false;
    // jthread's destructor would request_stop() and join() for us, but doing it
    // explicitly makes shutdown ordering visible instead of implicit.
    for (auto& w : workers_) w->thread.request_stop();
    for (auto& w : workers_) {
        if (w->thread.joinable()) w->thread.join();
    }
    util::log_info("StatsWorkerPool: stopped");
}

bool StatsWorkerPool::submit(core::Tick&& tick) {
    const std::size_t idx = index_for(tick.symbol);
    return workers_[idx]->queue->push(std::move(tick));
}

void StatsWorkerPool::apply_batch(Worker& w, core::Tick* batch, std::size_t n,
                                  const core::StatsConfig& cfg) {
    for (std::size_t i = 0; i < n; ++i) {
        core::Tick& t = batch[i];
        auto it = w.symbols.find(t.symbol);
        if (it == w.symbols.end()) {
            // First sighting of this symbol on this worker. Allocation (and any
            // rehash) happens once per symbol, not per tick -- and critically it
            // happens on this thread only, which is why no reader can observe it.
            it = w.symbols.emplace(t.symbol, core::SymbolStats(t.symbol, cfg)).first;
        }
        it->second.apply(t);
    }
    util::Metrics::inc(util::Metrics::instance().ticks_ingested, n);
}

void StatsWorkerPool::publish(Worker& w) {
    auto partial = std::make_shared<PartialSnapshot>();
    partial->reserve(w.symbols.size());
    for (auto& [sym, s] : w.symbols) {
        partial->push_back(core::SymbolSnapshot{
            /*symbol=*/sym,
            /*last=*/s.last(),
            /*open=*/s.open(),
            /*high=*/s.high(),
            /*low=*/s.low(),
            /*vwap=*/s.vwap(),
            /*volume=*/s.volume(),
            /*stddev_window=*/s.stddev_window(),
            /*trade_count=*/s.trade_count(),
        });
    }
    // Release so that everything written into `partial` above happens-before any
    // reader's acquire-load in collect(). Once stored, the vector is const and is
    // never mutated again -- that immutability is what makes the read side free.
    w.published.store(std::shared_ptr<const PartialSnapshot>(std::move(partial)),
                      std::memory_order_release);
}

void StatsWorkerPool::run(Worker& w, std::stop_token st) {
    // Bulk dequeue amortizes the queue's synchronization over many ticks, which
    // matters far more than it looks: at high tick rates the per-op cost of the
    // queue dominates the actual statistics update.
    constexpr std::size_t kBatch = 256;
    std::array<core::Tick, kBatch> batch;

    auto next_publish = std::chrono::steady_clock::now() + publish_interval_;

    while (!st.stop_requested()) {
        const std::size_t n = w.queue->try_pop_bulk(batch.begin(), kBatch);
        if (n > 0) {
            apply_batch(w, batch.data(), n, stats_cfg_);
        } else {
            // Nothing to do. Yield rather than spin: a busy-wait here would burn a
            // full core per worker on an idle feed, and the latency cost of a
            // yield is irrelevant when by definition no work is waiting.
            std::this_thread::yield();
        }

        // Publishing happens on THIS thread, so it reads the symbol map under the
        // same single-writer rule as apply() does. That is the whole trick.
        const auto now = std::chrono::steady_clock::now();
        if (now >= next_publish) {
            publish(w);
            next_publish = now + publish_interval_;
        }
    }

    // Drain whatever is still queued so a clean shutdown does not silently
    // discard ticks that were already accepted, then publish one final time so
    // the last snapshot reflects everything we actually processed.
    std::size_t n = 0;
    while ((n = w.queue->try_pop_bulk(batch.begin(), kBatch)) > 0) {
        apply_batch(w, batch.data(), n, stats_cfg_);
    }
    publish(w);
}

std::vector<core::SymbolSnapshot> StatsWorkerPool::collect() {
    std::vector<core::SymbolSnapshot> out;
    for (auto& w : workers_) {
        const PartialPtr p = w->published.load(std::memory_order_acquire);
        if (!p) continue;
        out.insert(out.end(), p->begin(), p->end());
    }
    return out;
}

std::size_t StatsWorkerPool::queue_depth() const {
    std::size_t total = 0;
    for (const auto& w : workers_) total += w->queue->size_approx();
    return total;
}

}  // namespace mdt::stats
