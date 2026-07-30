#pragma once

#include <concurrentqueue.h>

#include <cstddef>
#include <thread>

#include "mdt/core/tick.hpp"
#include "mdt/util/metrics.hpp"

namespace mdt::stats {

// What to do when a queue is at capacity.
enum class OverflowPolicy {
    DropOldest,  // default: a live dashboard wants the newest data, not all of it
    DropNewest,  // cheapest; keeps the existing backlog intact
    Block,       // favors completeness; applies backpressure to the exchange reader
};

// A bounded wrapper around moodycamel's lock-free MPMC queue.
//
// Why bounded at all: the exchange can burst faster than the workers drain, and
// an unbounded queue turns that into unbounded memory growth and unbounded
// staleness -- the dashboard would drift minutes behind reality while RAM fills.
// Bounding converts an unbounded-latency failure into a measurable dropped-tick
// count, which is the tradeoff you want for a real-time view.
//
// moodycamel's queue has no hard capacity, so "bounded" is enforced here against
// size_approx(). That estimate can lag slightly under concurrent access, so the
// real ceiling is approximately -- not exactly -- `capacity`. That is fine: the
// bound exists to prevent unbounded growth, not to be a precise admission gate.
class TickQueue {
public:
    explicit TickQueue(std::size_t capacity, OverflowPolicy policy = OverflowPolicy::DropOldest)
        : capacity_(capacity), policy_(policy), queue_(capacity) {}

    // Returns false only when the tick was dropped.
    bool push(core::Tick&& tick) {
        if (queue_.size_approx() >= capacity_) {
            switch (policy_) {
                case OverflowPolicy::DropNewest:
                    util::Metrics::inc(util::Metrics::instance().ticks_dropped);
                    return false;

                case OverflowPolicy::DropOldest: {
                    core::Tick discarded;
                    if (queue_.try_dequeue(discarded)) {
                        util::Metrics::inc(util::Metrics::instance().ticks_dropped);
                    }
                    break;
                }

                case OverflowPolicy::Block:
                    // Spin-with-yield rather than a condition variable: the queue is
                    // lock-free and has no waiter list to signal, and this path is
                    // expected to be rare. Under sustained overload this correctly
                    // slows the reader down instead of dropping data.
                    while (queue_.size_approx() >= capacity_) {
                        std::this_thread::yield();
                    }
                    break;
            }
        }
        return queue_.enqueue(std::move(tick));
    }

    bool try_pop(core::Tick& out) { return queue_.try_dequeue(out); }

    template <typename It>
    std::size_t try_pop_bulk(It out, std::size_t max) {
        return queue_.try_dequeue_bulk(out, max);
    }

    std::size_t size_approx() const { return queue_.size_approx(); }
    std::size_t capacity() const { return capacity_; }

private:
    std::size_t                            capacity_;
    OverflowPolicy                         policy_;
    moodycamel::ConcurrentQueue<core::Tick> queue_;
};

}  // namespace mdt::stats
