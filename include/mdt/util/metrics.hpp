#pragma once

#include <atomic>
#include <cstdint>

namespace mdt::util {

// Process-wide counters. Every one is touched on a hot path, so they use
// relaxed ordering: we want the increment to be atomic (no lost counts) but we
// explicitly do NOT want it to act as a memory barrier and stall the pipeline.
// The numbers are for humans watching a dashboard, not for program logic --
// nothing in the system branches on them, so a slightly stale read is fine.
struct Metrics {
    std::atomic<uint64_t> ticks_ingested{0};
    std::atomic<uint64_t> ticks_dropped{0};
    std::atomic<uint64_t> parse_failures{0};
    std::atomic<uint64_t> snapshots_published{0};
    std::atomic<uint64_t> ws_messages_sent{0};
    std::atomic<uint64_t> ws_clients_connected{0};

    static Metrics& instance() {
        static Metrics m;
        return m;
    }

    static void inc(std::atomic<uint64_t>& c, uint64_t n = 1) {
        c.fetch_add(n, std::memory_order_relaxed);
    }
    static uint64_t get(const std::atomic<uint64_t>& c) {
        return c.load(std::memory_order_relaxed);
    }
};

}  // namespace mdt::util
