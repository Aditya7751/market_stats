#pragma once

#include <atomic>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <string_view>
#include <utility>

// Minimal leveled logger.
//
// The schema calls for spdlog, but that is phase 10 ("operational hardening") and
// pulling ~100 headers in for phases 1-7 buys nothing. This has the same shape --
// leveled, thread-safe, format-string based -- so swapping in spdlog later is a
// find-and-replace rather than a redesign.
//
// Deliberately NOT used on the tick hot path. It takes a mutex.

namespace mdt::util {

enum class LogLevel { Trace = 0, Debug, Info, Warn, Error, Off };

inline std::atomic<LogLevel>& log_level() {
    static std::atomic<LogLevel> level{LogLevel::Info};
    return level;
}

inline void set_log_level(LogLevel l) { log_level().store(l, std::memory_order_relaxed); }

namespace detail {

inline std::mutex& log_mutex() {
    static std::mutex m;
    return m;
}

inline const char* level_tag(LogLevel l) {
    switch (l) {
        case LogLevel::Trace: return "TRACE";
        case LogLevel::Debug: return "DEBUG";
        case LogLevel::Info:  return "INFO ";
        case LogLevel::Warn:  return "WARN ";
        case LogLevel::Error: return "ERROR";
        default:              return "?????";
    }
}

// Wall-clock milliseconds since process start -- enough to correlate events
// without dragging in a date formatting library.
inline double uptime_ms() {
    static const auto t0 = std::chrono::steady_clock::now();
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
}

template <typename... Args>
void log_impl(LogLevel lvl, const char* fmt, Args&&... args) {
    if (lvl < log_level().load(std::memory_order_relaxed)) return;
    std::lock_guard<std::mutex> lock(log_mutex());
    std::fprintf(stderr, "[%10.1fms] [%s] ", uptime_ms(), level_tag(lvl));
#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wformat-nonliteral"
#endif
    std::fprintf(stderr, fmt, std::forward<Args>(args)...);
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
    std::fputc('\n', stderr);
    std::fflush(stderr);
}

}  // namespace detail

template <typename... Args> void log_trace(const char* f, Args&&... a) { detail::log_impl(LogLevel::Trace, f, std::forward<Args>(a)...); }
template <typename... Args> void log_debug(const char* f, Args&&... a) { detail::log_impl(LogLevel::Debug, f, std::forward<Args>(a)...); }
template <typename... Args> void log_info (const char* f, Args&&... a) { detail::log_impl(LogLevel::Info,  f, std::forward<Args>(a)...); }
template <typename... Args> void log_warn (const char* f, Args&&... a) { detail::log_impl(LogLevel::Warn,  f, std::forward<Args>(a)...); }
template <typename... Args> void log_error(const char* f, Args&&... a) { detail::log_impl(LogLevel::Error, f, std::forward<Args>(a)...); }

}  // namespace mdt::util
