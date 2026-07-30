#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "mdt/core/snapshot.hpp"

namespace boost::asio { class io_context; }

namespace mdt::net {

class Session;
class Listener;

// Serves two things on one port:
//   - GET /            -> static files from doc_root (the visualizer)
//   - GET /ws (upgrade) -> the live snapshot stream
//
// Running both on one port means the demo is a single binary and a single URL,
// with no CORS and no separate static file server to explain.
//
// THREADING: async Beast on an io_context with `io_threads` threads. Unlike the
// exchange client (one socket, one thread, sync), here N clients must share few
// threads, which is exactly what async I/O is for. Per-session state is confined
// to that session's strand, so sessions never need locks against each other; the
// only shared mutable state is the session registry, guarded by a plain mutex.
// That mutex is nowhere near the tick hot path -- it is touched on connect,
// disconnect, and once per snapshot (10/sec), not once per tick.
class WsServer {
public:
    WsServer(uint16_t port, std::string doc_root, int io_threads = 1);
    ~WsServer();

    WsServer(const WsServer&) = delete;
    WsServer& operator=(const WsServer&) = delete;

    // Throws std::runtime_error if the port cannot be bound.
    void start();
    void stop();

    // Called from the snapshot thread. Serializes the snapshot once, then hands
    // the shared immutable string to every session -- N clients cost one JSON
    // build, not N.
    void broadcast(const std::shared_ptr<const core::Snapshot>& snap);

    std::size_t client_count() const;

private:
    // Both are defined in the .cpp and call back into the registry.
    friend class Listener;
    friend class Session;
    void register_session(const std::shared_ptr<Session>& s);
    void unregister_session(const std::shared_ptr<Session>& s);

    uint16_t    port_;
    std::string doc_root_;
    int         io_threads_;

    std::unique_ptr<boost::asio::io_context> ioc_;
    std::shared_ptr<Listener>                listener_;
    std::vector<std::thread>                 threads_;

    mutable std::mutex                    sessions_mutex_;
    std::vector<std::weak_ptr<Session>>    sessions_;
    bool running_ = false;
};

// Serialize a Snapshot to the wire format documented in the schema (section 6).
std::string serialize_snapshot(const core::Snapshot& snap);

}  // namespace mdt::net
