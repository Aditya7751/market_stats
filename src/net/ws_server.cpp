#include "mdt/net/ws_server.hpp"

#include <boost/asio/dispatch.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/strand.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>

#include <deque>
#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>
#include <sstream>
#include <unordered_set>

#include "mdt/util/log.hpp"
#include "mdt/util/metrics.hpp"

namespace beast     = boost::beast;
namespace http      = beast::http;
namespace websocket = beast::websocket;
// NOTE: the alias is `asio`, not the conventional `net`, because this file lives
// inside namespace mdt::net -- a `namespace net = boost::asio` alias would be
// shadowed by our own namespace and every net:: lookup would silently resolve to
// mdt::net instead of Boost.
namespace asio      = boost::asio;
using tcp           = asio::ip::tcp;
using json          = nlohmann::json;

namespace mdt::net {

std::string serialize_snapshot(const core::Snapshot& snap) {
    json j;
    j["type"]         = "snapshot";
    j["timestamp_ns"] = snap.timestamp_ns;

    json syms = json::object();
    for (const auto& s : snap.symbols) {
        syms[s.symbol] = {
            {"last", s.last},
            {"open", s.open},
            {"high", s.high},
            {"low", s.low},
            {"vwap", s.vwap},
            {"volume", s.volume},
            {"stddev_window", s.stddev_window},
            {"trade_count", s.trade_count},
        };
    }
    j["symbols"] = std::move(syms);
    j["metrics"] = {
        {"ticks_ingested", snap.ticks_ingested},
        {"ticks_dropped", snap.ticks_dropped},
    };
    return j.dump();
}

namespace {

std::string mime_type(const std::string& path) {
    const auto ext = std::filesystem::path(path).extension().string();
    if (ext == ".html") return "text/html";
    if (ext == ".js")   return "application/javascript";
    if (ext == ".css")  return "text/css";
    if (ext == ".json") return "application/json";
    if (ext == ".svg")  return "image/svg+xml";
    if (ext == ".ico")  return "image/x-icon";
    return "application/octet-stream";
}

}  // namespace

// ---------------------------------------------------------------------------
// Session -- one connected visualizer client
// ---------------------------------------------------------------------------
class Session : public std::enable_shared_from_this<Session> {
public:
    Session(tcp::socket&& socket, WsServer& server)
        : ws_(std::move(socket)), server_(server) {}

    void run(http::request<http::string_body> req) {
        ws_.set_option(websocket::stream_base::timeout::suggested(beast::role_type::server));
        ws_.set_option(websocket::stream_base::decorator([](websocket::response_type& res) {
            res.set(http::field::server, "mdt-market-stats/0.1");
        }));
        auto self = shared_from_this();
        ws_.async_accept(req, [self](beast::error_code ec) {
            if (ec) {
                util::log_warn("Session: accept failed: %s", ec.message().c_str());
                return;
            }
            self->server_.register_session(self);
            util::Metrics::inc(util::Metrics::instance().ws_clients_connected);
            util::log_info("Session: client connected");
            self->read();
        });
    }

    // Called from the snapshot thread. Hops onto this session's executor so all
    // access to write_queue_/writing_ happens on one thread -- that is why they
    // need no lock despite being touched from outside.
    void send(const std::shared_ptr<const std::string>& payload,
              const std::shared_ptr<const core::Snapshot>& snap) {
        auto self = shared_from_this();
        asio::post(ws_.get_executor(), [self, payload, snap] { self->on_send(payload, snap); });
    }

    void close() {
        auto self = shared_from_this();
        asio::post(ws_.get_executor(), [self] {
            beast::error_code ec;
            // For websocket::stream<tcp::socket>, next_layer() IS the socket --
            // there is no intervening ssl_stream the way there is on the client.
            self->ws_.next_layer().close(ec);
        });
    }

private:
    void on_send(const std::shared_ptr<const std::string>& payload,
                 const std::shared_ptr<const core::Snapshot>& snap) {
        std::shared_ptr<const std::string> to_send = payload;

        // A client that subscribed to a subset gets its own filtered payload.
        // Everyone else shares the one pre-serialized string built by broadcast().
        if (!subscriptions_.empty()) {
            core::Snapshot filtered;
            filtered.timestamp_ns   = snap->timestamp_ns;
            filtered.ticks_ingested = snap->ticks_ingested;
            filtered.ticks_dropped  = snap->ticks_dropped;
            for (const auto& s : snap->symbols) {
                if (subscriptions_.count(s.symbol)) filtered.symbols.push_back(s);
            }
            to_send = std::make_shared<const std::string>(serialize_snapshot(filtered));
        }

        // Backpressure. A snapshot is a full replacement for the previous one, so
        // when a client cannot keep up the right answer is to throw away the
        // stale frame rather than queue it -- an unbounded queue would grow
        // without limit and show the client old data forever.
        if (writing_) {
            if (write_queue_.size() >= kMaxQueued) write_queue_.pop_front();
            write_queue_.push_back(to_send);
            return;
        }
        write_queue_.push_back(to_send);
        write_next();
    }

    void write_next() {
        if (write_queue_.empty()) {
            writing_ = false;
            return;
        }
        writing_       = true;
        auto payload   = write_queue_.front();
        write_queue_.pop_front();
        auto self      = shared_from_this();
        ws_.text(true);
        ws_.async_write(asio::buffer(*payload),
                        [self, payload](beast::error_code ec, std::size_t) {
                            if (ec) {
                                self->writing_ = false;
                                self->server_.unregister_session(self);
                                return;
                            }
                            util::Metrics::inc(util::Metrics::instance().ws_messages_sent);
                            self->write_next();
                        });
    }

    void read() {
        auto self = shared_from_this();
        ws_.async_read(buffer_, [self](beast::error_code ec, std::size_t) {
            if (ec) {
                if (ec != websocket::error::closed) {
                    util::log_debug("Session: read ended: %s", ec.message().c_str());
                }
                util::log_info("Session: client disconnected");
                self->server_.unregister_session(self);
                return;
            }
            self->handle_control(beast::buffers_to_string(self->buffer_.data()));
            self->buffer_.clear();
            self->read();
        });
    }

    // Control messages per schema section 6: subscribe / unsubscribe.
    void handle_control(const std::string& text) {
        try {
            const json j = json::parse(text);
            const std::string type = j.value("type", "");
            if (type != "subscribe" && type != "unsubscribe") return;
            if (!j.contains("symbols") || !j["symbols"].is_array()) return;

            for (const auto& s : j["symbols"]) {
                if (!s.is_string()) continue;
                if (type == "subscribe") subscriptions_.insert(s.get<std::string>());
                else                     subscriptions_.erase(s.get<std::string>());
            }
            util::log_debug("Session: %s -> %zu subscriptions",
                            type.c_str(), subscriptions_.size());
        } catch (const json::exception& e) {
            util::log_debug("Session: bad control message: %s", e.what());
        }
    }

    static constexpr std::size_t kMaxQueued = 2;

    websocket::stream<tcp::socket> ws_;
    WsServer&                      server_;
    beast::flat_buffer             buffer_;
    std::unordered_set<std::string> subscriptions_;  // empty == everything
    std::deque<std::shared_ptr<const std::string>> write_queue_;
    bool writing_ = false;
};

// ---------------------------------------------------------------------------
// HttpSession -- reads one request, then either upgrades or serves a file
// ---------------------------------------------------------------------------
class HttpSession : public std::enable_shared_from_this<HttpSession> {
public:
    HttpSession(tcp::socket&& socket, WsServer& server, std::string doc_root)
        : socket_(std::move(socket)), server_(server), doc_root_(std::move(doc_root)) {}

    void run() {
        auto self = shared_from_this();
        http::async_read(socket_, buffer_, req_, [self](beast::error_code ec, std::size_t) {
            if (ec) return;
            self->handle();
        });
    }

private:
    void handle() {
        if (websocket::is_upgrade(req_)) {
            // Hand the socket to a websocket Session. HttpSession's job is done.
            std::make_shared<Session>(std::move(socket_), server_)->run(req_);
            return;
        }
        serve_file();
    }

    void serve_file() {
        std::string target(req_.target());
        if (target.empty() || target == "/") target = "/index.html";

        // Path traversal guard. Without this, GET /../../secrets.txt walks out of
        // doc_root and serves arbitrary files off the machine.
        if (target.find("..") != std::string::npos) {
            return respond(http::status::bad_request, "text/plain", "bad path");
        }

        const std::filesystem::path path = std::filesystem::path(doc_root_) / target.substr(1);
        std::ifstream in(path, std::ios::binary);
        if (!in) {
            return respond(http::status::not_found, "text/plain", "not found");
        }
        std::ostringstream ss;
        ss << in.rdbuf();
        respond(http::status::ok, mime_type(target), ss.str());
    }

    void respond(http::status status, const std::string& mime, std::string body) {
        auto res = std::make_shared<http::response<http::string_body>>(status, req_.version());
        res->set(http::field::server, "mdt-market-stats/0.1");
        res->set(http::field::content_type, mime);
        res->keep_alive(false);
        res->body() = std::move(body);
        res->prepare_payload();

        auto self = shared_from_this();
        http::async_write(socket_, *res, [self, res](beast::error_code, std::size_t) {
            beast::error_code ec;
            self->socket_.shutdown(tcp::socket::shutdown_send, ec);
        });
    }

    tcp::socket                        socket_;
    WsServer&                          server_;
    std::string                        doc_root_;
    beast::flat_buffer                 buffer_;
    http::request<http::string_body>   req_;
};

// ---------------------------------------------------------------------------
// Listener
// ---------------------------------------------------------------------------
class Listener : public std::enable_shared_from_this<Listener> {
public:
    Listener(asio::io_context& ioc, tcp::endpoint ep, WsServer& server, std::string doc_root)
        : ioc_(ioc), acceptor_(ioc), server_(server), doc_root_(std::move(doc_root)) {
        beast::error_code ec;
        acceptor_.open(ep.protocol(), ec);
        if (ec) throw std::runtime_error("acceptor open: " + ec.message());
        acceptor_.set_option(asio::socket_base::reuse_address(true), ec);
        acceptor_.bind(ep, ec);
        if (ec) throw std::runtime_error("bind :" + std::to_string(ep.port()) + ": " + ec.message());
        acceptor_.listen(asio::socket_base::max_listen_connections, ec);
        if (ec) throw std::runtime_error("listen: " + ec.message());
    }

    void run() { accept(); }
    void stop() {
        beast::error_code ec;
        acceptor_.close(ec);
    }

private:
    void accept() {
        auto self = shared_from_this();
        acceptor_.async_accept(asio::make_strand(ioc_),
                               [self](beast::error_code ec, tcp::socket socket) {
                                   if (ec) {
                                       // Closed acceptor during shutdown is normal.
                                       if (ec != asio::error::operation_aborted) {
                                           util::log_warn("Listener: accept: %s",
                                                          ec.message().c_str());
                                       }
                                       return;
                                   }
                                   std::make_shared<HttpSession>(std::move(socket), self->server_,
                                                                 self->doc_root_)->run();
                                   self->accept();
                               });
    }

    asio::io_context& ioc_;
    tcp::acceptor    acceptor_;
    WsServer&        server_;
    std::string      doc_root_;
};

// ---------------------------------------------------------------------------
// WsServer
// ---------------------------------------------------------------------------
WsServer::WsServer(uint16_t port, std::string doc_root, int io_threads)
    : port_(port), doc_root_(std::move(doc_root)), io_threads_(io_threads < 1 ? 1 : io_threads) {}

WsServer::~WsServer() { stop(); }

void WsServer::start() {
    if (running_) return;
    ioc_      = std::make_unique<asio::io_context>(io_threads_);
    listener_ = std::make_shared<Listener>(*ioc_, tcp::endpoint(tcp::v4(), port_), *this, doc_root_);
    listener_->run();
    running_ = true;

    for (int i = 0; i < io_threads_; ++i) {
        threads_.emplace_back([this] { ioc_->run(); });
    }
    util::log_info("WsServer: listening on http://localhost:%u  (ws://localhost:%u/ws)",
                   port_, port_);
}

void WsServer::stop() {
    if (!running_) return;
    running_ = false;

    if (listener_) listener_->stop();
    {
        std::lock_guard<std::mutex> lock(sessions_mutex_);
        for (auto& weak : sessions_) {
            if (auto s = weak.lock()) s->close();
        }
        sessions_.clear();
    }
    if (ioc_) ioc_->stop();
    for (auto& t : threads_) {
        if (t.joinable()) t.join();
    }
    threads_.clear();
    listener_.reset();
    ioc_.reset();
    util::log_info("WsServer: stopped");
}

void WsServer::register_session(const std::shared_ptr<Session>& s) {
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    sessions_.push_back(s);
}

void WsServer::unregister_session(const std::shared_ptr<Session>& s) {
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    std::erase_if(sessions_, [&](const std::weak_ptr<Session>& w) {
        auto sp = w.lock();
        return !sp || sp == s;
    });
}

void WsServer::broadcast(const std::shared_ptr<const core::Snapshot>& snap) {
    // Serialize once for all unfiltered clients.
    auto payload = std::make_shared<const std::string>(serialize_snapshot(*snap));

    std::vector<std::shared_ptr<Session>> targets;
    {
        std::lock_guard<std::mutex> lock(sessions_mutex_);
        targets.reserve(sessions_.size());
        for (auto& weak : sessions_) {
            if (auto s = weak.lock()) targets.push_back(std::move(s));
        }
    }
    // Send outside the lock: send() posts to each session's executor, and holding
    // the registry mutex across that would put snapshot publication behind client I/O.
    for (auto& s : targets) s->send(payload, snap);
}

std::size_t WsServer::client_count() const {
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    std::size_t n = 0;
    for (const auto& w : sessions_) {
        if (!w.expired()) ++n;
    }
    return n;
}

}  // namespace mdt::net
