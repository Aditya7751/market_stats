#include "mdt/ingestion/ws_client.hpp"

#ifdef _WIN32
// Must precede the OpenSSL headers pulled in by Beast. wincrypt.h defines
// several macros whose names collide with OpenSSL's typedefs of the same name;
// undefining them is the standard workaround for using both in one TU.
#include <windows.h>
#include <wincrypt.h>
#undef X509_NAME
#undef X509_EXTENSIONS
#undef PKCS7_ISSUER_AND_SERIAL
#undef PKCS7_SIGNER_INFO
#undef OCSP_REQUEST
#undef OCSP_RESPONSE
#endif

#include <cstdlib>

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

#include "mdt/util/log.hpp"
#include "mdt/util/metrics.hpp"

namespace beast     = boost::beast;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = net::ssl;
using tcp           = net::ip::tcp;

namespace mdt::ingestion {

namespace {

// Populate `ctx` with trusted root CAs.
//
// The obvious one-liner here is ctx.set_default_verify_paths(), and on Linux
// that is the right answer. On Windows it is a trap: it only consults OpenSSL's
// compile-time OPENSSLDIR, which for the MSYS2 build is /ucrt64/etc/ssl/certs --
// a directory that ships EMPTY. The result is not a loud misconfiguration error
// but every handshake failing with "certificate verify failed", which reads like
// a problem with the exchange rather than with us.
//
// So on Windows we go to the actual OS trust store ("ROOT") through CryptoAPI
// and hand the certificates to OpenSSL ourselves. This is also what the user
// expects "verify against the OS trust store" to mean: certs stay in sync with
// Windows Update, and no CA bundle has to be shipped next to the binary.
//
// SSL_CERT_FILE is honoured first on every platform so a pinned or corporate
// bundle can be supplied without a rebuild.
void load_trust_store(ssl::context& ctx) {
    if (const char* ca_file = std::getenv("SSL_CERT_FILE"); ca_file && *ca_file) {
        boost::system::error_code ec;
        ctx.load_verify_file(ca_file, ec);
        if (!ec) {
            util::log_debug("TLS: trust store from SSL_CERT_FILE=%s", ca_file);
            return;
        }
        util::log_warn("TLS: SSL_CERT_FILE=%s unusable (%s), falling back",
                       ca_file, ec.message().c_str());
    }

#ifdef _WIN32
    HCERTSTORE sys_store = ::CertOpenSystemStoreW(0, L"ROOT");
    if (sys_store) {
        X509_STORE* ossl_store = ::SSL_CTX_get_cert_store(ctx.native_handle());
        int         loaded     = 0;

        PCCERT_CONTEXT cert = nullptr;
        while ((cert = ::CertEnumCertificatesInStore(sys_store, cert)) != nullptr) {
            // d2i_X509 advances the pointer it is given, so pass a copy.
            const unsigned char* der = cert->pbCertEncoded;
            X509* x = ::d2i_X509(nullptr, &der, static_cast<long>(cert->cbCertEncoded));
            if (!x) continue;
            // Duplicate roots across stores are expected; X509_STORE_add_cert
            // reports those as an error we deliberately ignore.
            if (::X509_STORE_add_cert(ossl_store, x) == 1) ++loaded;
            ::X509_free(x);
        }
        ::CertCloseStore(sys_store, 0);

        if (loaded > 0) {
            util::log_debug("TLS: loaded %d root CAs from the Windows store", loaded);
            return;
        }
        util::log_warn("TLS: Windows ROOT store held no usable CAs");
    } else {
        util::log_warn("TLS: could not open the Windows ROOT store");
    }
#endif

    // Last resort. Correct on Linux/macOS; on Windows this is the empty-directory
    // case above, so a later handshake failure is the expected outcome and the
    // warning below is the breadcrumb that explains it.
    boost::system::error_code ec;
    ctx.set_default_verify_paths(ec);
    if (ec) {
        util::log_warn("TLS: no trust store available (%s); set SSL_CERT_FILE",
                       ec.message().c_str());
    }
}

}  // namespace

bool parse_ws_url(const std::string& url, ParsedUrl& out) {
    std::string rest;
    if (url.rfind("wss://", 0) == 0) {
        out.secure = true;
        rest       = url.substr(6);
    } else if (url.rfind("ws://", 0) == 0) {
        out.secure = false;
        rest       = url.substr(5);
    } else {
        return false;
    }
    if (rest.empty()) return false;

    const std::size_t slash = rest.find('/');
    std::string hostport    = rest.substr(0, slash);
    out.target = (slash == std::string::npos) ? "/" : rest.substr(slash);
    if (out.target.empty()) out.target = "/";

    const std::size_t colon = hostport.find(':');
    if (colon == std::string::npos) {
        out.host = hostport;
        out.port = out.secure ? "443" : "80";
    } else {
        out.host = hostport.substr(0, colon);
        out.port = hostport.substr(colon + 1);
    }
    return !out.host.empty() && !out.port.empty();
}

WsClient::WsClient(std::shared_ptr<IExchangeAdapter> adapter,
                   std::vector<std::string> symbols,
                   std::function<void(core::Tick&&)> on_tick,
                   Options opts)
    : adapter_(std::move(adapter)),
      symbols_(std::move(symbols)),
      on_tick_(std::move(on_tick)),
      opts_(opts) {}

WsClient::~WsClient() { stop(); }

void WsClient::start() {
    if (running_) return;
    running_ = true;
    thread_  = std::jthread([this](std::stop_token st) { run(st); });
}

void WsClient::stop() {
    if (!running_) return;
    running_ = false;
    thread_.request_stop();
    if (thread_.joinable()) thread_.join();
    util::log_info("WsClient[%s]: stopped", adapter_->name().c_str());
}

void WsClient::run(std::stop_token st) {
    auto backoff = opts_.initial_backoff;

    while (!st.stop_requested()) {
        session(st);  // returns when the connection dies
        if (st.stop_requested()) break;

        reconnects_.fetch_add(1, std::memory_order_relaxed);
        util::log_warn("WsClient[%s]: reconnecting in %lldms",
                       adapter_->name().c_str(), static_cast<long long>(backoff.count()));

        // Exponential backoff, capped. Sleep in short slices so a stop request
        // during a 30-second backoff does not stall shutdown for 30 seconds.
        const auto deadline = std::chrono::steady_clock::now() + backoff;
        while (!st.stop_requested() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        backoff = std::min(backoff * 2, opts_.max_backoff);
    }
}

void WsClient::session(std::stop_token st) {
    const std::string url = adapter_->ws_url(symbols_);
    ParsedUrl u;
    if (!parse_ws_url(url, u)) {
        util::log_error("WsClient[%s]: malformed URL %s", adapter_->name().c_str(), url.c_str());
        return;
    }

    try {
        net::io_context ioc;
        ssl::context    ctx(ssl::context::tlsv12_client);

        // Verify the exchange's certificate against the OS trust store. Skipping
        // this (verify_none) is the single most common shortcut in sample WS code
        // and it silently makes the connection MITM-able.
        load_trust_store(ctx);
        ctx.set_verify_mode(ssl::verify_peer);

        tcp::resolver resolver(ioc);
        websocket::stream<beast::ssl_stream<beast::tcp_stream>> ws(ioc, ctx);

        const auto results = resolver.resolve(u.host, u.port);

        beast::get_lowest_layer(ws).expires_after(std::chrono::seconds(15));
        beast::get_lowest_layer(ws).connect(results);

        // SNI. Without this the exchange's load balancer cannot pick the right
        // certificate and the TLS handshake fails with a confusing error.
        if (!SSL_set_tlsext_host_name(ws.next_layer().native_handle(), u.host.c_str())) {
            throw beast::system_error(
                beast::error_code(static_cast<int>(::ERR_get_error()),
                                  net::error::get_ssl_category()));
        }
        ws.next_layer().handshake(ssl::stream_base::client);

        // Beast's own timeout policy takes over from here; the tcp_stream timer
        // above must be released or it will fire mid-session.
        beast::get_lowest_layer(ws).expires_never();
        ws.set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));
        ws.set_option(websocket::stream_base::decorator([](websocket::request_type& req) {
            req.set(beast::http::field::user_agent, "mdt-market-stats/0.1");
        }));

        ws.handshake(u.host, u.target);

        connected_.store(true, std::memory_order_relaxed);
        util::log_info("WsClient[%s]: connected to %s", adapter_->name().c_str(), url.c_str());

        const std::string sub = adapter_->subscribe_message(symbols_);
        if (!sub.empty()) {
            ws.write(net::buffer(sub));
            util::log_debug("WsClient[%s]: sent subscribe %s",
                            adapter_->name().c_str(), sub.c_str());
        }

        // ws.read() below blocks until a frame arrives. Checking stop_requested()
        // at the top of the loop is therefore not enough on its own -- on a quiet
        // feed we would sit inside read() until Beast's idle timeout fired, making
        // Ctrl-C appear to hang for ~30s. Closing the underlying socket from the
        // stopping thread forces the pending read to fail immediately.
        //
        // Caveat worth knowing: this is a cross-thread close on a socket with an
        // operation in flight. Asio permits it (close/cancel are callable from
        // another thread), and the failing read is exactly the outcome we want,
        // but it does mean the read's error code on shutdown is arbitrary -- which
        // is why the catch block below treats any exception during stop as normal.
        std::stop_callback unblock(st, [&ws] {
            beast::error_code ec;
            beast::get_lowest_layer(ws).socket().close(ec);
        });

        beast::flat_buffer buffer;
        while (!st.stop_requested()) {
            buffer.clear();
            ws.read(buffer);

            const auto data = buffer.data();
            std::string_view msg(static_cast<const char*>(data.data()), data.size());

            if (auto tick = adapter_->parse(msg)) {
                on_tick_(std::move(*tick));
            }
        }

        // Best-effort polite close; the peer may already be gone.
        beast::error_code ec;
        ws.close(websocket::close_code::normal, ec);

    } catch (const std::exception& e) {
        // During shutdown the socket is closed out from under a pending read on
        // purpose (see the stop_callback above), so the resulting error is
        // expected, not a failure worth shouting about.
        if (st.stop_requested()) {
            util::log_debug("WsClient[%s]: session ended during shutdown",
                            adapter_->name().c_str());
        } else {
            util::log_error("WsClient[%s]: session ended: %s",
                            adapter_->name().c_str(), e.what());
        }
    }

    connected_.store(false, std::memory_order_relaxed);
}

}  // namespace mdt::ingestion
