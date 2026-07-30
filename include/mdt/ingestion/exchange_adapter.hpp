#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "mdt/core/tick.hpp"

namespace mdt::ingestion {

// The single seam between "an exchange's wire format" and "our pipeline".
//
// Everything downstream of parse() speaks only in core::Tick, so adding a venue
// means writing one of these and nothing else -- the WS client, the queue, the
// worker pool, the snapshotter and the server never learn a new exchange exists.
//
// THREADING: one adapter instance is owned by exactly one ingestion thread and
// parse() is called only from that thread. Implementations may therefore keep
// mutable scratch state (reusable parse buffers) to stay allocation-free on the
// hot path, which is why parse() being const does not imply it is thread-safe.
class IExchangeAdapter {
public:
    virtual ~IExchangeAdapter() = default;

    // Human-readable venue name, used in logs.
    virtual std::string name() const = 0;

    // Full wss:// endpoint to connect to. May depend on the symbol list
    // (Binance encodes streams in the path; Coinbase does not).
    virtual std::string ws_url(const std::vector<std::string>& symbols) const = 0;

    // JSON text to send immediately after the handshake. Empty means the
    // subscription was already expressed in the URL.
    virtual std::string subscribe_message(const std::vector<std::string>& symbols) const = 0;

    // Turn one raw frame into a Tick. Returns nullopt for anything that is not a
    // trade -- heartbeats, subscription acks, errors -- which is the common case
    // and must therefore be cheap and allocation-free.
    virtual std::optional<core::Tick> parse(std::string_view raw_message) const = 0;
};

}  // namespace mdt::ingestion
