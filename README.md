# market_stats

A C++20 pipeline that ingests live trade ticks from a crypto exchange over
WebSocket, computes rolling per-symbol statistics (mean, stddev, min/max) on a
sharded worker pool, and streams snapshots to a browser dashboard over its own
WebSocket — no external charting library, no build step on the frontend.

```
Binance/Coinbase WS  →  ExchangeAdapter  →  hash(symbol)-routed queues
                                                    │
                                       StatsWorkerPool (Welford, per-symbol,
                                       zero synchronization by construction)
                                                    │
                                       Snapshotter (atomic publish)
                                                    │
                                       WsServer (Boost.Beast, async)  →  canvas frontend
```

## Build

Requires MSYS2 UCRT64 GCC (14+) and OpenSSL, both under `C:\msys64\ucrt64`.
`cmake`/`ninja` here are the pip-installed versions (`pip install cmake ninja`).

```bash
cd "C:/Users/Aditya/Downloads/market_stats"
export PATH="/c/msys64/ucrt64/bin:$PATH"
export CC=/c/msys64/ucrt64/bin/gcc.exe
export CXX=/c/msys64/ucrt64/bin/g++.exe
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build
```

> `ucrt64/bin` must be first on `PATH` for the *link* step, not just configure —
> otherwise `ld` resolves a conflicting DLL from Git Bash / pip Python and dies
> with a bare `ld returned 116` and no other message. See `HANDOFF.md` §2 if it
> happens again.

Boost (Asio + Beast) is fetched automatically via CMake `FetchContent` on first
configure (~100MB). Everything else (Catch2, simdjson, nlohmann/json,
concurrentqueue) is vendored header-only under `third_party/`, so those never
need a network fetch.

## Run

```bash
cd build
./market_stats.exe --synthetic
```

Then open `http://localhost:9001` in a browser. Drop `--synthetic` to connect
to a real exchange feed instead (`--exchange binance`, the default, or
`--exchange coinbase`). Ctrl-C shuts every stage down in reverse order and
prints final counters.

```
--exchange <binance|coinbase>  Feed to connect to (default: binance)
--symbols <a,b,c>              Comma-separated symbols
                                (default: btcusdt,ethusdt / BTC-USD,ETH-USD)
--port <n>                     HTTP + WebSocket port (default: 9001)
--workers <n>                  Stats worker threads, 0 = auto (default: 0)
--snapshot-ms <n>               Snapshot interval (default: 100)
--window-sec <n>                Rolling window length (default: 60)
--queue-cap <n>                 Per-worker queue capacity (default: 65536)
--io-threads <n>                Server I/O threads (default: 1)
--synthetic                     Generate fake ticks instead of connecting
                                 (works with no network; good for testing)
--verbose                       Debug logging
```

## Tests

```bash
./build/tests/mdt_tests.exe
```

46 test cases / 2351 assertions, Catch2 v2.

## Design notes

- **Single-writer per symbol.** `hash(symbol) % N` (FNV-1a, for cross-run
  determinism) pins each symbol to one worker forever, so `SymbolStats` needs
  zero synchronization.
- **Per-worker queues, not one shared queue** — routing happens at push time.
- **Workers publish their own snapshots** via `std::atomic<shared_ptr<const ...>>`;
  the snapshotter only ever loads immutable published vectors. An earlier draft
  had it walk each worker's live map directly, which is UB under concurrent
  insert/rehash — don't reintroduce that.
- **Client is sync Beast, server is async Beast** — one outbound socket has
  nothing to multiplex; the server, with N browser clients, does.

Full status, verified results, and the environment gotchas that cost real time
to work out are in [`HANDOFF.md`](HANDOFF.md).

## Status

Phases 1–7 of the original schema are complete and verified: scaffold →
exchange adapter → stats core → pipeline → snapshotting → WS server →
frontend. Builds clean under `-Wall -Wextra -Wpedantic`, runs live against
Binance, clean shutdown in ~107ms.

Not done: a saturating throughput benchmark (the ~3,200 ticks/s synthetic
figure is the generator's pace, not a measured ceiling), a ThreadSanitizer
pass, and phases 8–11 (config file, multi-exchange scale-out, metrics/logging
hardening, load test) — see `HANDOFF.md` §6.
