<div align="center">

# Live Market Processor

**A lock-free C++20 pipeline for live market-data statistics**

Streams trade ticks from a crypto exchange over WebSocket, computes rolling
per-symbol statistics on a sharded worker pool with zero lock contention, and
pushes live snapshots to a zero-dependency browser dashboard.

![C++](https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-3.25%2B-064F8C?logo=cmake&logoColor=white)
![Platform](https://img.shields.io/badge/platform-Windows%20%2F%20MSYS2--UCRT64-informational)
![Tests](https://img.shields.io/badge/tests-46%20passing%20%2F%202351%20assertions-brightgreen)

</div>

---

## Overview

`market_stats` ingests live trades from Binance or Coinbase, routes each tick
to a dedicated worker thread by a deterministic hash of its symbol, maintains
a running mean/stddev/min/max over a rolling time window (Welford's
algorithm), and publishes an atomic snapshot of all symbols several times a
second to any browser connected via WebSocket.

The interesting part isn't the statistics — it's the concurrency shape: no
mutex ever guards a symbol's state, because it never has more than one writer.

## Architecture

```mermaid
flowchart LR
    A["Binance / Coinbase\nWebSocket feed"] --> B["ExchangeAdapter\n(parse → Tick)"]
    B --> C{"hash(symbol) % N\nrouting"}
    C --> D1["Worker 0\nSymbolStats (Welford)"]
    C --> D2["Worker 1\nSymbolStats (Welford)"]
    C --> D3["Worker N\nSymbolStats (Welford)"]
    D1 & D2 & D3 --> E["Snapshotter\natomic publish"]
    E --> F["WsServer\n(async Boost.Beast)"]
    F --> G["Browser dashboard\n(canvas, no build step)"]
```

Each worker owns its symbols exclusively for the lifetime of the process, so
`SymbolStats` needs no synchronization at all. Workers publish their own
immutable snapshot (`std::atomic<shared_ptr<const T>>`); the snapshotter and
server only ever read published, complete data — never a struct being mutated
mid-read.

## Features

- **Two exchange adapters** (Binance, Coinbase) behind a common
  `IExchangeAdapter` interface, plus a `--synthetic` offline mode (geometric
  random walk) for demos and testing with no network dependency.
- **Sharded, lock-free stats core** — per-symbol Welford mean/variance over a
  configurable rolling window, with zero mutexes on the hot path.
- **Async WebSocket server** (Boost.Beast) broadcasting JSON snapshots to any
  number of connected browsers.
- **Live canvas dashboard** — plain HTML/CSS/JS, no CDN, no bundler.
- **Graceful shutdown** — Ctrl-C drains queues and stops every stage in strict
  reverse order of construction, in ~100ms.
- **46 Catch2 test cases / 2351 assertions**, including concurrency-sensitive
  edge cases in the rolling window and multi-producer pipeline.

## Getting started

### Prerequisites

- MSYS2 **UCRT64** toolchain — GCC 14+, OpenSSL 3.x (`pacman -S mingw-w64-ucrt-x86_64-gcc mingw-w64-ucrt-x86_64-openssl`)
- CMake 3.25+ and Ninja (the pip-installed builds work fine: `pip install cmake ninja`)
- Internet access on first configure only, to fetch Boost (Asio + Beast) via
  `FetchContent`. Everything else (Catch2, simdjson, nlohmann/json,
  concurrentqueue) is vendored under `third_party/` — no network needed for
  those.

### Build

```bash
export PATH="/c/msys64/ucrt64/bin:$PATH"
export CC=/c/msys64/ucrt64/bin/gcc.exe
export CXX=/c/msys64/ucrt64/bin/g++.exe

cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build
```

> **Windows/MSYS2 note:** `ucrt64/bin` must be first on `PATH` for the *link*
> step, or `ld` resolves a conflicting DLL pulled in from Git Bash / pip
> Python and fails with a bare `ld returned 116` and no other diagnostic. See
> [`HANDOFF.md`](HANDOFF.md) §2 for the full explanation.

### Run

```bash
cd build
./market_stats.exe --synthetic
```

Open **http://localhost:9001** in a browser. Drop `--synthetic` to connect to
a live exchange instead:

```bash
./market_stats.exe --exchange binance --symbols btcusdt,ethusdt
```

### CLI reference

| Flag | Default | Description |
|---|---|---|
| `--exchange <binance\|coinbase>` | `binance` | Feed to connect to |
| `--symbols <a,b,c>` | `btcusdt,ethusdt` / `BTC-USD,ETH-USD` | Comma-separated symbol list |
| `--port <n>` | `9001` | HTTP + WebSocket port |
| `--workers <n>` | `0` (auto) | Stats worker thread count |
| `--snapshot-ms <n>` | `100` | Snapshot publish interval |
| `--window-sec <n>` | `60` | Rolling statistics window length |
| `--queue-cap <n>` | `65536` | Per-worker queue capacity |
| `--io-threads <n>` | `1` | Server I/O thread count |
| `--synthetic` | off | Generate ticks locally, no network required |
| `--verbose` | off | Debug-level logging |

### Test

```bash
./build/tests/mdt_tests.exe
```

## Project structure

```
market_stats/
├── include/mdt/
│   ├── core/        Tick, Welford accumulator, rolling window, SymbolStats, Snapshot
│   ├── ingestion/    IExchangeAdapter, Binance/Coinbase adapters, WsClient
│   ├── stats/        Per-worker queue, StatsWorkerPool, Snapshotter
│   ├── net/          Async WsServer (Boost.Beast)
│   └── util/         Logging, metrics
├── src/              Implementations for the headers above, plus main.cpp
├── frontend/         index.html / app.js / style.css — canvas dashboard
├── tests/            Catch2 test suite
└── third_party/      Vendored header-only dependencies
```

## Design decisions

| Decision | Rationale |
|---|---|
| Hash-partitioned single-writer symbols | Eliminates all synchronization on the stats hot path — a symbol is only ever touched by one thread for the life of the process. |
| Per-worker queues instead of one shared queue | Routing happens at push time, so a tick is enqueued exactly once, to the thread that will consume it — no contention on a shared MPMC queue. |
| Workers publish their own snapshots via `atomic<shared_ptr<const T>>` | An earlier design had the snapshotter walk each worker's live map directly — undefined behavior, since a concurrent insert can trigger a rehash mid-read. Now readers only ever see complete, immutable, published data. |
| Sync Beast client, async Beast server | The outbound exchange connection is one socket with nothing to multiplex. The server fans out to N browser clients, where async I/O earns its complexity. |
| Header-only deps vendored, Boost via `FetchContent` | Avoids a disruptive `pacman -Syu` toolchain upgrade just to get Boost from MSYS2's package manager. |

## Status

Phases 1–7 of the original design are complete and verified: scaffold →
exchange adapter → stats core → pipeline → snapshotting → WS server →
frontend. The build is clean under `-Wall -Wextra -Wpedantic`, runs live
against Binance and Coinbase, and shuts down cleanly in ~107ms.

**Known gaps**, called out rather than hidden:
- No saturating throughput benchmark yet — the ~3,200 ticks/s figure quoted
  during synthetic testing is the *generator's* pace, not a measured ceiling
  (queue depth stayed near zero throughout).
- No ThreadSanitizer run — MSYS2 doesn't support TSan; this needs a pass on
  WSL/Linux before the lock-free claims above should be taken as verified
  rather than reasoned-through.
- Phases 8–11 from the original design (config file, multi-exchange
  scale-out, metrics/logging hardening, load test harness) are intentionally
  out of scope for this pass.

Full session history, verified test results, and the environment issues that
came up along the way are in [`HANDOFF.md`](HANDOFF.md).
