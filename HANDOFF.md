# market_stats — session handoff (2026-07-29)

Status snapshot for picking this up in a fresh chat.

**Current status: builds clean, 46/46 tests pass, runs live against Binance, shuts
down cleanly.** Phases 1–7 are done and verified (§4, §5a). The interview guides are
written and reconciled against the verified results (§5b). Open items are the
optional ones: a saturating load test, a TSan pass on Linux/WSL, and phases 8–11.

⚠️ **Before building, read the PATH warning in §2.**

---

## 1. Decisions already made (don't re-litigate)

| Question | Decision | Why |
|---|---|---|
| Dependency strategy | **Vendor header-only deps + FetchContent Boost** | MSYS2 `pacman` install of Boost was blocked: it requires a full `pacman -Syu` (119 packages, gcc 14.2 → 16.1) which would change the toolchain under the existing `market_processor` project. User chose to avoid that. |
| Scope this pass | **Phases 1–7** of the schema | Scaffold → adapter → stats core → pipeline → snapshotting → WS server → frontend. Phases 8–11 (config.yaml, multi-exchange scale-out, spdlog/metrics hardening, load test) are explicitly **out of scope**. |
| spdlog | **Dropped** | It's phase 10. Replaced by a small internal logger at `include/mdt/util/log.hpp` with the same leveled/format shape, so swapping spdlog in later is find-and-replace. |
| Catch2 | v2 single-header, **copied from `market_processor/tests/vendor/catch2/catch.hpp`** | MSYS2 package is named `catch`, not `catch2`; vendoring keeps the test build offline. |

### Environment facts worth not rediscovering
- Compiler: `C:\msys64\ucrt64\bin\g++.exe` (GCC 14.2.0). Set `CC`/`CXX` to the ucrt64 binaries.
- `cmake` 4.4 + `ninja` are the **pip-installed** ones under `Python312\Scripts`. They do **not** know the MSYS2 sysroot — `CMakeLists.txt` derives `OPENSSL_ROOT_DIR` from the compiler path to work around this.
- OpenSSL 3.4.0 is present in ucrt64. Boost/simdjson/nlohmann/spdlog are **not**.
- **MSYS2 mirrors were patched**: `mirror.msys2.org` was returning 403, so it is commented out in `C:\msys64\etc\pacman.d\mirrorlist.ucrt64` and `mirrorlist.msys`. Backups at `*.bak-claude`. `repo.msys2.org` works. Revert if you ever want the default back.
- Boost 1.89.0 cmake archive is cached at:
  `C:\Users\Aditya\AppData\Local\Temp\claude\C--Users-Aditya-Downloads-url-shortener\eae2311a-ebff-426e-831c-04ea1ff18948\scratchpad\boost.tar.xz`
  SHA256 `67acec02d0d118b5de9eb441f5fb707b3a1cdd884be00ca24b9a73c995511f74` (hardcoded in CMakeLists).
  **This is a temp dir and may be cleaned up** — if it's gone, just omit `-DBOOST_ARCHIVE_URL` and CMake downloads ~100MB from GitHub.

---

## 2. Build commands

> **`C:\msys64\ucrt64\bin` MUST be first on `PATH` for the link step.** Not a
> style preference — see the linker note below, it costs an hour if you skip it.

```bash
cd "C:/Users/Aditya/Downloads/market_stats" && export PATH="/c/msys64/ucrt64/bin:$PATH" && export CC=/c/msys64/ucrt64/bin/gcc.exe && export CXX=/c/msys64/ucrt64/bin/g++.exe && cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DBOOST_ARCHIVE_URL="C:/Users/Aditya/AppData/Local/Temp/claude/C--Users-Aditya-Downloads-url-shortener/eae2311a-ebff-426e-831c-04ea1ff18948/scratchpad/boost.tar.xz"
```

```bash
cd "C:/Users/Aditya/Downloads/market_stats" && export PATH="/c/msys64/ucrt64/bin:$PATH" && cmake --build build
```

### The linker failure you will otherwise hit

Symptom: `collect2.exe: error: ld returned 116 exit status`, no other message,
zero-byte output file. The exit code changes with the amount of output ld tries
to produce (116, 5, 127…), which is the tell that ld is dying rather than
diagnosing anything.

Cause: `gcc` invokes ld by its *toolchain* path,
`ucrt64/x86_64-w64-mingw32/bin/ld.exe`, not `ucrt64/bin/ld.exe`. Both are the
same binary (identical md5), but Windows resolves an exe's DLL dependencies from
its own directory first and then from `PATH`. From `ucrt64/bin` ld finds its
DLLs beside itself; from the toolchain dir it falls through to `PATH` and picks
up a conflicting copy (Git Bash and the pip Python dirs both ship candidates).
It then dies before printing anything.

Prepending `ucrt64/bin` to `PATH` makes the right DLLs win. Diagnostic trick if
this ever resurfaces: run the exact ld command line by hand from `ucrt64/bin` —
if that succeeds while the identical line under `gcc` fails, it is DLL
resolution, not your code.

```bash
cd "C:/Users/Aditya/Downloads/market_stats" && ./build/tests/mdt_tests.exe
```

```bash
cd "C:/Users/Aditya/Downloads/market_stats/build" && ./market_stats.exe --synthetic
```

---

## 3. What exists

All files below are **written**, and the whole thing **builds, tests, and runs** — see §4.

```
market_stats/
├── CMakeLists.txt                     configure verified OK
├── third_party/                       all vendored, downloaded, verified present
│   ├── catch2/catch.hpp
│   ├── concurrentqueue/{concurrentqueue,blockingconcurrentqueue,lightweightsemaphore}.h
│   ├── nlohmann/json.hpp
│   └── simdjson/{simdjson.h,simdjson.cpp}
├── include/mdt/
│   ├── core/{tick,welford,rolling_window,symbol_stats,snapshot}.hpp
│   ├── ingestion/{exchange_adapter,binance_adapter,coinbase_adapter,ws_client}.hpp
│   ├── stats/{tick_queue,worker_pool,snapshotter}.hpp
│   ├── net/ws_server.hpp
│   └── util/{log,metrics}.hpp
├── src/
│   ├── ingestion/{binance_adapter,coinbase_adapter,ws_client}.cpp
│   ├── stats/{worker_pool,snapshotter}.cpp
│   ├── net/ws_server.cpp
│   └── main.cpp
├── frontend/{index.html,app.js,style.css}    canvas chart, no CDN, no build step
└── tests/{CMakeLists.txt,test_main,test_welford,test_rolling_window,
          test_symbol_stats,test_adapters,test_pipeline}.cpp
```

### Design points worth knowing before editing
- **Single-writer per symbol.** `hash(symbol) % N` (FNV-1a, chosen over `std::hash` for cross-run determinism) pins each symbol to one worker forever. That's why `SymbolStats` has zero synchronization.
- **Per-worker queues, not one shared queue.** Routing happens at push time so a tick is enqueued exactly once to the thread that consumes it.
- **Workers publish their own partial snapshots.** An earlier draft had the snapshot thread walk each worker's `unordered_map` directly — that is UB (concurrent insert can rehash under the reader), not just a racy read. Now each worker builds its own `PartialSnapshot` on its own thread and stores it via `std::atomic<shared_ptr<const ...>>`. `collect()` only ever loads immutable published vectors. **Do not "simplify" this back.**
- **Client is sync Beast, server is async Beast.** One socket per thread has nothing to multiplex; the server does. Both choices are commented in-file.
- `mdt::net` collides with the conventional `namespace net = boost::asio` alias — `ws_server.cpp` uses `asio` instead. Already bit us once.

---

## 4. BUILD IS GREEN — verified 2026-07-29

Everything below now compiles, links, passes tests, and runs. The five fixes listed
in the previous handoff (the `mdt::net`/`boost::asio` alias collision, `using tcp`,
the `friend class Session`, `next_layer().close()`, and the `Options` default
argument) all held up. Three further problems were found and fixed:

6. **`WsClient::Options` could not stay a nested struct.** A nested class's default
   member initializers are not usable in a default argument of the *enclosing*
   class — the enclosing class is still incomplete at that point, so GCC rejected
   `Options opts = Options{}` for a second, different reason than last time.
   Hoisted to namespace scope as `WsClientOptions`, with
   `using Options = WsClientOptions;` inside the class so every existing spelling
   still works. `include/mdt/ingestion/ws_client.hpp`.

7. **The `ld returned 116` linker failure was environmental, not a code bug.**
   See the PATH note in §2. Cost the better part of an hour; the fix is one
   `export`.

8. **TLS verification failed against every exchange** — `certificate verify
   failed` on every handshake, with the reconnect backoff dutifully retrying
   forever. `ctx.set_default_verify_paths()` consults OpenSSL's compile-time
   `OPENSSLDIR`, which for MSYS2 is `/ucrt64/etc/ssl/certs` — **a directory that
   ships empty**. The old comment claimed it verified "against the OS trust
   store"; on Windows that was simply not what the call did. Replaced with
   `load_trust_store()` in `src/ingestion/ws_client.cpp`, which honours
   `SSL_CERT_FILE` first, then reads the real Windows `ROOT` store via CryptoAPI
   (`CertOpenSystemStoreW` → `d2i_X509` → `X509_STORE_add_cert`), then falls back
   to the default paths. Needed `crypt32` in `CMakeLists.txt`, and the
   `wincrypt.h`/OpenSSL macro collision needs the `#undef` block at the top of
   that file.

Notes that survived contact:
- No warnings from `-Wall -Wextra -Wpedantic` in the final build.
- `main.cpp` resolves `doc_root` as the relative path `"frontend"`, so **the binary must be run from `build/`** (CMake stages `frontend/` next to the exe via a POST_BUILD copy). Confirmed — this is real, not theoretical.
- `test_rolling_window.cpp` has a test ("stddev matches two-pass reference") whose in-test expectation recomputes the eviction rule by hand — if the window semantics are ever changed, that test needs updating in lockstep.

---

## 5. TODO after the build is green

### a. DONE — verified 2026-07-29
- [x] `./build/tests/mdt_tests.exe` — **46 test cases, 2351 assertions, all pass.**
- [x] `--synthetic` → **795,850 ticks over ~4 min, 0 dropped, 0 parse_fail**; browser chart painting and table updating live, no console errors.
- [x] `--exchange binance` → real TLS handshake succeeds (after fix 8 above), live BTCUSDT/ETHUSDT trades rendering in the browser, **0 parse_fail**.
- [x] Ctrl-C → **clean shutdown in ~107 ms**, correct order (WsClient → StatsWorkerPool → Snapshotter → WsServer), final counters printed. The `stop_callback` that closes the socket to unblock a pending `ws.read()` works: `WsClient: stopped` lands 10 ms after the signal.

**Caveat on the tick rate:** ~3,200 ticks/s in synthetic mode is the *generator's*
pace, not a measured ceiling — queue depth sat at ~0 throughout, so the workers were
never the bottleneck. A real capacity number needs a load generator that saturates
the queue. Don't quote 3,200/s as a maximum.

**Testing Ctrl-C is awkward on Windows** and cost some time. Launching from Git Bash
with `&` puts the process in a new process group where Ctrl-C is disabled, so
`GenerateConsoleCtrlEvent` is silently ignored. What works: launch via PowerShell
`Start-Process -PassThru` (gives it its own console), then from another PowerShell
`FreeConsole` → `AttachConsole(pid)` → `SetConsoleCtrlHandler(NULL, TRUE)` →
`GenerateConsoleCtrlEvent(0, 0)`.

### b. DONE — the learning-guides deliverable
Written 2026-07-29 to `C:\Users\Aditya\Downloads\learning guides\`:

- [x] **`README.md`** — index + "if the interview is tomorrow" plan.
- [x] **`LEARNING_GUIDE.md`** — codebase walkthrough in dataflow order, tied to specific files; 22 drill questions at the end.
- [x] **`ARCHITECTURE.md`** — ASCII dataflow diagram, thread inventory, complete synchronization table, backpressure stages, failure modes, latency budget, 8 named weaknesses, scaling directions.
- [x] **`INTERVIEW_QA.md`** — worked answers to all 22 drills with the likely follow-ups.
- [x] **`REQUIRED_READING.md`** — ranked by payoff/hour, with a 3.5-hour crash plan.

**Important:** the user already owns `CplusplusConcurrencyInAction_PracticalMultithreading.pdf`
*and* `Scott_Meyers_Effective_Modern_C++.pdf` in Downloads — the guides cite both by
chapter/item rather than recommending purchases.

**Reconciled 2026-07-29** — the guides were written in a parallel session while the
build was still unverified, so their "nothing has been run" caveats went stale within
the hour. `LEARNING_GUIDE.md` (honesty note), `ARCHITECTURE.md` §11.2, and
`README.md` have been rewritten against the verified results in §5a. The remaining
honest gaps, stated in all three: **no saturating throughput measurement** and **no
ThreadSanitizer run**. `ARCHITECTURE.md` §9 (latency budget) is still explicitly
labelled design-intent and stays that way until something is actually profiled.

**If anything ever does get benchmarked or TSan'd, those three files need another
pass.**

### c. Optional polish (only if asked)
- [ ] A `README.md` at the repo root (currently absent — `CMakeLists.txt` references nothing missing, but there's no usage doc besides `--help`).
- [ ] Phases 8–11 from the schema.

---

## 6. Things deliberately not done
- No `config/config.yaml` — that's phase 8. All tuning is CLI flags (`--help` lists them).
- No persistence, auth, order execution, or horizontal scaling (schema says out of scope).
- No ThreadSanitizer run. TSan is unavailable under MSYS2 (same limitation as `market_processor`); a TSan pass would need WSL/Linux. **This matters** — the lock-free design is exactly the kind of thing TSan should be pointed at before claiming it's correct.
