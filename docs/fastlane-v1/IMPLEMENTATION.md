# fastlane-v1 Implementation Plan (8-Week Funded Build)

## Overview

This 8-week plan transforms `sol-fastlane-rs` into a **speed-first, drop-in Solana RPC & transaction-landing engine** with a hardened ("gold") original Rust core, ultra-fast HTTP/WS proxy, parallel TX fan-out, read caching/deduplication, embedded live web dashboard, Prometheus observability, and reproducible real-world adoption tooling.

**Guiding Rule:** Every phase delivers independently runnable, tested software — **original core hardened first (Weeks 1–2)**, then **drop-in proxy & speed moat (Weeks 3–5)**, then **embedded live UI & observability (Weeks 6–7)**, then **live mainnet proof & adoption launch (Week 8)**.

**Post-Grant Extensibility:** Because the UI communicates strictly with `/api/v1/*`, `/ws/telemetry`, and `/metrics`, you can keep building Week 9+ features (public RPC speed leaderboard, multi-tenant cloud SaaS, Yellowstone gRPC/ShredStream, regional edge relays) without rewriting the core engine.

---

## Prerequisites

- Rust 1.80+ (`cargo`, `clippy`, `rustfmt`)
- Node.js 20+ & `pnpm` (or `npm`) — only needed at build time for `dashboard/` (end users need zero Node runtime)
- Docker (for packaging & load-test verification in Weeks 7–8)
- Optional for live mainnet benchmarks (Weeks 5, 7, 8): RPC/Sender/Jupiter API keys via environment variables (`HELIUS_API_KEY`, `QUICKNODE_URL`, `TRITON_URL`, `JUPITER_API_KEY`) — **never committed to git**

---

## Target Workspace Architecture (`/app-builder` Blueprint)

```text
sol-fastlane-rs/
├── Cargo.toml                         # Workspace: core, proxy, cli
├── fastlane.example.toml              # Documented drop-in config (${ENV_VAR} secrets)
├── Dockerfile & docker-compose.yml    # One-command sidecar + Prometheus/Grafana stack
├── crates/
│   ├── sol-fastlane-core/             # "Gold" engine (library reusable in Rust apps)
│   │   └── src/
│   │       ├── config.rs              # TOML config + env expansion + URL secret redactor
│   │       ├── types.rs               # Tiers, route classes, circuit breaker, TX error kinds
│   │       ├── probe/                 # RpcProbe, WsSlotProbe (fused), NodeHealthTracker
│   │       ├── pool/                  # Lock-free arc-swap pool, hedged reads, TX fan-out
│   │       ├── fee/                   # DynamicFeeEstimator + account cache + tip floor helper
│   │       ├── dex/                   # Jupiter v1/v2 route latency & slot-window forecaster
│   │       └── tx/                    # Error classifier, retry-until-confirm, Jito/Sender adapters
│   ├── sol-fastlane-proxy/            # High-speed Axum JSON-RPC + WS drop-in proxy
│   │   └── src/
│   │       ├── server.rs              # Axum router, HTTP/2 upstream client, graceful shutdown
│   │       ├── rpc_proxy.rs           # Fast-path JSON-RPC extractor, method router, raw passthrough
│   │       ├── ws_proxy.rs            # Resilient multiplexed/failover WS subscription proxy
│   │       ├── cache.rs               # moka TTL cache + singleflight coalescing + savings meter
│   │       ├── api.rs                 # /api/v1/* REST control API + /ws/telemetry live stream
│   │       ├── metrics.rs             # Prometheus /metrics exporter
│   │       ├── alerts.rs              # Cooldown-guarded webhook alerts (Discord/Telegram/Slack)
│   │       └── ui.rs                  # rust-embed SPA handler served at /ui (feature: embed-ui)
│   └── sol-fastlane-cli/              # Unified CLI binary (`sol-fastlane`)
│       └── src/
│           ├── main.rs                # Subcommands: serve, init, probe, bench, fees, jupiter, failover, monitor
│           └── bench.rs               # Reproducible latency & landing-rate benchmark runner
├── dashboard/                         # Vite + React + TS + Tailwind SPA (embedded into /ui)
│   └── src/
│       ├── pages/                     # Overview, Endpoints, LiveFeed, Benchmarks, Integrate
│       ├── components/                # LatencyChart, HealthBadge, RouteMatrix, SnippetCopy
│       └── lib/api.ts                 # Typed client for /api/v1/* & /ws/telemetry
├── examples/
│   ├── ts-web3js/                     # Drop-in @solana/web3.js example (1-line RPC_URL swap)
│   ├── ts-kit/                        # Drop-in @solana/kit example
│   ├── python-solders/                # Drop-in Python solders example
│   └── anchor/                        # Anchor.toml + Rust example
└── docs/fastlane-v1/                  # RESEARCH.md, IMPLEMENTATION.md, PROGRESS.md
```

### Control API Contract (Frozen in Phase 6 for Post-Grant SaaS Compatibility)
- `GET  /healthz` — liveness/readiness probe
- `GET  /metrics` — Prometheus exposition format
- `GET  /api/v1/summary` — aggregate P50/P95/P99, slot tip, active route per class, cache hit rate, estimated credits saved, TX landing rate
- `GET  /api/v1/endpoints` — redacted endpoint health matrix (score, RTT, P95, WS jitter, slot lag, circuit state, 429 count, errors)
- `GET  /api/v1/events?limit=200` — recent routing, failover, cache, and TX dispatch events
- `GET  /api/v1/fees` — latest priority fee percentiles + recommended urgency tiers
- `POST /api/v1/bench/run` — trigger controlled probe/Jupiter benchmark & return JSON report
- `WS   /ws/telemetry` — push-based 250ms–1000ms snapshots + instant failover/alert events

---

## Phase Summary

| Week | Phase | Deliverable | Key Gate |
|---|---|---|---|
| **Week 1** | Phase 1: Harden the Original Core ("Gold" Foundation) | Fix every audited bug in `sol-fastlane-core`, fuse `WsSlotProbe`, migrate Jupiter API, add secret redaction | All unit + mock-upstream integration tests pass; `cargo clippy -- -D warnings` clean |
| **Week 2** | Phase 2: Lock-Free Pool, Config & Hedged Speed Engine | `fastlane.toml`, `arc-swap` hot path, method-aware routing tiers, hedged reads, continuous `monitor` CLI | Mock stress bench shows < 0.3ms routing overhead & 0% dropped requests under 30% injected failure |
| **Week 3** | Phase 3: Drop-In JSON-RPC & WS Proxy (`sol-fastlane serve`) | `sol-fastlane-proxy` crate serving `http://127.0.0.1:8899` + WS passthrough failover | Real `@solana/web3.js` / `solders` scripts run unchanged through proxy + auto-recover on upstream kill |
| **Week 4** | Phase 4: Smart Read Caching, Singleflight & Credit Meter | Per-method TTL cache (`moka`), in-flight coalescing, live credit & USD savings tracker | Burst test of 100 identical `getLatestBlockhash` calls hits upstream **1 time**; proxy P50 overhead < 1.0ms |
| **Week 5** | Phase 5: Parallel TX Landing Engine (Fan-Out, Sender & Jito) | Error-classified TX retry, multi-RPC fan-out, Helius Sender / Jito `sendBundle` (`jito-region`), confirmation tracker | Deterministic reverts fail fast (0 retries); network faults fan out cleanly; mock Sender/Jito tests pass |
| **Week 6** | Phase 6: Telemetry API, Prometheus, Alerts & Embedded UI Shell | `/api/v1/*`, `/ws/telemetry`, `/metrics`, webhook alerts, Vite/React/Tailwind SPA scaffold embedded at `/ui` | Single binary serves live `/ui` with zero Node runtime; API keys verified redacted across all outputs |
| **Week 7** | Phase 7: Full Live Dashboard, Benchmarks & Drop-In Examples | Complete 5-view dashboard, reproducible `sol-fastlane bench`, TS/Python/Anchor examples, Docker Compose stack | End-to-end demo runs locally + via `docker compose up` with live Grafana + dashboard |
| **Week 8** | Phase 8: Mainnet Stress Proof, Docs & Public Launch | Real multi-provider mainnet benchmark report, honest README overhaul, GitHub Release binaries, GHCR image, CI matrix | Fresh benchmark artifacts checked in; zero unresolved P0/P1 issues; reproducible 1-command quickstart verified |

---

## Phase 1: Harden the Original Core ("Gold" Foundation) — Week 1

### Objective
Eliminate every real bug and reliability flaw in `sol-fastlane-core` so the original Rust library is genuinely production-worthy before any proxy layer sits on top of it.

### Rationale
A fast proxy on top of a flaky scoring engine just fails faster. Fixing health scoring, WS jitter fusion, real-traffic feedback, cluster-tip poisoning, error classification, and the retired Jupiter v6 URL establishes a trustworthy foundation.

### Tasks
- [ ] Add URL secret redaction utility (`redact_url`) masking `?api-key=...`, path tokens, and basic auth for logs/errors/telemetry.
- [ ] Fix cold-start default in `NodeHealthScore` / `NodeHealthTracker`: start endpoints in `Warming` state (don't claim 100/100 before first probe), and switch to `Healthy`/`Degraded`/`Open` (circuit breaker) on real evidence.
- [ ] Fuse `WsSlotProbe` into `DynamicConnectionPool`: manage WS task lifecycles with shutdown broadcast, exponential reconnect backoff, stale-stream watchdog, and feed jitter + slot arrival directly into `NodeHealthTracker` scoring.
- [ ] Add outlier-resistant cluster tip calculation (reject single-node bogus jumps ahead of quorum when >= 3 nodes exist).
- [ ] Update `dispatch_rpc()` to enforce `max_slot_lag` and **record every live request result** (latency, 429 rate-limit cooldown with `Retry-After` support, 5xx, transport error) directly back into `NodeHealthTracker`.
- [ ] Separate `send_transaction()` error handling: classify deterministic RPC/simulation/program errors vs. transient network/429/5xx errors; never blindly retry a revert.
- [ ] Migrate `JupiterForecastEngine` default URL from retired `https://quote-api.jup.ag/v6` to `https://api.jup.ag/swap/v1`, add optional `x-api-key` header support, and add optional `swap/v2/order` benchmark method.
- [ ] Build a deterministic local HTTP/WS mock Solana RPC test server in `dev-dependencies` (supports latency injection, 429s, slot lag, bogus slot outliers, and simulation errors).

### Success Criteria
- `cargo test --workspace` passes with new unit + mock-upstream integration tests covering every bug above.
- `cargo clippy --workspace --all-targets -- -D warnings` exits 0.
- `redact_url` unit tests prove zero API key leakage for Helius, QuickNode, Alchemy, Triton, and generic `?key=`/`?token=` URLs.

### Files Likely Affected
- `crates/sol-fastlane-core/src/types.rs`
- `crates/sol-fastlane-core/src/error.rs`
- `crates/sol-fastlane-core/src/probe/health.rs`
- `crates/sol-fastlane-core/src/probe/ws.rs`
- `crates/sol-fastlane-core/src/probe/rpc.rs`
- `crates/sol-fastlane-core/src/pool/connection.rs`
- `crates/sol-fastlane-core/src/dex/jupiter.rs`
- `crates/sol-fastlane-core/src/lib.rs`
- `crates/sol-fastlane-core/Cargo.toml`

---

## Phase 2: Lock-Free Pool, Config & Hedged Speed Engine — Week 2

### Objective
Make `sol-fastlane-core` blazingly fast under concurrency with declarative `fastlane.toml` configuration, method-aware endpoint tiers, hedged critical reads, and a real continuous `monitor` mode.

### Rationale
This completes the "gold" core: predictable sub-millisecond routing decisions under heavy load with zero lock contention and full user control over which endpoints handle reads vs. heavy calls vs. writes.

### Tasks
- [ ] Add `config.rs` supporting `fastlane.toml` (`[[endpoints]]` with `tiers = ["read", "heavy", "write", "bundle"]`, `weight`, `region`, `ws_url`, `credit_cost`, `headers`, `${ENV_VAR}` substitution, and strict validation).
- [ ] Replace hot-path `RwLock` sorting with pre-ranked immutable routing snapshots via `arc-swap`, updated atomically on probe ticks or circuit-breaker transitions.
- [ ] Add HTTP/2 keep-alive connection pool tuning (`pool_max_idle_per_host`, `tcp_nodelay`, connect/request timeouts, optional `prefer_http2`).
- [ ] Add configurable **hedged reads** (optional micro-stagger: if primary read hasn't responded within e.g. `p95_cap_ms` / `40ms`, race backup read and cancel loser on first valid reply).
- [ ] Add bounded ring buffer event log (`RoutingEvent`) inside core for downstream telemetry/UI without unbounded memory growth.
- [ ] Upgrade `sol-fastlane monitor` to run continuously until Ctrl+C with live ANSI refresh (no 5-cycle exit cap) and add `sol-fastlane init` to scaffold a clean `fastlane.toml`.

### Success Criteria
- Concurrent micro-benchmark (e.g., 500 req/s against mock upstreams) demonstrates < 0.3 ms internal selection overhead and zero panics/deadlocks.
- Invalid `fastlane.toml` or missing env var produces crisp, actionable error messages (never leaking secret values).
- `sol-fastlane monitor` runs continuously and exits cleanly on SIGINT.

### Files Likely Affected
- `crates/sol-fastlane-core/src/config.rs` (new)
- `crates/sol-fastlane-core/src/pool/connection.rs`
- `crates/sol-fastlane-core/src/pool/events.rs` (new)
- `crates/sol-fastlane-core/src/lib.rs`
- `crates/sol-fastlane-cli/src/main.rs`
- `fastlane.example.toml` (new)

---

## Phase 3: Drop-In JSON-RPC & WS Proxy (`sol-fastlane serve`) — Week 3

### Objective
Ship the new `sol-fastlane-proxy` crate so **any** Solana app (TS, Python, Rust, Anchor, CLI, wallet) drops in `http://127.0.0.1:8899` (and `ws://127.0.0.1:8899`) with zero code changes.

### Rationale
This is the adoption inflection point — removing the Rust-rewrite barrier unlocks the entire Solana developer ecosystem while preserving 100% of `sol-fastlane`'s speed motto.

### Tasks
- [ ] Scaffold `crates/sol-fastlane-proxy` and add it to workspace `Cargo.toml`.
- [ ] Implement fast-path HTTP JSON-RPC handler (`POST /`) supporting both single requests and JSON-RPC batch arrays: extract only `method`/`id` for routing, forward raw body bytes when untouched.
- [ ] Classify Solana JSON-RPC methods into routing tiers (`read`, `heavy_read` e.g. `getProgramAccounts`/`getSignaturesForAddress`, `write` e.g. `sendTransaction`, `bundle` e.g. `sendBundle`/`getBundleStatuses`).
- [ ] Implement WebSocket proxy (`GET /` upgrade) with automatic upstream failover + transparent re-subscription replay (`slotSubscribe`, `accountSubscribe`, `logsSubscribe`, `signatureSubscribe`) when an upstream drops.
- [ ] Add `sol-fastlane serve --config fastlane.toml --bind 127.0.0.1:8899` command with clean startup banner showing bound URLs, loaded redacted endpoints, and active strategies.
- [ ] Add `GET /healthz` and graceful shutdown handling.

### Success Criteria
- Standard JSON-RPC calls (single + batch) and WS `slotSubscribe` work identically through `127.0.0.1:8899`.
- Killing the active mock upstream mid-stream fails over HTTP requests seamlessly AND reconnects + replays active WS subscriptions with zero manual restart.
- Optional bearer/header API key auth flag (`--proxy-api-key`) protects non-localhost deployments.

### Files Likely Affected
- `Cargo.toml`
- `crates/sol-fastlane-proxy/Cargo.toml` (new)
- `crates/sol-fastlane-proxy/src/{lib.rs,server.rs,rpc_proxy.rs,ws_proxy.rs}` (new)
- `crates/sol-fastlane-cli/Cargo.toml`
- `crates/sol-fastlane-cli/src/main.rs`

---

## Phase 4: Smart Read Caching, Singleflight & Credit Meter — Week 4

### Objective
Cut upstream RPC calls and tail latency dramatically via lock-free short-TTL response caching, in-flight request coalescing, and live credit/USD savings accounting.

### Rationale
Saving teams 30–70% of their RPC bill on read-heavy workloads makes `sol-fastlane` pay for itself on Day 1 — creating instant organic retention and word-of-mouth.

### Tasks
- [ ] Add `cache.rs` built on `moka::future::Cache` with canonicalized cache keys (`method` + normalized `params` hash).
- [ ] Ship conservative, safe default TTL policy (configurable per method in `fastlane.toml`):
  - `getSlot` (processed): 250ms | `getLatestBlockhash`: 1500ms | `getHealth`: 2000ms
  - `getEpochInfo`: 5000ms | `getGenesisHash`: 1h | `getVersion`: 60s
  - Never cache `sendTransaction`, `simulateTransaction`, `sendBundle`, or `processed` account/balance calls unless explicitly opted in.
- [ ] Enable **singleflight coalescing**: concurrent identical cache misses share a single upstream request, eliminating thundering herds on hot token launches/UI polling.
- [ ] Implement `CreditMeter` tracking cache hits, coalesced requests, upstream calls saved per method, and configurable provider credit weights / estimated USD saved.
- [ ] Add `X-Fastlane-Cache: HIT|COALESCED|MISS|BYPASS`, `X-Fastlane-Upstream`, and `X-Fastlane-RTT-Ms` debug response headers (toggleable via config, with upstream URL redacted).

### Success Criteria
- Automated burst test: 100 simultaneous `getLatestBlockhash` requests produce **1 upstream call** and 99 coalesced/cached responses.
- Proxy latency benchmark reports P50 overhead < 1.0 ms (passthrough) and sub-0.2 ms (cache HIT) on localhost.
- Write methods (`sendTransaction`, `simulateTransaction`) strictly verify `BYPASS` in integration tests.

### Files Likely Affected
- `crates/sol-fastlane-proxy/Cargo.toml`
- `crates/sol-fastlane-proxy/src/cache.rs` (new)
- `crates/sol-fastlane-proxy/src/rpc_proxy.rs`
- `crates/sol-fastlane-core/src/config.rs`

---

## Phase 5: Parallel TX Landing Engine (Fan-Out, Sender & Jito) — Week 5

### Objective
Deliver best-in-class transaction landing speed by decoupling writes from ordinary reads: parallel fan-out across staked RPCs, Helius Sender / Jito `sendBundle` adapter with `jito-region` geo-routing, dynamic tip/fee helper, and background confirmation tracking.

### Rationale
On Solana, speed isn't just reading fast — it's **landing transactions reliably during congestion**. This elevates `sol-fastlane` from "good load balancer" to "essential execution engine."

### Tasks
- [ ] Create `tx/` module in `sol-fastlane-core`:
  - `classifier.rs` — distinguishes `NetworkError`, `RateLimited`, `NodeBehind`, `BlockhashExpired`, `AlreadyProcessed`, `SimulationRevert`, `CustomProgramError`.
  - `fanout.rs` — parallel `sendTransaction` dispatch across top `N` write/staked endpoints, returning first valid signature while logging per-path ack latencies.
  - `sender.rs` — optional **Helius Sender** / **Jito Block Engine** adapter supporting `sendBundle` + `getBundleStatuses` + `jito-region` header (`nyc`, `slc`, `fra`, `ams`, `lon`, `dub`, `sgp`, `tyo`, `mainnet`). Strictly opt-in (never auto-attaches tips or spends SOL without explicit user config).
  - `tracker.rs` — optional background signature confirmation watcher (records landed slot, confirmation latency ms, dropped/expired rate).
- [ ] Wire `write` / `bundle` methods in `sol-fastlane-proxy` to `tx::fanout` and `tx::sender`.
- [ ] Add `rebroadcast` option (interval-based re-send until confirmed or blockhash slot expires — disabled if deterministic revert detected).
- [ ] Upgrade `DynamicFeeEstimator` with per-account TTL cache and recommended fee tiers (`Low`, `Medium`, `High`, `Turbo`, `MaxLanding`) exposed to both Rust callers and proxy/API.

### Success Criteria
- Integration tests prove:
  - Parallel fan-out succeeds even when 2 of 3 write RPCs drop or timeout.
  - `SimulationRevert` returns immediately with **0 redundant retries**.
  - `sendBundle` correctly injects `jito-region` header and tracks `bundle_id` via mock Block Engine.
- Zero unsolicited tip spending under default configuration.

### Files Likely Affected
- `crates/sol-fastlane-core/src/tx/{mod.rs,classifier.rs,fanout.rs,sender.rs,tracker.rs}` (new)
- `crates/sol-fastlane-core/src/fee/estimator.rs`
- `crates/sol-fastlane-proxy/src/rpc_proxy.rs`
- `crates/sol-fastlane-core/src/config.rs`

---

## Phase 6: Control API, Prometheus, Alerts & Embedded UI Shell — Week 6

### Objective
Expose the clean, versioned telemetry API (`/api/v1/*`, `/ws/telemetry`, `/metrics`), cooldown-guarded webhook alerts, and embed a working Vite + React + TypeScript + Tailwind SPA served straight from the single Rust binary at `/ui`.

### Rationale
Locking `/api/v1/*` cleanly enables both the zero-setup embedded console today AND a hosted Next.js SaaS/public leaderboard post-grant without modifying the Rust engine.

### Tasks
- [ ] Implement `metrics.rs` (Prometheus `/metrics`): request counts by method/tier/cache-status, upstream RTT histograms, slot lag gauge, WS jitter gauge, circuit-breaker state, 429 counter, TX landing rate & confirmation latency histograms, estimated credits saved.
- [ ] Implement `api.rs`: all endpoints in the frozen Control API contract above + `/ws/telemetry` push stream (250–1000ms cadence + instant failover/alert push). All responses guaranteed secret-redacted.
- [ ] Implement `alerts.rs`: configurable webhook notifier (Discord/Telegram/Slack JSON payloads) with per-alert cooldowns for `EndpointDegraded`, `RateLimitStorm`, `AllEndpointsDown`, `EndpointRecovered`.
- [ ] Scaffold `dashboard/` (Vite + React + TypeScript + Tailwind, `base: './'`, typed `src/lib/api.ts`) with live WS connection and dark precision-telemetry theme.
- [ ] Wire `ui.rs` using `rust-embed` + `mime_guess` behind Cargo feature `embed-ui` (with SPA fallback to `index.html` under `/ui/*`). Add `Justfile` / build script documenting frontend + Rust single-binary build.

### Success Criteria
- `cargo build --release --features embed-ui` produces one standalone binary serving `/ui`, `/api/v1/*`, `/ws/telemetry`, and `/metrics` with **no Node process running**.
- Prometheus `/metrics` parses cleanly with zero high-cardinality or secret labels.
- Alert webhook fires once on simulated outage and respects cooldown (no spam).

### Files Likely Affected
- `crates/sol-fastlane-proxy/src/{metrics.rs,api.rs,alerts.rs,ui.rs}` (new)
- `crates/sol-fastlane-proxy/src/server.rs`
- `crates/sol-fastlane-proxy/Cargo.toml`
- `dashboard/` (new Vite/React/TS/Tailwind app)
- `Justfile` (new)

---

## Phase 7: Full Live Dashboard, Reproducible Benchmarks & Examples — Week 7

### Objective
Turn the embedded UI into a dashboard builders actually want to keep open on a second monitor, ship a reproducible benchmark harness (`sol-fastlane bench`), package Docker Compose with pre-wired Grafana, and provide 1-line drop-in examples across major Solana stacks.

### Rationale
People adopt developer infra when they can **see it working in 60 seconds** and copy-paste it into their own stack without guessing.

### Tasks
- [ ] Complete all 5 dashboard views:
  1. **Overview / Live Router** (hero P50/P95/P99, active fastest route per tier, slot tip/spread, TX landing %, cache hit %, credits & USD saved)
  2. **Endpoint Matrix** (live health bars, sparklines, WS jitter, slot lag, circuit state, 429 count, redacted URLs)
  3. **Live Event & Failover Stream** (filterable by tier, cache hit/miss, failover, error class)
  4. **Benchmarks & Fee/Jupiter Lab** (trigger live RPC probe, fee curve P25–P99 chart, Jupiter v1/v2 quote-to-leader 400ms slot safety gauge)
  5. **Drop-In Integration** (copy-paste snippets for `@solana/web3.js`, `@solana/kit`, Python `solders`, `Anchor.toml`, `curl`)
- [ ] Build `sol-fastlane bench` CLI subcommand outputting **reproducible** JSON + Markdown tables (raw vs. proxied P50/P90/P99, failover time, cache savings, TX landing rate) + clearly label synthetic vs. live mainnet runs.
- [ ] Create runnable drop-in examples under `examples/`: `ts-web3js/`, `ts-kit/`, `python-solders/`, `anchor/`.
- [ ] Create `Dockerfile` (multi-stage: Node build -> Rust release -> minimal distroless/alpine runtime) + `docker-compose.yml` + pre-built Grafana dashboard JSON under `deploy/grafana/`.

### Success Criteria
- `docker compose up` starts proxy + `/ui` + Prometheus + Grafana cleanly with live metrics flowing immediately.
- Every view in `/ui` verified against real WS telemetry & empty/degraded/error states (no mock data baked into production UI).
- At least 2 non-Rust examples (TS + Python) execute end-to-end against local `sol-fastlane serve`.

### Files Likely Affected
- `dashboard/src/**`
- `crates/sol-fastlane-cli/src/bench.rs` (new)
- `crates/sol-fastlane-cli/src/main.rs`
- `examples/{ts-web3js,ts-kit,python-solders,anchor}/` (new)
- `Dockerfile`, `docker-compose.yml`, `deploy/grafana/` (new)

---

## Phase 8: Mainnet Stress Proof, Docs & Public Launch — Week 8

### Objective
Replace all synthetic-only claims with honest, reproducible mainnet-beta benchmark evidence, lock CI/release automation, polish documentation, and ship v1.0 ready for real users and grant sign-off.

### Rationale
Grant reviewers and experienced Solana devs trust reproducible proof over marketing badges. Shipping cross-platform binaries, Docker images, and real benchmark data maximizes Day-1 adoption.

### Tasks
- [ ] Execute controlled multi-provider mainnet-beta benchmark runs using `sol-fastlane bench` (static single RPC vs. `sol-fastlane` direct vs. `sol-fastlane` proxy + cache; plus TX landing comparison on authorized devnet/mainnet test budget). Save raw JSON + methodology in `docs/BENCHMARKS.md`.
- [ ] Add GitHub Actions CI (`test`, `clippy`, `fmt`, dashboard `typecheck` + `build`, Docker build check, automated mock proxy overhead regression test).
- [ ] Add release workflow building cross-platform binaries (Linux x86_64/arm64, macOS arm64/x86_64) + GHCR image + install script / Homebrew formula template (do not publish externally until maintainer approves tag).
- [ ] Overhaul `README.md`, `docs/ARCHITECTURE.md`, and `docs/INTEGRATION_GUIDE.md` so every command, badge, and benchmark number matches verified v1.0 reality (zero broken URLs or stale Jupiter v6 references).
- [ ] Final security & reliability audit: verify default-safe tip policy, secret redaction across logs/UI/metrics, and rate-limit/timeout behavior under chaos testing.

### Success Criteria
- Clean fresh clone follows README quickstart in < 2 minutes (`cargo` or `docker compose`).
- All CI checks green; zero unresolved critical/high bugs.
- Grant milestone report bundle ready: live demo walkthrough, verified benchmark JSON/Markdown, architecture diagram, and adoption metrics checklist.

### Files Likely Affected
- `.github/workflows/{ci.yml,release.yml}` (new)
- `README.md`
- `docs/{ARCHITECTURE.md,BENCHMARKS.md,INTEGRATION_GUIDE.md}`
- `scripts/install.sh` (new)

---

## Post-Grant Roadmap (Weeks 9+ — Built Straight on top of `/api/v1/*`)

These are intentionally out of scope for the 8-week grant so v1.0 ships sharp and on time, and every piece snaps cleanly onto the Week 6 API/engine contracts:

1. **Public Live RPC Speed Leaderboard (Next.js App):** Run geo-distributed `sol-fastlane bench` agents (US-East, EU-Central, Asia) publishing live Helius vs. Triton vs. QuickNode vs. Alchemy vs. Public latency & landing-rate rankings — huge organic traffic/SEO/Twitter adoption loop.
2. **Yellowstone gRPC / Jito ShredStream Support:** Optional ultra-low-latency streaming module inside `sol-fastlane-core` for HFT/MEV teams.
3. **Multi-Tenant Cloud Relay (Monetization Tier):** Managed hosted `fastlane` proxy with team auth, per-project API keys, SLAs, historical analytics, and anomaly alerts (billing via Stripe).
4. **Adaptive Fee & Tip Autopilot:** Feedback loop learning optimal CU price & Jito tip from actual landing latency inside the proxy's own confirmation tracker.

---

## Post-Implementation
- [ ] Documentation updates (`README.md`, `docs/ARCHITECTURE.md`, `docs/BENCHMARKS.md`, `docs/INTEGRATION_GUIDE.md`)
- [ ] Full testing strategy (unit + mock-upstream integration + burst/singleflight + chaos failover + overhead benchmark)
- [ ] Performance validation (proxy overhead P50 < 1.0ms / P99 < 2.5ms localhost; routing < 0.3ms)

## Notes
- Original project motto preserved: *Sub-Millisecond RPC & DEX Route Latency Engine for Solana*.
- Existing docs (`docs/ARCHITECTURE.md`, `docs/BENCHMARKS.md`, `docs/INTEGRATION_GUIDE.md`) remain preserved until Phase 8 updates them with verified v1.0 evidence.
- Start execution with `/build phase 1 fastlane-v1`.
