# fastlane-v1 Research

## Overview

`sol-fastlane` keeps its original core identity — **Sub-Millisecond RPC & DEX Route Latency Engine for Solana** — and elevates it from a ~1,200-LoC Rust prototype into a **production-grade, zero-rewrite speed & transaction-landing engine** that real Solana builders, trading bots, wallets, and protocol teams run every day.

The funded 8-week build (`fastlane-v1`) delivers two tightly coupled pillars:
1. **Hardened ("Gold") Original Core (`sol-fastlane-core`)** — fixes every real-world bug in probing, slot-lag scoring, WebSocket jitter integration, adaptive failover, DEX route forecasting (migrating off deprecated Jupiter v6), and priority fee intelligence.
2. **Drop-In Ultra-Fast Proxy & Live Embedded Console (`sol-fastlane-proxy` + `dashboard/`)** — exposes `http://127.0.0.1:8899` (JSON-RPC + WebSocket proxy) and `http://127.0.0.1:8899/ui` (embedded Vite/React SPA built into the single Rust binary) so TypeScript, Python, Rust, and Anchor apps get sub-millisecond routing, read caching/deduplication, parallel transaction fan-out, and real-time observability by changing **one environment variable**.

Because the dashboard talks strictly to a versioned REST/WebSocket control API (`/api/v1/*`, `/ws/telemetry`, `/metrics`), post-grant expansion (Week 9+) into a hosted multi-tenant SaaS, public RPC speed leaderboard, or regional edge network requires zero rewrite of the Rust engine.

---

## Problem Statement

Most funded Solana infra repos go unused after the grant because they solve a real problem in a way that demands too much friction from users. Today's `sol-fastlane-rs` suffers from three adoption blockers discovered during codebase audit:

### 1. Integration Friction (Rust-Only Today)
The overwhelming majority of Solana application teams ship TypeScript (`@solana/web3.js`, `@solana/kit`), Python (`solders`), or Anchor CLI tools. Requiring teams to rewrite networking into Rust to import `DynamicConnectionPool` guarantees low adoption. By contrast, a **drop-in local/Docker JSON-RPC + WS proxy** delivers instant value to every stack.

### 2. Concrete Gaps & Bugs in the Current Prototype
| Finding | Location | Real-World Impact |
|---|---|---|
| Deprecated Jupiter v6 endpoint (`https://quote-api.jup.ag/v6`) | `crates/sol-fastlane-core/src/dex/jupiter.rs:46` | Retired by Jupiter; live CLI runs fail with routing/Cloudflare errors. Must migrate to `https://api.jup.ag/swap/v1` (and optionally `v2` `/order`). |
| `WsSlotProbe` disconnected from `DynamicConnectionPool` | `crates/sol-fastlane-core/src/probe/ws.rs`, `pool/connection.rs` | WebSocket inter-slot jitter is never fed into live routing decisions or health scores. |
| `dispatch_rpc()` ignores `max_slot_lag` | `crates/sol-fastlane-core/src/pool/connection.rs:199-210` | Requests can route to lagging nodes behind the cluster tip during spikes. |
| Real traffic errors & HTTP 429s never update node health | `crates/sol-fastlane-core/src/pool/connection.rs:227-264` | When a primary starts returning 429s mid-second, the pool keeps hammering it until the next background probe cycle. |
| Unprobed nodes default to `score: 100.0`, `is_healthy: true` | `crates/sol-fastlane-core/src/types.rs:93-110`, `probe/health.rs:88-93` | Cold-start traffic routes blindly to dead endpoints before the first probe completes. |
| Raw `max()` cluster tip slot with no outlier guard | `crates/sol-fastlane-core/src/pool/connection.rs:136-143` | One misbehaving/custom RPC reporting a bogus future slot marks every healthy node as severely lagging. |
| Blind retry inside `send_transaction()` | `crates/sol-fastlane-core/src/pool/connection.rs:303-316` | Deterministic simulation reverts and contract errors are retried like network timeouts, wasting latency and RPC credits. |
| `monitor` CLI exits after 5 cycles | `crates/sol-fastlane-cli/src/main.rs:281` | Cannot be run as a real live operations monitor. |

### 3. Missing ROI Proof for Production Teams
Teams don't just buy "failover" — they actively run and star tools that measurably deliver:
- **Faster execution & higher landing rates** (parallel fan-out to staked RPCs, Helius Sender, Jito `sendBundle` with `jito-region` geo-routing, dynamic tip/CU floors).
- **Lower RPC bills** (short-TTL caching for `getLatestBlockhash` / `getSlot` / finalized calls + in-flight singleflight deduplication — live credit & USD savings counter).
- **Zero-blindness observability** (live dashboard, Prometheus `/metrics`, webhook alerts on 429/lag/failover, reproducible real-mainnet benchmarks).

---

## User Stories / Use Cases

1. **TypeScript / Next.js dApp Dev:** Sets `NEXT_PUBLIC_RPC_URL=http://127.0.0.1:8899` (or runs the Docker sidecar) with Helius + Triton + public fallback in `fastlane.toml`. Immediately eliminates 429 outages and cuts read-credit burn with zero code changes.
2. **Trading / Liquidation / Arbitrage Bot Operator:** Routes `sendTransaction` through `sol-fastlane` configured for **parallel multi-path fan-out** (staked RPC + Helius Sender + Jito Block Engine in nearest region `nyc`/`fra`/`tyo`) while keeping heavy `getProgramAccounts` reads on cheaper read-tier RPCs.
3. **Anchor / Rust Protocol Team:** Imports hardened `sol-fastlane-core` directly in Rust OR runs `sol-fastlane serve` locally during dev/CI and monitors Prometheus latency/landing-rate histograms in Grafana.
4. **Protocol Evaluator / Grant Reviewer:** Runs one command (`sol-fastlane serve --demo` or `docker compose up`) and watches live mainnet routing, failover, Jupiter v1/v2 route window checks, cache savings, and reproducible latency/landing-rate benchmarks in `/ui`.

---

## Technical Research

### Approach Options

| Option | Pros | Cons | Verdict |
|---|---|---|---|
| **A. Rust Library Only (deepen `sol-fastlane-core` only)** | Lowest initial surface area, pure Rust | Tiny adoption ceiling; excludes TS/Python/Anchor apps; hard for grant reviewers to *experience* live | Reject as sole deliverable (do as Weeks 1–2 foundation) |
| **B. Separate Next.js SaaS + Rust Proxy** | Rich web stack, easy team auth/billing | Forces users to run Node + Rust + DB just to use a fast RPC proxy; slower cold setup for grant demo | Defer hosted SaaS shell to Post-Grant (Weeks 9+) |
| **C. Single-Binary Rust Engine (`core` + `proxy` + `cli`) with Embedded Vite/React SPA (`/ui`) + Open Control API** | Keeps core speed-first; zero Node runtime for end users; instant Docker/Homebrew distribution; clean `/api/v1/*` contract lets a Next.js Cloud/Leaderboard plug in post-grant with zero Rust rewrite | Requires a lightweight frontend build step (`vite build` embedded via `rust-embed`) | **Recommended** |

### Recommended Approach

Build **Option C** in an 8-week cadence with **original core hardening first ("gold")**:
1. Keep the existing Cargo workspace and extend it cleanly:
   - `crates/sol-fastlane-core` — Hardened async engine: WS+HTTP fused health scoring, lock-free snapshot swapping (`arc-swap`), real-traffic circuit breaker, outlier-resistant cluster tip (quorum/median guard), adaptive fee & tip estimator, migrated Jupiter Swap API v1/v2 forecaster, and multi-path TX landing engine (RPC fan-out + Helius Sender / Jito `sendBundle` adapter).
   - `crates/sol-fastlane-proxy` — Ultra-low-overhead Axum + Tokio HTTP/2 JSON-RPC & WebSocket proxy with method-based routing (`read`, `heavy_read`, `write`, `bundle`), lock-free short-TTL response caching (`moka`), singleflight in-flight deduplication (`dashmap` + `tokio::sync::watch`), Prometheus `/metrics`, REST control API (`/api/v1/*`), and WS telemetry stream (`/ws/telemetry`).
   - `crates/sol-fastlane-cli` — Unified CLI: `serve` (proxy + dashboard), `init` (wizard generating `fastlane.toml`), `probe`, `bench` (reproducible JSON/Markdown latency + landing-rate harness), `fees`, `jupiter`, `failover`, and continuous live `monitor` (TUI/streaming mode).
   - `dashboard/` — Sleek Vite + React + TypeScript + Tailwind SPA embedded into the binary via `rust-embed` (with SPA fallback) and served at `/ui`. Strict speed-telemetry aesthetic: live route matrix, P50/P95/P99 latency sparklines, slot-lag & WS jitter timeline, failover event feed, TX landing rate tracker, cache hit / estimated credit savings, and interactive config/method-routing inspector.

### Required Technologies

| Layer | Choice | Rationale |
|---|---|---|
| Async Runtime & Networking | `tokio`, `reqwest` (rustls, HTTP/2 keep-alive, connection pooling), `tokio-tungstenite` | Already in workspace; tune pool idle timeouts & `tcp_nodelay` for sub-ms dispatch overhead. |
| Lock-Free Hot Path | `arc-swap` (routing table snapshots), `parking_lot` (cold writes), `dashmap` | Eliminates `RwLock` contention on every proxied RPC call. |
| Proxy Server | `axum` + `tower` + `tower-http` (compression, CORS, tracing) | Idiomatic, zero-cost-abstraction Rust HTTP/WS server; supports embedded SPA seamlessly. |
| Caching & Dedup | `moka` (future/async cache with per-entry TTL + coalescing) | Built-in thundering-herd protection / request coalescing for identical in-flight JSON-RPC reads. |
| Config & Secrets | `toml` + `serde` + env-var interpolation (`${HELIUS_API_KEY}`) | Zero secrets committed to config files; clean Docker/CI injection. |
| Observability | `metrics` + `metrics-exporter-prometheus`, `tracing` | Drop-in Grafana/Prometheus compatibility; zero extra agent needed. |
| Embedded Dashboard | Vite + React + TypeScript + Tailwind CSS + Recharts (or uPlot for ultra-fast time-series) + `rust-embed` + `mime_guess` | Single-binary deployment (`base: './'`); zero Node runtime required for end users. |
| DEX & TX Landing | Jupiter Swap API (`https://api.jup.ag/swap/v1` + optional `v2`), Helius Sender (`sendTransaction` / `sendBundle` + `jito-region` header), standard Jito Block Engine JSON-RPC | Verified current 2025/2026 Solana landing stack. |

### Data Requirements

- **Runtime (in-memory, zero DB required for core proxy):**
  - Ring buffers per endpoint: last `W` HTTP samples, WS slot samples, rolling error/429 counters, moving P50/P95/P99 latency histograms (`hdrhistogram` or sorted bounded window).
  - Route decision log (bounded ring buffer, e.g., last 500 events: timestamp, method, selected endpoint, failover chain, RTT ms, cache hit/miss, status).
  - Transaction dispatch tracker (signature, submission timestamp, paths fanned out, first confirmed slot, confirmation latency ms, landing status, error classification: `network` vs `rate_limit` vs `blockhash_expired` vs `simulation_revert`).
  - Cache & credit-savings counters (hits/misses per method, configurable provider credit weights per RPC method).
- **Optional persistent export (no external database needed):**
  - Benchmark artifacts written as JSON/Markdown (`sol-fastlane bench --out report.json`).
  - Optional webhook config (Discord/Telegram/Slack HTTP POST on state transitions: `HEALTHY -> DEGRADED`, `RATE_LIMITED`, `ALL_HEALTHY`).
- **Config (`fastlane.toml`):**
  - Never stores raw API keys in repo; supports `env = "VAR_NAME"` or `${VAR_NAME}` substitution and masks query strings (`?api-key=***`) in logs, `/api/v1/*`, and UI.

---

## UI/UX Considerations

- **Design goal:** Instant clarity in < 2 seconds — operators immediately see *which RPC is fastest right now, how many ms faster than worst/static, whether any node is lagging or 429ing, how many TXs landed, and how many credits caching saved*.
- **Views in `/ui`:**
  1. **Overview / Live Router:** Active best route badge per method class (`read`, `heavy`, `write`, `bundle`), aggregate P50/P95/P99 latency, slot tip & spread, TX landing rate %, cache hit ratio & estimated credits saved.
  2. **Endpoint Matrix:** Live table + sparklines of every configured RPC/Sender/Jito endpoint (health score, HTTP RTT, WS jitter, slot lag, 429 count, circuit-breaker state, last error — with API keys redacted).
  3. **Live Request & Failover Stream:** Filterable WS-fed feed showing routed requests, cache hits, failover hops, and simulation-vs-network error tags.
  4. **Benchmarks & Route Forecast:** Interactive trigger to run side-by-side RPC RTT probes, priority fee curve (P25–P99), and Jupiter v1/v2 quote-to-leader window checks.
  5. **Drop-In Integration Snippet:** Copy-paste snippets pre-filled with the running proxy address for `@solana/web3.js`, `@solana/kit`, Python `solders`, Anchor `Anchor.toml`, and `curl`.

---

## Integration Points

- **Existing crates preserved & upgraded:**
  - `crates/sol-fastlane-core/src/types.rs` — add `EndpointTier`, `RouteClass`, `CircuitState`, `TxErrorKind`, `TxDispatchReport`, `WsJitterStats`.
  - `crates/sol-fastlane-core/src/probe/health.rs` — integrate WS jitter penalty, `Unknown`/warming initial state, consecutive 429 exponential cooldown.
  - `crates/sol-fastlane-core/src/probe/ws.rs` — wire into `DynamicConnectionPool` with backoff + stale-stream watchdog.
  - `crates/sol-fastlane-core/src/pool/connection.rs` — `arc-swap` hot-path ranking, enforce `max_slot_lag` in `dispatch_rpc()`, outlier-resistant cluster tip, live request feedback loop, request hedging toggle for critical reads, error-classified TX dispatch.
  - `crates/sol-fastlane-core/src/dex/jupiter.rs` — migrate default URL to `https://api.jup.ag/swap/v1`, optional API key header (`x-api-key`), optional v2 `/order` support.
  - `crates/sol-fastlane-core/src/fee/estimator.rs` — add per-account percentile caching + Jito tip floor helper hook.
  - `crates/sol-fastlane-cli/src/main.rs` — preserve existing subcommands (no breaking CLI changes), fix `monitor` to run continuously with graceful Ctrl+C, add `serve`, `init`, and `bench`.
- **New workspace members:**
  - `crates/sol-fastlane-proxy` — Axum JSON-RPC/WS proxy, caching, singleflight, TX fan-out, `/metrics`, `/api/v1/*`, `/ws/telemetry`, embedded `dashboard/dist`.
  - `dashboard/` — Vite + React + TypeScript + Tailwind SPA (built into `dashboard/dist` and embedded when `--features embed-ui` is enabled).

---

## Risks and Challenges

| Risk | Mitigation |
|---|---|
| **Proxy adds overhead defeating the speed motto** | Zero-copy/minimal JSON parsing (inspect only `method` & `id` via lightweight extractor before forwarding raw body bytes on passthrough), `arc-swap` lock-free snapshot, HTTP/2 keep-alive, benchmark proxy overhead target **< 1.0 ms P50, < 2.5 ms P99** locally via automated load test. |
| **Leaking upstream API keys in UI, logs, or Prometheus labels** | Dedicated URL-redaction utility stripping `?api-key=...` and path tokens before any log, metric label, WS event, or REST response; unit tests covering Helius/QuickNode/Alchemy/Triton URL patterns. |
| **Stale cache returning bad state for DeFi apps** | Conservative opt-in/safe defaults: short TTLs only for idempotent read methods (`getSlot`: 250ms, `getLatestBlockhash`: 1500ms, `getHealth`: 2000ms, finalized block/tx lookups: longer TTL); never cache `sendTransaction`, `simulateTransaction`, or `processed` balance reads unless explicitly configured. |
| **Duplicate / conflicting TX retries causing wasted fees or unexpected errors** | Parse JSON-RPC error codes/messages to classify deterministic failures (simulation error, insufficient funds, custom program error) and immediately return them without retry; only fan-out / retry on transport failures, 429s, 5xx, or unlanded blockhash window. |
| **Single RPC reporting fake future slot poisons cluster tip** | Compute robust cluster tip using consensus/trimmed-max (reject outlier jumping > `max_slot_jump` ahead of second-highest healthy node when >= 3 nodes exist). |
| **Free/keyless API rate limits breaking demos** | Default `init` wizard supports public RPCs cleanly + optional env vars for Helius/Triton/QuickNode/Jupiter keys; built-in synthetic mock upstream server (`--demo` or `examples/`) guarantees reproducible offline CI benchmarks. |
| **Scope creep during 8-week grant** | Strict phase boundaries below: each week ships tested code + verifiable exit gate. Hosted cloud auth, multi-tenant billing, Yellowstone gRPC, and public SaaS leaderboard are explicitly parked in Post-Grant (Weeks 9+). |

---

## Open Questions

1. Which RPC providers / sender API keys will be available during Weeks 5–7 live mainnet verification (e.g., Helius free/dev key, Triton, QuickNode, Jito)? *(Plan works without paid keys via mock server + public RPCs, and auto-unlocks Sender/Jito benchmarks when keys are set.)*
2. Preferred distribution priority at Week 8 launch: Docker Hub/GHCR + GitHub Releases binaries + Homebrew tap + crates.io publish? *(Plan prepares all four configs; publishing requires maintainer credentials/approval at release time.)*
3. Desired minimum Solana tip safety cap in config for `sendBundle` / Sender fan-out tests? *(Default hard-disabled in proxy unless user explicitly configures a sender URL + opt-in policy; never silently spends SOL.)*

---

## References

- Jupiter Swap API Migration & Current Gateway (`api.jup.ag/swap/v1`, `v2`): <https://dev.jup.ag> / search verification confirming `quote-api.jup.ag/v6` retired & `lite-api.jup.ag` phased out in favor of `api.jup.ag`.
- Helius Sender & Jito `sendBundle` / `jito-region` docs: <https://www.helius.dev/docs>
- Competitive landscape: Ironforge (managed slot-aware RPC proxy), AurFlow / solrpc (open-source load balancers), Triton RPC 2.0, Jito Block Engine & ShredStream.
- Embedded SPA pattern: `rust-embed` + `axum` + Vite (`base: './'`) + `mime_guess`.
- Existing repo docs preserved untouched: [ARCHITECTURE.md](file:///home/hrushikesh/sol-fastlane-rs/docs/ARCHITECTURE.md), [BENCHMARKS.md](file:///home/hrushikesh/sol-fastlane-rs/docs/BENCHMARKS.md), [INTEGRATION_GUIDE.md](file:///home/hrushikesh/sol-fastlane-rs/docs/INTEGRATION_GUIDE.md).
