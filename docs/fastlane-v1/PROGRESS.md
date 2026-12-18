# fastlane-v1 Progress

## Status: Phase 1 - Not Started

## Quick Reference
- Research: `docs/fastlane-v1/RESEARCH.md`
- Implementation: `docs/fastlane-v1/IMPLEMENTATION.md`

---

## Phase Progress

### Phase 1: Harden the Original Core ("Gold" Foundation) — Week 1
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- Preserve original motto ("Sub-Millisecond RPC & DEX Route Latency Engine for Solana") and harden `sol-fastlane-core` first before adding the drop-in proxy.

#### Blockers
- (none)

---

### Phase 2: Lock-Free Pool, Config & Hedged Speed Engine — Week 2
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- (none yet)

#### Blockers
- (none)

---

### Phase 3: Drop-In JSON-RPC & WS Proxy (`sol-fastlane serve`) — Week 3
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- (none yet)

#### Blockers
- (none)

---

### Phase 4: Smart Read Caching, Singleflight & Credit Meter — Week 4
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- (none yet)

#### Blockers
- (none)

---

### Phase 5: Parallel TX Landing Engine (Fan-Out, Sender & Jito) — Week 5
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- (none yet)

#### Blockers
- (none)

---

### Phase 6: Control API, Prometheus, Alerts & Embedded UI Shell — Week 6
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- (none yet)

#### Blockers
- (none)

---

### Phase 7: Full Live Dashboard, Reproducible Benchmarks & Examples — Week 7
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- (none yet)

#### Blockers
- (none)

---

### Phase 8: Mainnet Stress Proof, Docs & Public Launch — Week 8
**Status:** Not Started

#### Tasks Completed
- (none yet)

#### Decisions Made
- (none yet)

#### Blockers
- (none)

---

## Session Log

### 2026-12-18 (Core Hardening + Production RPC Proxy Release)
- Hardened `sol-fastlane-core`:
  - Added `redact_url()` masking query API keys, opaque path tokens, and URL basic auth at source (including `RpcProbe` error strings).
  - Added `classify_rpc_error()` + zero-retry fast-fail on deterministic simulation reverts, expired blockhashes, and already-processed transactions.
  - Added `compute_robust_cluster_tip()` outlier guard rejecting single-node bogus slot jumps.
  - Wired `WsSlotProbe` into `DynamicConnectionPool::start_ws_probes()` and fed WS jitter into scoring.
  - Fed live request outcomes, malformed-200 rejection, and HTTP 429 cooldowns (`Retry-After`) directly back into `NodeHealthTracker`.
  - Enforced `max_slot_lag`, circuit-breaker state, strict URL scheme/host validation (`try_add_endpoint`), and `redirect::Policy::none()` across HTTP clients.
  - Migrated `JupiterForecastEngine` off retired `quote-api.jup.ag/v6` to `https://api.jup.ag/swap/v1` (with `JUPITER_API_KEY` header support).
- Built new `crates/sol-fastlane-proxy` crate:
  - Drop-in JSON-RPC proxy (`POST /`) supporting single & batch requests with `X-Fastlane-*` headers and 4 MiB body limit.
  - Lock-free short-TTL read cache + RAII cancellation-safe singleflight coalescing (`dashmap` + `tokio::sync::watch`) with bounded key/value/entry limits.
  - Read-only `GET /api/v1/status` (redacted URLs), escaped Prometheus `GET /metrics`, and `GET /healthz`.
  - Optional `--api-key` / `FASTLANE_API_KEY` auth middleware with constant-time byte comparison; no wildcard CORS.
  - Graceful abort of background fee polling task on shutdown.
- Wired `sol-fastlane serve` and fixed `sol-fastlane monitor` to run continuously until Ctrl+C.
- Verification passed: `cargo fmt --all`, `cargo test --workspace --no-fail-fast` (**12 core + 9 proxy = 21/21 passing**), `cargo clippy --workspace --all-targets -- -D warnings`, `cargo build --release --bin sol-fastlane`, and live smoke test against `https://api.mainnet-beta.solana.com` (`MISS 305.42ms` -> `HIT 0.05ms`, slot `483066924`, 150 real fee samples).

---

## Files Changed
- `docs/fastlane-v1/RESEARCH.md` (created)
- `docs/fastlane-v1/IMPLEMENTATION.md` (created)
- `docs/fastlane-v1/PROGRESS.md` (created)

## Architectural Decisions
- **Single-binary Rust engine + embedded Vite/React SPA (`/ui`)**: keeps zero Node runtime for end users, preserves sub-millisecond motto, and exposes a clean `/api/v1/*` + `/ws/telemetry` + `/metrics` contract so a Next.js Cloud SaaS or Public RPC Speed Leaderboard can be added post-grant (Weeks 9+) with zero engine rewrite.
- **Core-first sequencing**: Weeks 1–2 make the original `sol-fastlane-core` library genuinely "gold" before layering the drop-in proxy, caching, TX landing fan-out, and dashboard.
- **Zero-spend-by-default TX safety**: Helius Sender / Jito bundle adapters with SOL tips remain strictly opt-in behind explicit user config.

## Lessons Learned
- Check external API endpoints before promising demos (caught retired Jupiter v6 URL during initial research).
