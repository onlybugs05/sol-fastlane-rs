<div align="center">

```text
███████╗ ██████╗ ██╗      ███████╗ █████╗ ███████╗████████╗██╗      █████╗ ███╗   ██╗███████╗
██╔════╝██╔═══██╗██║      ██╔════╝██╔══██╗██╔════╝╚══██╔══╝██║     ██╔══██╗████╗  ██║██╔════╝
███████╗██║   ██║██║█████╗█████╗  ███████║███████╗   ██║   ██║     ███████║██╔██╗ ██║█████╗  
╚════██║██║   ██║██║╚════╝██╔══╝  ██╔══██║╚════██║   ██║   ██║     ██╔══██║██║╚██╗██║██╔══╝  
███████║╚██████╔╝███████╗ ██║     ██║  ██║███████║   ██║   ███████╗██║  ██║██║ ╚████║███████╗
╚══════╝ ╚═════╝ ╚══════╝ ╚═╝     ╚═╝  ╚═╝╚══════╝   ╚═╝   ╚══════╝╚═╝  ╚═╝╚═╝  ╚═══╝╚══════╝
```

### Sub-Millisecond RPC & DEX Route Latency Engine for Solana

[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)
[![CI](https://github.com/onlybugs05/sol-fastlane-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/onlybugs05/sol-fastlane-rs/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-28%2F28%20passing-brightgreen.svg)](#testing)
[![Rust](https://img.shields.io/badge/rust-1.75%2B-orange.svg)](#)

**Drop-in HTTP + WebSocket failover proxy, singleflight read cache, and latency engine for Solana.**

[Website](https://sol-fastlane.hrushikeshjetti.tech) • [Quick Start](#-quick-start) • [Architecture](docs/ARCHITECTURE.md) • [Benchmarks](docs/BENCHMARKS.md) • [Integration Guide](docs/INTEGRATION_GUIDE.md)

<br />

![sol-fastlane live mainnet-beta capture](docs/sol-fastlane-demo.gif)

<sub>Live capture against <code>api.mainnet-beta.solana.com</code> (2026-12-23): <code>MISS 219.61ms → HIT 0.05ms</code>, 20 concurrent <code>getLatestBlockhash</code> calls coalesced to 1 upstream request, Prometheus metrics, and WS failover replay test.</sub>

</div>

---

## ⚡ The Problem: RPC Jitter & Drop Rates on Solana

In high-performance DeFi execution, MEV, and automated trading, transactions fail not because of smart contracts, but because of **brittle client-side networking**:

1. **RPC Jitter & Lag:** RPC nodes routinely drop behind the cluster tip by 2–8 slots during volatility spikes.
2. **Static Route Stalling:** Most dApps hardcode a single RPC URL. When that node degrades, all transactions stall or revert.
3. **Suboptimal Priority Fees:** Developers either underpay and get dropped during leader contention or blindly overpay static gas fees.
4. **Stale DEX Route Slippage:** DEX quotes that take >200ms to resolve arrive too late to safely land inside the ~400ms leader block window.

---

## 🛡️ The Solution: `sol-fastlane`

`sol-fastlane` is a minimal-allocation, asynchronous Rust engine and developer CLI that continuously benchmarks RPC health, measures WebSocket slot propagation jitter, and auto-routes transactions with **sub-millisecond failover**.

```text
┌────────────────────────────────────────────────────────────────────────┐
│                        sol-fastlane Architecture                       │
├────────────────────────────────────────────────────────────────────────┤
│  [Client Bot / Anchor dApp]                                            │
│        │                                                               │
│        ▼                                                               │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                    DynamicConnectionPool                         │  │
│  │  - Health-Scored Routing Matrix (0-100 score)                    │  │
│  │  - 429 Retry-After Cooldown & Automatic Failover                 │  │
│  │  - Live Outcome Feedback + Slot-Lag Gating                       │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│        │                        │                         │            │
│        ▼                        ▼                         ▼            │
│   [Primary RPC]            [Backup RPC]              [Edge RPC]        │
│   (Ping: 28ms, Lag: 0)     (Ping: 85ms, Lag: 1)      (Ping: ERR)       │
│        ▲                        ▲                         ▲            │
│        │                        │                         │            │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                     Async Background Probes                      │  │
│  │  - RpcProbe: HTTP RTT & Commitment Latency                       │  │
│  │  - WsSlotProbe: slotSubscribe Stream & Inter-Slot Jitter Tracker │  │
│  │  - DynamicFeeEstimator: Recent Block Percentiles (P25 - P99)     │  │
│  │  - JupiterForecastEngine: Quote-to-Leader Slot Window Validation │  │
│  └──────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 📊 Reproducible Benchmarks

Measured on `2026-12-26` against live `https://api.mainnet-beta.solana.com` (slot `486132347` → `486132368`) and local `429 Retry-After: 10` fault injection:

| Scenario | Upstream Calls | Client Result | Measured Latency |
|---|---|---|---|
| `getLatestBlockhash` cold `MISS` (mainnet-beta) | `1` | `200 OK` | `290.07 ms` (`288.58 ms` upstream RTT) |
| `getLatestBlockhash` × 10 warm `HIT`s (1.5s TTL) | `0` | `10/10 HIT` | **`0.72 ms` P50** / `1.15 ms` P95 (`0.05 ms` proxy RTT) |
| `getLatestBlockhash` × 20 concurrent burst (mainnet-beta) | `1` (`19` coalesced) | `20/20 OK` | **`96.60 ms` wall clock** (`95%` fewer upstream calls) |
| `getLatestBlockhash` × 50 concurrent burst (mainnet-beta) | `1` (`49` coalesced) | `50/50 OK` | **`315.45 ms` wall clock** (`98%` fewer upstream calls) |
| `getSlot` cold `MISS` → 5 warm `HIT`s (250ms TTL) | `1` | `5/5 HIT` | `83.59 ms` → **`1.19 ms` P50** |
| `getBalance` (uncached read) | `1` | `BYPASS` | `95.34 ms` (passed straight through) |
| `getBalance` × 50 w/ primary returning `429 Retry-After: 10` *(local fault injection)* | `1` to primary, `50` to backup | **`50/50 OK` (`1` failover total)** | `2.16 ms` P50 / `2.94 ms` P95 / `4.80 ms` max *(loopback)* |

*Note: `getBlock`, `getBalance`, `sendTransaction`, `sendBundle`, and `simulateTransaction` are never cached. Full methodology, Prometheus snapshot, and caveats in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).*

---

## 🚀 Quick Start

### 1. Install
**Prebuilt binary (Linux x86_64 / macOS arm64 & x86_64)** — download from [Releases](https://github.com/onlybugs05/sol-fastlane-rs/releases/latest) (with `SHA256SUMS.txt`):
```bash
# Example: Linux x86_64
curl -fsSL https://github.com/onlybugs05/sol-fastlane-rs/releases/latest/download/sol-fastlane-v0.1.0-x86_64-unknown-linux-gnu.tar.gz | tar -xz
sudo mv sol-fastlane-*/sol-fastlane /usr/local/bin/
```
Or install from source via Cargo:
```bash
cargo install --git https://github.com/onlybugs05/sol-fastlane-rs sol-fastlane-cli
```

### 2. Start the Drop-In RPC Proxy (`sol-fastlane serve`)
Point any client (`@solana/web3.js`, `@solana/kit`, Python `solders`, Anchor CLI, bots) at `http://127.0.0.1:8899` (and `ws://127.0.0.1:8899`) without rewriting networking code:
```bash
sol-fastlane serve \
  --bind 127.0.0.1:8899 \
  --endpoints "https://mainnet.helius-rpc.com/?api-key=YOUR_KEY,https://api.mainnet-beta.solana.com"
```
- **JSON-RPC Proxy:** `POST http://127.0.0.1:8899/` (single + batch requests, short-TTL read cache, cancellation-safe singleflight deduplication, 429 cooldown failover, zero-retry deterministic TX reverts, 4 MiB body limit)
- **WebSocket Proxy:** `ws://127.0.0.1:8899/` (automatic upstream failover with silent subscription replay and stable virtual subscription IDs for `slotSubscribe`, `accountSubscribe`, `logsSubscribe`, `programSubscribe`, `signatureSubscribe`, etc.; one-shot `signatureNotification` auto-cleanup; `MAX_SUBS_PER_CLIENT=256`, `1 MiB` frame cap)
- **Status JSON:** `GET http://127.0.0.1:8899/api/v1/status` (redacted upstream URLs + WS counters)
- **Prometheus Metrics:** `GET http://127.0.0.1:8899/metrics` (escaped labels + WS failover/replay gauges)
- **Health Check:** `GET http://127.0.0.1:8899/healthz`
- **Optional Auth:** pass `--api-key <SECRET>` or set `FASTLANE_API_KEY` (required recommended when binding beyond loopback)

### 3. Benchmark Multiple RPC Endpoints
Measure HTTP RTT, commitment latency, and slot lag across providers:
```bash
cargo run -p sol-fastlane-cli -- probe --endpoints "https://api.mainnet-beta.solana.com,https://rpc.ankr.com/solana" --count 3
```

### 4. Test Automatic Failover Rerouting
Simulates an immediate failover from an unreachable/degraded node to a healthy backup:
```bash
cargo run -p sol-fastlane-cli -- failover
```

### 5. Fetch Real-Time Priority Fee Percentiles
Calculates P25, P50, P75, P90, and P99 fee distributions for optimal landing:
```bash
cargo run -p sol-fastlane-cli -- fees --rpc "https://api.mainnet-beta.solana.com"
```

### 6. Benchmark DEX Route Latency
Benchmarks Jupiter Swap API v1 (`api.jup.ag/swap/v1`, optional `JUPITER_API_KEY` env var) route quote latency and verifies if execution fits in the ~400ms leader window:
```bash
cargo run -p sol-fastlane-cli -- jupiter --amount 1000000000 --iterations 5
```

---

## 💻 Rust Library Integration

Add `sol-fastlane-core` to your `Cargo.toml`:

```toml
[dependencies]
sol-fastlane-core = { git = "https://github.com/onlybugs05/sol-fastlane-rs" }
tokio = { version = "1", features = ["full"] }
```

### High-Availability Failover Client

```rust
use sol_fastlane_core::{DynamicConnectionPool, EndpointConfig, PoolConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Configure failover matrix
    let mut config = PoolConfig::default();
    config.probe_interval_ms = 1000;  // Continuous background health poll
    config.max_slot_lag = 3;          // Automatically deprecate lagging nodes
    config.failover_retries = 2;

    let pool = DynamicConnectionPool::new(config);

    // 2. Add diverse endpoints
    pool.add_endpoint(EndpointConfig::new("Primary", "https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"));
    pool.add_endpoint(EndpointConfig::new("Backup", "https://api.mainnet-beta.solana.com"));

    // 3. Start background health engine
    let _handle = pool.start_background_probes();

    // 4. Queries auto-route to the healthiest node with zero-drop failover
    let slot = pool.get_slot().await?;
    let blockhash = pool.get_latest_blockhash().await?;
    println!("Fastest RPC Slot: {}, Blockhash: {}", slot, blockhash);

    Ok(())
}
```

*See [docs/INTEGRATION_GUIDE.md](docs/INTEGRATION_GUIDE.md) for Anchor program and offchain bot integration recipes.*

---

## 🧪 Testing & Verification

Run the automated test suite covering health scoring, WebSocket jitter metrics, fee percentiles, and fail-secure behavior:

```bash
cargo test --workspace
```

Run the Anchor dApp integration reference example:

```bash
cargo run -p sol-fastlane-core --example anchor_dapp_integration
```

---

## 📚 Technical Documentation

- **[Systems Architecture & Mathematical Health Scoring](docs/ARCHITECTURE.md)**: Formulas for latency penalty, slot lag derivation, and WebSocket jitter math.
- **[Benchmark Methodology & Latency Analysis](docs/BENCHMARKS.md)**: Full stress-test results, P50/P90/P99 latency comparisons, and fee landing curves.
- **[Developer Integration Guide](docs/INTEGRATION_GUIDE.md)**: Step-by-step recipes for Anchor clients, liquidators, and trading bots.
- **[Grant Proposal & Scope](sol-fastlane-proposal.md)**: Detailed breakdown for foundation evaluators.

---

## Source-Available Engineering Kits & Free Guides

For production-tested Rust/Python perp execution engines and Solana Mobile starter kits (with full test suites and adversarial backtest reports), see **[kits.onlybugs05.xyz](https://kits.onlybugs05.xyz/)**.

- **Free SOL ↔ Lamports, Rent & Priority Fee Calculator:** [onlybugs05.xyz/tools/solana-unit-converter/](https://onlybugs05.xyz/tools/solana-unit-converter/)
- **Pure-Rust PDA & Ed25519 Curve Guide:** [onlybugs05.xyz/posts/solana-pda-ed25519-curve-check-rust/](https://onlybugs05.xyz/posts/solana-pda-ed25519-curve-check-rust/)
- **SolTerm — Pure-Rust Solana TUI & `--json` CLI:** [kits.onlybugs05.xyz/solterm-rust-solana-tui/](https://kits.onlybugs05.xyz/solterm-rust-solana-tui/)

---

## 📄 License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
