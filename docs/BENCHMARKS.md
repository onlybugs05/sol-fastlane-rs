# sol-fastlane: Reproducible Benchmarks & Caveats

All measurements below were captured on **2026-12-26** using the installed `sol-fastlane 0.1.0` binary (`cargo install --git https://github.com/onlybugs05/sol-fastlane-rs sol-fastlane-cli`). Previous synthetic simulation tables have been removed.

> Live network numbers vary by geography, ISP peering, and Solana RPC load. The loopback fault-injection test measures proxy overhead and circuit-breaker behavior, not internet RTT.

---

## 1. Live Solana Mainnet-Beta (`api.mainnet-beta.solana.com`)

Proxy command:

```bash
sol-fastlane serve \
  --bind 127.0.0.1:18899 \
  --endpoints https://api.mainnet-beta.solana.com
```

Captured across slots `486132347` → `486132368`:

| Scenario | Upstream Calls | Cache Header(s) | Status | Measured Latency |
|---|---|---|---|---|
| `getLatestBlockhash` cold call | `1` | `MISS` | `200 OK` | `290.07 ms` client (`288.58 ms` `x-fastlane-rtt-ms`) |
| `getLatestBlockhash` × 10 back-to-back (within 1.5s TTL) | `0` | `HIT: 10` | `10/10 OK` | **`0.72 ms` P50** / `1.15 ms` P95 (`0.05 ms` proxy `x-fastlane-rtt-ms`) |
| `getLatestBlockhash` × 20 concurrent (after TTL expiry) | `1` | `MISS: 1, COALESCED: 19` | `20/20 OK` | **`96.60 ms` wall clock** (`95%` fewer upstream calls) |
| `getLatestBlockhash` × 50 concurrent (after TTL expiry) | `1` | `MISS: 1, COALESCED: 49` | `50/50 OK` | **`315.45 ms` wall clock** (`98%` fewer upstream calls) |
| `getSlot` cold call | `1` | `MISS` | `200 OK` | `83.59 ms` client (`82.00 ms` `x-fastlane-rtt-ms`) |
| `getSlot` × 5 back-to-back (within 250ms TTL) | `0` | `HIT: 5` | `5/5 OK` | **`1.19 ms` P50** |
| `getBalance` (uncached read) | `1` | `BYPASS` | `200 OK` | `95.34 ms` client (`94.06 ms` `x-fastlane-rtt-ms`) |

Prometheus `/metrics` snapshot immediately after the mainnet run:

```text
sol_fastlane_cluster_tip_slot 486132368
sol_fastlane_requests_total 5
sol_fastlane_failovers_total 0
sol_fastlane_cache_saved_total 83
sol_fastlane_ws_active_clients 0
sol_fastlane_ws_reconnects_total 0
sol_fastlane_ws_replayed_subs_total 0
sol_fastlane_ws_rejected_clients_total 0
sol_fastlane_endpoint_score{name="rpc-1"} 77.77
sol_fastlane_endpoint_avg_rtt_ms{name="rpc-1"} 187.59
sol_fastlane_endpoint_slot_lag{name="rpc-1"} 0
```

88 read requests were served using **5 upstream RPC calls** (`sol_fastlane_cache_saved_total 83`).

---

## 2. Controlled `429 Retry-After` Failover (Local Fault Injection)

Two local mock HTTP JSON-RPC servers were wired behind `sol-fastlane serve`:

- `rpc-1` answered health probes (`getSlot`, `getHealth`, `getVersion`) with `200 OK` so it initially ranked healthy, but returned **`HTTP 429` with `Retry-After: 10`** on `getBalance` and background `getRecentPrioritizationFees`.
- `rpc-2` returned `200 OK` on all calls.

50 sequential uncached `getBalance` calls were sent through the proxy:

| Metric | Measured Value |
|---|---|
| Requests sent / succeeded | `50 / 50` (`200 OK`) |
| `getBalance` requests hitting rate-limited `rpc-1` before cooldown | **`1`** (`1` background `getRecentPrioritizationFees` also saw `429`) |
| `getBalance` requests served by backup `rpc-2` | **`50`** |
| Total failovers across all 50 requests | **`1`** |
| Loopback client latency (P50 / P95 / max) | `2.16 ms` / `2.94 ms` / `4.80 ms` |

In the paired run with `/metrics` enabled, `rpc-1` was demoted to score `15.00` while `rpc-2` remained at `100.00` (`sol_fastlane_failovers_total 1`).

---

## 3. WebSocket Failover & Replay Tests

```bash
NO_PROXY=127.0.0.1,localhost cargo test -p sol-fastlane-proxy --lib ws_ -- --nocapture
```

Result on `2026-12-26`: **`7 passed; 0 failed; finished in 0.42s`**, covering:

- Silent subscription replay with stable virtual subscription ID preservation across upstream disconnect
- Non-colliding outbound JSON-RPC ID remapping between passthrough calls and subscribes
- `unsubscribe` rewriting from virtual ID to active upstream ID
- One-shot `signatureNotification` auto-cleanup (not replayed after failover)
- `HTTP 503` admission control at `MAX_WS_CLIENTS`
- API key rejection on unauthorized upgrade
- WS connect outcomes not polluting HTTP `avg_rtt_ms`

---

## 4. Honest Limitations & What Is Not Cached

- **Uncached by design:** `getBlock`, `getBalance`, `getAccountInfo`, `getTransaction`, `sendTransaction`, `sendBundle`, and `simulateTransaction` always bypass the cache. Only conservative short-TTL reads are cached (`getSlot` 250ms, `getBlockHeight` 400ms, `getLatestBlockhash` 1500ms, `getRecentPrioritizationFees` 1000ms, `getHealth` 2000ms, `getEpochInfo` 5000ms, `getVersion` 60s, `getGenesisHash` 3600s).
- **Multi-source quorum warning:** If your application requires independent two-provider provenance (comparing responses from two distinct providers), run one `sol-fastlane` instance per provider rather than collapsing both behind a single proxy URL.
- **WebSocket payload cap:** Upstream WebSocket frames/messages are capped at `4 MiB` (`MAX_UPSTREAM_WS_BYTES`). Full `blockSubscribe` payloads with `transactionDetails: "full"` can exceed that on busy slots.
- **Server/sidecar only:** `sol-fastlane` is a Rust HTTP/WS proxy binary, not a browser SDK.
