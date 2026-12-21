use crate::error::{FastlaneError, Result};
use crate::probe::health::NodeHealthTracker;
use crate::probe::rpc::RpcProbe;
use crate::probe::ws::WsSlotProbe;
use crate::redact::redact_url;
use crate::types::{
    CircuitState, EndpointConfig, NodeHealthScore, RoutingEvent, TxErrorKind, WsSlotSample,
};
use chrono::Utc;
use parking_lot::RwLock;
use serde_json::json;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};
use tracing::{info, warn};

const MAX_EVENT_LOG: usize = 300;
const OUTLIER_SLOT_JUMP_THRESHOLD: u64 = 50;

#[derive(Debug, Clone)]
pub struct PoolConfig {
    pub probe_interval_ms: u64,
    pub max_slot_lag: i64,
    pub failover_retries: usize,
    pub request_timeout_ms: u64,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            probe_interval_ms: 1000,
            max_slot_lag: 3,
            failover_retries: 2,
            request_timeout_ms: 3000,
        }
    }
}

/// Outcome returned from `dispatch_raw_rpc` for passthrough proxy forwarding.
#[derive(Debug, Clone)]
pub struct RawRpcOutcome {
    pub status_code: u16,
    pub body: Vec<u8>,
    pub upstream_name: String,
    pub upstream_url_redacted: String,
    pub rtt_ms: f64,
    pub failovers: u32,
    pub is_rpc_error: bool,
    pub error_kind: Option<TxErrorKind>,
}

/// Runtime pool counters exposed to status APIs and Prometheus.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PoolStats {
    pub cluster_tip_slot: u64,
    pub total_requests: u64,
    pub total_failovers: u64,
    pub total_errors: u64,
    pub active_endpoints: usize,
    pub total_endpoints: usize,
}

struct NodeEntry {
    config: EndpointConfig,
    probe: RpcProbe,
    tracker: Arc<NodeHealthTracker>,
}

/// Classifies a Solana JSON-RPC error object so deterministic reverts fail fast
/// instead of wasting latency and RPC credits on futile retries.
pub fn classify_rpc_error(err: &serde_json::Value) -> TxErrorKind {
    let code = err.get("code").and_then(|c| c.as_i64()).unwrap_or(0);
    let msg = err
        .get("message")
        .and_then(|m| m.as_str())
        .unwrap_or("")
        .to_ascii_lowercase();

    if code == -32005 || msg.contains("node is behind") {
        return TxErrorKind::NodeBehind;
    }
    if code == 429 || msg.contains("rate limit") || msg.contains("too many requests") {
        return TxErrorKind::RateLimited;
    }
    if msg.contains("blockhash not found") {
        return TxErrorKind::BlockhashExpired;
    }
    if msg.contains("already been processed") || msg.contains("already processed") {
        return TxErrorKind::AlreadyProcessed;
    }
    if code == -32002
        || msg.contains("simulation failed")
        || msg.contains("insufficient funds")
        || msg.contains("custom program error")
        || msg.contains("signature verification failure")
    {
        return TxErrorKind::DeterministicRevert;
    }
    TxErrorKind::UnknownRpc
}

/// Computes an outlier-resistant cluster tip slot. When >= 3 non-zero slots exist,
/// rejects a single node reporting an implausible jump ahead of the second-highest slot.
pub fn compute_robust_cluster_tip(mut slots: Vec<u64>) -> u64 {
    slots.retain(|s| *s > 0);
    if slots.is_empty() {
        return 0;
    }
    slots.sort_unstable();
    let max = *slots.last().unwrap();
    if slots.len() >= 3 {
        let second_highest = slots[slots.len() - 2];
        if max.saturating_sub(second_highest) > OUTLIER_SLOT_JUMP_THRESHOLD {
            return second_highest;
        }
    }
    max
}

fn parse_retry_after_ms(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let val = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let secs: f64 = val.trim().parse().ok()?;
    if secs.is_finite() && secs > 0.0 {
        Some((secs * 1000.0) as u64)
    } else {
        None
    }
}

/// Dynamic connection pool that probes upstreams over HTTP and WebSocket and routes
/// RPC requests to the healthiest low-latency node with automatic failover.
pub struct DynamicConnectionPool {
    config: PoolConfig,
    nodes: RwLock<Vec<NodeEntry>>,
    cluster_tip_slot: AtomicU64,
    total_requests: AtomicU64,
    total_failovers: AtomicU64,
    total_errors: AtomicU64,
    next_event_id: AtomicU64,
    events: RwLock<VecDeque<RoutingEvent>>,
    client: reqwest::Client,
    shutdown_tx: broadcast::Sender<()>,
}

impl DynamicConnectionPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        let (shutdown_tx, _) = broadcast::channel(8);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .redirect(reqwest::redirect::Policy::none())
            .tcp_nodelay(true)
            .pool_max_idle_per_host(32)
            .pool_idle_timeout(Duration::from_secs(90))
            .build()
            .unwrap_or_default();

        Arc::new(Self {
            config,
            nodes: RwLock::new(Vec::new()),
            cluster_tip_slot: AtomicU64::new(0),
            total_requests: AtomicU64::new(0),
            total_failovers: AtomicU64::new(0),
            total_errors: AtomicU64::new(0),
            next_event_id: AtomicU64::new(1),
            events: RwLock::new(VecDeque::with_capacity(MAX_EVENT_LOG)),
            client,
            shutdown_tx,
        })
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    /// Validates and adds an RPC endpoint, returning an error if the URL scheme or host is invalid.
    pub fn try_add_endpoint(&self, endpoint: EndpointConfig) -> Result<()> {
        if !endpoint.validate() {
            return Err(FastlaneError::ParseError(format!(
                "Invalid RPC endpoint URL: {}",
                redact_url(&endpoint.http_url)
            )));
        }
        self.add_endpoint(endpoint);
        Ok(())
    }

    /// Adds an RPC endpoint to the connection pool.
    pub fn add_endpoint(&self, endpoint: EndpointConfig) {
        let probe = RpcProbe::new(endpoint.name.clone(), endpoint.http_url.clone());
        let tracker = Arc::new(NodeHealthTracker::new(
            endpoint.name.clone(),
            endpoint.http_url.clone(),
        ));

        self.nodes.write().push(NodeEntry {
            config: endpoint,
            probe,
            tracker,
        });
    }

    /// Starts asynchronous HTTP background probing across all configured endpoints.
    pub fn start_background_probes(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let pool = Arc::clone(self);
        let mut shutdown_rx = pool.shutdown_tx.subscribe();
        let interval_ms = pool.config.probe_interval_ms;

        tokio::spawn(async move {
            info!(
                "DynamicConnectionPool background probe started (interval: {}ms)",
                interval_ms
            );
            let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));

            loop {
                tokio::select! {
                    _ = shutdown_rx.recv() => {
                        info!("DynamicConnectionPool background probe shutting down");
                        break;
                    }
                    _ = ticker.tick() => {
                        pool.probe_all_nodes().await;
                    }
                }
            }
        })
    }

    /// Connects WebSocket `slotSubscribe` probes for endpoints that expose `ws_url`.
    pub fn start_ws_probes(self: &Arc<Self>) -> Vec<tokio::task::JoinHandle<()>> {
        let entries: Vec<(EndpointConfig, Arc<NodeHealthTracker>)> = {
            let nodes = self.nodes.read();
            nodes
                .iter()
                .filter(|n| n.config.ws_url.is_some())
                .map(|n| (n.config.clone(), Arc::clone(&n.tracker)))
                .collect()
        };

        let mut handles = Vec::new();
        for (cfg, tracker) in entries {
            let Some(ws_url) = cfg.ws_url else { continue };
            let (tx, mut rx) = mpsc::channel::<WsSlotSample>(64);
            let ws_probe = WsSlotProbe::new(cfg.http_url.clone(), ws_url);
            let shutdown_rx = self.shutdown_tx.subscribe();
            handles.push(ws_probe.start_stream(tx, shutdown_rx));

            let pool = Arc::clone(self);
            handles.push(tokio::spawn(async move {
                while let Some(sample) = rx.recv().await {
                    let slot = sample.slot;
                    tracker.record_ws_sample(sample);
                    let cur = pool.cluster_tip_slot.load(Ordering::Relaxed);
                    if slot > cur && slot.saturating_sub(cur) <= OUTLIER_SLOT_JUMP_THRESHOLD {
                        pool.cluster_tip_slot.store(slot, Ordering::Relaxed);
                    }
                }
            }));
        }
        handles
    }

    /// Executes a single concurrent probe cycle across all endpoints.
    pub async fn probe_all_nodes(&self) {
        let entries: Vec<(RpcProbe, Arc<NodeHealthTracker>)> = {
            let nodes = self.nodes.read();
            nodes
                .iter()
                .map(|n| (n.probe.clone(), Arc::clone(&n.tracker)))
                .collect()
        };

        if entries.is_empty() {
            return;
        }

        let mut tasks = Vec::with_capacity(entries.len());
        for (probe, tracker) in entries {
            tasks.push(tokio::spawn(async move {
                let sample =
                    probe
                        .ping_slot()
                        .await
                        .unwrap_or_else(|e| crate::types::RpcLatencySample {
                            endpoint: probe.endpoint().to_string(),
                            timestamp: Utc::now(),
                            rtt_ms: 9999.0,
                            slot: 0,
                            commitment_ms: 9999.0,
                            is_ok: false,
                            error_msg: Some(redact_url(&e.to_string())),
                        });
                tracker.record_sample(sample);
            }));
        }

        for task in tasks {
            let _ = task.await;
        }

        let slots: Vec<u64> = {
            let nodes = self.nodes.read();
            nodes.iter().map(|n| n.tracker.last_slot()).collect()
        };
        let robust_tip = compute_robust_cluster_tip(slots);
        if robust_tip > self.cluster_tip_slot.load(Ordering::Relaxed) {
            self.cluster_tip_slot.store(robust_tip, Ordering::Relaxed);
        }
    }

    /// Returns ranked health scores with upstream URLs redacted.
    pub fn get_health_scores(&self) -> Vec<NodeHealthScore> {
        let cluster_tip = self.cluster_tip_slot.load(Ordering::Relaxed);
        let nodes = self.nodes.read();
        let mut scores: Vec<NodeHealthScore> = nodes
            .iter()
            .map(|n| {
                let mut s = n.tracker.compute_health(cluster_tip);
                s.endpoint = redact_url(&s.endpoint);
                if let Some(err) = s.last_error.take() {
                    s.last_error = Some(redact_url(&err));
                }
                s
            })
            .collect();

        scores.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    a.avg_rtt_ms
                        .partial_cmp(&b.avg_rtt_ms)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
        });

        scores
    }

    pub fn stats(&self) -> PoolStats {
        let scores = self.get_health_scores();
        let active_endpoints = scores
            .iter()
            .filter(|s| s.is_healthy && s.slot_lag <= self.config.max_slot_lag)
            .count();

        PoolStats {
            cluster_tip_slot: self.cluster_tip_slot.load(Ordering::Relaxed),
            total_requests: self.total_requests.load(Ordering::Relaxed),
            total_failovers: self.total_failovers.load(Ordering::Relaxed),
            total_errors: self.total_errors.load(Ordering::Relaxed),
            active_endpoints,
            total_endpoints: scores.len(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_event(
        &self,
        method: &str,
        upstream_name: &str,
        upstream_url: &str,
        rtt_ms: f64,
        cache_status: &str,
        failovers: u32,
        ok: bool,
        error_kind: Option<TxErrorKind>,
        error_msg: Option<String>,
    ) {
        let id = self.next_event_id.fetch_add(1, Ordering::Relaxed);
        let event = RoutingEvent {
            id,
            timestamp: Utc::now(),
            method: method.to_string(),
            upstream_name: upstream_name.to_string(),
            upstream_url: redact_url(upstream_url),
            rtt_ms,
            cache_status: cache_status.to_string(),
            failovers,
            ok,
            error_kind,
            error_msg: error_msg.map(|m| redact_url(&m)),
        };

        let mut events = self.events.write();
        if events.len() >= MAX_EVENT_LOG {
            events.pop_front();
        }
        events.push_back(event);
    }

    pub fn get_events(&self, limit: usize) -> Vec<RoutingEvent> {
        let events = self.events.read();
        events.iter().rev().take(limit).cloned().collect()
    }

    fn ranked_candidates(&self) -> Vec<(EndpointConfig, Arc<NodeHealthTracker>, NodeHealthScore)> {
        let cluster_tip = self.cluster_tip_slot.load(Ordering::Relaxed);
        let nodes = self.nodes.read();
        let mut all: Vec<(EndpointConfig, Arc<NodeHealthTracker>, NodeHealthScore)> = nodes
            .iter()
            .map(|n| {
                let health = n.tracker.compute_health(cluster_tip);
                (n.config.clone(), Arc::clone(&n.tracker), health)
            })
            .collect();

        all.sort_by(|a, b| {
            b.2.score
                .partial_cmp(&a.2.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    a.2.avg_rtt_ms
                        .partial_cmp(&b.2.avg_rtt_ms)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
        });

        let preferred: Vec<_> = all
            .iter()
            .filter(|(_, _, h)| {
                h.circuit_state != CircuitState::Open
                    && h.is_healthy
                    && h.slot_lag <= self.config.max_slot_lag
            })
            .cloned()
            .collect();

        if !preferred.is_empty() {
            return preferred;
        }

        let non_open: Vec<_> = all
            .iter()
            .filter(|(_, _, h)| h.circuit_state != CircuitState::Open)
            .cloned()
            .collect();

        if !non_open.is_empty() {
            return non_open;
        }

        all
    }

    pub fn get_best_endpoint(&self) -> Option<EndpointConfig> {
        self.ranked_candidates()
            .into_iter()
            .next()
            .map(|(c, _, _)| c)
    }

    /// Returns ranked upstream endpoints with valid `ws://` or `wss://` URLs.
    pub fn get_ranked_ws_endpoints(&self) -> Vec<EndpointConfig> {
        self.ranked_candidates()
            .into_iter()
            .map(|(c, _, _)| c)
            .filter(|c| {
                c.ws_url.as_deref().is_some_and(|raw| {
                    url::Url::parse(raw)
                        .map(|u| matches!(u.scheme(), "ws" | "wss") && u.host_str().is_some())
                        .unwrap_or(false)
                })
            })
            .collect()
    }

    /// Records a WebSocket connection/stream failure back into node health without
    /// polluting the HTTP latency sliding window with synthetic 0ms connect samples.
    pub fn record_ws_outcome(&self, http_url: &str, ok: bool, error_msg: Option<String>) {
        if ok {
            return;
        }
        let nodes = self.nodes.read();
        if let Some(entry) = nodes.iter().find(|n| n.config.http_url == http_url) {
            entry
                .tracker
                .record_ws_failure(error_msg.map(|m| redact_url(&m)));
        }
    }

    /// Dispatches raw JSON-RPC bytes to the healthiest upstream with live feedback,
    /// 429 cooldowns, malformed-200 rejection, and deterministic-revert fast-fail.
    pub async fn dispatch_raw_rpc(
        &self,
        method: &str,
        raw_body: Vec<u8>,
        is_write: bool,
    ) -> Result<RawRpcOutcome> {
        let candidates = self.ranked_candidates();
        if candidates.is_empty() {
            self.total_errors.fetch_add(1, Ordering::Relaxed);
            return Err(FastlaneError::NoHealthyEndpoints);
        }

        self.total_requests.fetch_add(1, Ordering::Relaxed);
        let max_attempts = (self.config.failover_retries + 1).min(candidates.len());
        let mut last_error: Option<FastlaneError> = None;
        let mut failovers: u32 = 0;

        for (attempt_idx, (cfg, tracker, _)) in candidates.iter().take(max_attempts).enumerate() {
            if attempt_idx > 0 {
                failovers += 1;
                self.total_failovers.fetch_add(1, Ordering::Relaxed);
            }

            let start = Instant::now();
            let resp_result = self
                .client
                .post(&cfg.http_url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(raw_body.clone())
                .send()
                .await;
            let rtt_ms = start.elapsed().as_secs_f64() * 1000.0;
            let redacted = redact_url(&cfg.http_url);

            match resp_result {
                Ok(resp) => {
                    let status = resp.status();
                    let status_code = status.as_u16();
                    let retry_after = parse_retry_after_ms(resp.headers());

                    if status_code == 429 {
                        let msg = "HTTP 429 Too Many Requests".to_string();
                        tracker.record_live_outcome(
                            rtt_ms,
                            false,
                            true,
                            retry_after,
                            Some(msg.clone()),
                        );
                        last_error = Some(FastlaneError::Rpc {
                            endpoint: redacted,
                            message: msg,
                        });
                        continue;
                    }

                    if !status.is_success() {
                        let msg = format!("HTTP error {}", status);
                        tracker.record_live_outcome(rtt_ms, false, false, None, Some(msg.clone()));
                        last_error = Some(FastlaneError::Rpc {
                            endpoint: redacted,
                            message: msg,
                        });
                        continue;
                    }

                    let bytes = match resp.bytes().await {
                        Ok(b) => b.to_vec(),
                        Err(e) => {
                            let msg = redact_url(&e.to_string());
                            tracker.record_live_outcome(
                                rtt_ms,
                                false,
                                false,
                                None,
                                Some(msg.clone()),
                            );
                            last_error = Some(FastlaneError::Rpc {
                                endpoint: redacted,
                                message: msg,
                            });
                            continue;
                        }
                    };

                    // Reject malformed non-JSON HTTP 200 responses (e.g. HTML error pages).
                    let parsed: serde_json::Value = match serde_json::from_slice(&bytes) {
                        Ok(v) => v,
                        Err(e) => {
                            let msg = format!("Invalid JSON-RPC response: {}", e);
                            tracker.record_live_outcome(
                                rtt_ms,
                                false,
                                false,
                                None,
                                Some(msg.clone()),
                            );
                            last_error = Some(FastlaneError::Rpc {
                                endpoint: redacted,
                                message: msg,
                            });
                            continue;
                        }
                    };

                    if let Some(err) = parsed.get("error") {
                        let kind = classify_rpc_error(err);
                        let err_str = redact_url(&err.to_string());

                        if kind == TxErrorKind::RateLimited {
                            tracker.record_live_outcome(
                                rtt_ms,
                                false,
                                true,
                                retry_after,
                                Some(err_str.clone()),
                            );
                        } else if kind == TxErrorKind::NodeBehind {
                            tracker.record_live_outcome(
                                rtt_ms,
                                false,
                                false,
                                None,
                                Some(err_str.clone()),
                            );
                        } else {
                            tracker.record_live_outcome(rtt_ms, true, false, None, None);
                        }

                        if is_write && !kind.should_retry() {
                            self.record_event(
                                method,
                                &cfg.name,
                                &cfg.http_url,
                                rtt_ms,
                                if failovers > 0 { "FAILOVER" } else { "BYPASS" },
                                failovers,
                                false,
                                Some(kind),
                                Some(err_str),
                            );
                            return Ok(RawRpcOutcome {
                                status_code,
                                body: bytes,
                                upstream_name: cfg.name.clone(),
                                upstream_url_redacted: redacted,
                                rtt_ms,
                                failovers,
                                is_rpc_error: true,
                                error_kind: Some(kind),
                            });
                        }

                        if kind.should_retry() && attempt_idx + 1 < max_attempts {
                            last_error = Some(FastlaneError::Rpc {
                                endpoint: redacted,
                                message: err_str,
                            });
                            continue;
                        }

                        self.record_event(
                            method,
                            &cfg.name,
                            &cfg.http_url,
                            rtt_ms,
                            if failovers > 0 { "FAILOVER" } else { "MISS" },
                            failovers,
                            false,
                            Some(kind),
                            Some(err_str),
                        );
                        return Ok(RawRpcOutcome {
                            status_code,
                            body: bytes,
                            upstream_name: cfg.name.clone(),
                            upstream_url_redacted: redacted,
                            rtt_ms,
                            failovers,
                            is_rpc_error: true,
                            error_kind: Some(kind),
                        });
                    }

                    tracker.record_live_outcome(rtt_ms, true, false, None, None);
                    self.record_event(
                        method,
                        &cfg.name,
                        &cfg.http_url,
                        rtt_ms,
                        if failovers > 0 {
                            "FAILOVER"
                        } else if is_write {
                            "BYPASS"
                        } else {
                            "MISS"
                        },
                        failovers,
                        true,
                        None,
                        None,
                    );
                    return Ok(RawRpcOutcome {
                        status_code,
                        body: bytes,
                        upstream_name: cfg.name.clone(),
                        upstream_url_redacted: redacted,
                        rtt_ms,
                        failovers,
                        is_rpc_error: false,
                        error_kind: None,
                    });
                }
                Err(e) => {
                    let msg = redact_url(&e.to_string());
                    warn!(
                        "Request to {} ({}) failed: {}. Retrying on failover node...",
                        cfg.name, redacted, msg
                    );
                    tracker.record_live_outcome(rtt_ms, false, false, None, Some(msg.clone()));
                    last_error = Some(FastlaneError::Rpc {
                        endpoint: redacted,
                        message: msg,
                    });
                }
            }
        }

        self.total_errors.fetch_add(1, Ordering::Relaxed);
        self.record_event(
            method,
            "none",
            "",
            0.0,
            "ERROR",
            failovers,
            false,
            Some(TxErrorKind::Network),
            last_error.as_ref().map(|e| e.to_string()),
        );
        Err(last_error.unwrap_or(FastlaneError::NoHealthyEndpoints))
    }

    pub async fn dispatch_rpc<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<T> {
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params
        });
        let raw = serde_json::to_vec(&payload)?;
        let is_write = matches!(method, "sendTransaction" | "sendBundle");
        let outcome = self.dispatch_raw_rpc(method, raw, is_write).await?;

        let body: serde_json::Value = serde_json::from_slice(&outcome.body)?;
        if let Some(err) = body.get("error") {
            return Err(FastlaneError::Rpc {
                endpoint: outcome.upstream_url_redacted,
                message: err.to_string(),
            });
        }

        if let Some(result_val) = body.get("result") {
            let parsed: T = serde_json::from_value(result_val.clone())?;
            Ok(parsed)
        } else {
            Err(FastlaneError::ParseError(
                "Missing result key in RPC response".to_string(),
            ))
        }
    }

    pub fn stop(&self) {
        let _ = self.shutdown_tx.send(());
    }

    pub async fn get_slot(&self) -> Result<u64> {
        self.dispatch_rpc("getSlot", json!([{"commitment": "processed"}]))
            .await
    }

    pub async fn get_latest_blockhash(&self) -> Result<String> {
        let res: serde_json::Value = self
            .dispatch_rpc("getLatestBlockhash", json!([{"commitment": "confirmed"}]))
            .await?;
        res.get("value")
            .and_then(|v| v.get("blockhash"))
            .and_then(|b| b.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| FastlaneError::ParseError("Missing blockhash in response".to_string()))
    }

    pub async fn get_balance(&self, pubkey: &str) -> Result<u64> {
        let res: serde_json::Value = self
            .dispatch_rpc("getBalance", json!([pubkey, {"commitment": "confirmed"}]))
            .await?;
        res.get("value").and_then(|v| v.as_u64()).ok_or_else(|| {
            FastlaneError::ParseError("Missing value in getBalance response".to_string())
        })
    }

    pub async fn send_transaction(&self, base64_tx: &str) -> Result<String> {
        self.dispatch_rpc(
            "sendTransaction",
            json!([
                base64_tx,
                {
                    "encoding": "base64",
                    "skipPreflight": false,
                    "preflightCommitment": "processed"
                }
            ]),
        )
        .await
    }
}
