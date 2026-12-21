use crate::cache::{
    cache_ttl_for_method, rewrite_jsonrpc_id, CacheReservation, CacheStats, CachedResponse,
    RpcCache,
};
use crate::ws_proxy::{handle_client_ws, WsMetrics, WsStats};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State, WebSocketUpgrade};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use parking_lot::RwLock;
use serde::Serialize;
use serde_json::{json, Value};
use sol_fastlane_core::{
    DynamicConnectionPool, DynamicFeeEstimator, NodeHealthScore, PoolStats, PriorityFeePercentiles,
    RoutingEvent,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::TcpListener;
use tracing::info;

/// Maximum JSON-RPC request body accepted by the proxy (4 MiB).
pub const MAX_REQUEST_BODY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct ProxyState {
    pub pool: Arc<DynamicConnectionPool>,
    pub cache: Arc<RpcCache>,
    pub ws_metrics: Arc<WsMetrics>,
    pub fee_estimator: DynamicFeeEstimator,
    pub latest_fees: Arc<RwLock<Option<PriorityFeePercentiles>>>,
    pub api_key: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct StatusSnapshot {
    pub pool: PoolStats,
    pub cache: CacheStats,
    pub ws: WsStats,
    pub endpoints: Vec<NodeHealthScore>,
    pub events: Vec<RoutingEvent>,
    pub fees: Option<PriorityFeePercentiles>,
}

/// Escapes Prometheus label values according to the exposition format specification.
pub fn escape_prom_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_auth(expected: &Option<String>, headers: &HeaderMap) -> bool {
    let Some(ref secret) = expected else {
        return true;
    };
    if let Some(val) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        return constant_time_eq(val.as_bytes(), secret.as_bytes());
    }
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(token) = auth.strip_prefix("Bearer ") {
            return constant_time_eq(token.as_bytes(), secret.as_bytes());
        }
    }
    false
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({
            "jsonrpc": "2.0",
            "error": { "code": -32001, "message": "Unauthorized" },
            "id": null
        })),
    )
        .into_response()
}

pub fn build_router(state: ProxyState) -> Router {
    Router::new()
        .route("/", post(handle_rpc).get(handle_ws_upgrade))
        .route("/healthz", get(handle_healthz))
        .route("/metrics", get(handle_metrics))
        .route("/api/v1/status", get(handle_status))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .with_state(state)
}

async fn handle_ws_upgrade(
    State(state): State<ProxyState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if !check_auth(&state.api_key, &headers) {
        return unauthorized_response();
    }
    let Some(permit) = state.ws_metrics.try_acquire_client() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "jsonrpc": "2.0",
                "error": { "code": -32004, "message": "WebSocket client limit reached" },
                "id": null
            })),
        )
            .into_response();
    };
    let pool = Arc::clone(&state.pool);
    let metrics = Arc::clone(&state.ws_metrics);
    ws.max_message_size(crate::ws_proxy::MAX_WS_MESSAGE_BYTES)
        .max_frame_size(crate::ws_proxy::MAX_WS_MESSAGE_BYTES)
        .on_upgrade(move |socket| handle_client_ws(socket, pool, metrics, permit))
}

async fn handle_healthz(State(state): State<ProxyState>) -> impl IntoResponse {
    let stats = state.pool.stats();
    let code = if stats.total_endpoints == 0 {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    (
        code,
        Json(
            json!({ "status": if code.is_success() { "ok" } else { "no_endpoints" }, "pool": stats }),
        ),
    )
}

async fn handle_status(State(state): State<ProxyState>, headers: HeaderMap) -> Response {
    if !check_auth(&state.api_key, &headers) {
        return unauthorized_response();
    }
    Json(StatusSnapshot {
        pool: state.pool.stats(),
        cache: state.cache.stats(),
        ws: state.ws_metrics.snapshot(),
        endpoints: state.pool.get_health_scores(),
        events: state.pool.get_events(100),
        fees: state.latest_fees.read().clone(),
    })
    .into_response()
}

async fn handle_metrics(State(state): State<ProxyState>, headers: HeaderMap) -> Response {
    if !check_auth(&state.api_key, &headers) {
        return unauthorized_response();
    }

    let pool_stats = state.pool.stats();
    let cache_stats = state.cache.stats();
    let ws_stats = state.ws_metrics.snapshot();
    let endpoints = state.pool.get_health_scores();

    let mut out = String::with_capacity(1024);
    out.push_str("# HELP sol_fastlane_cluster_tip_slot Highest robust slot observed across pool\n");
    out.push_str("# TYPE sol_fastlane_cluster_tip_slot gauge\n");
    out.push_str(&format!(
        "sol_fastlane_cluster_tip_slot {}\n",
        pool_stats.cluster_tip_slot
    ));

    out.push_str("# HELP sol_fastlane_requests_total Total upstream RPC dispatches\n");
    out.push_str("# TYPE sol_fastlane_requests_total counter\n");
    out.push_str(&format!(
        "sol_fastlane_requests_total {}\n",
        pool_stats.total_requests
    ));

    out.push_str("# HELP sol_fastlane_failovers_total Total automatic failover hops\n");
    out.push_str("# TYPE sol_fastlane_failovers_total counter\n");
    out.push_str(&format!(
        "sol_fastlane_failovers_total {}\n",
        pool_stats.total_failovers
    ));

    out.push_str(
        "# HELP sol_fastlane_cache_saved_total Upstream calls avoided via cache and singleflight\n",
    );
    out.push_str("# TYPE sol_fastlane_cache_saved_total counter\n");
    out.push_str(&format!(
        "sol_fastlane_cache_saved_total {}\n",
        cache_stats.upstream_calls_saved
    ));

    out.push_str("# HELP sol_fastlane_ws_active_clients Active WebSocket proxy client sessions\n");
    out.push_str("# TYPE sol_fastlane_ws_active_clients gauge\n");
    out.push_str(&format!(
        "sol_fastlane_ws_active_clients {}\n",
        ws_stats.active_clients
    ));

    out.push_str("# HELP sol_fastlane_ws_reconnects_total Total upstream WebSocket failovers\n");
    out.push_str("# TYPE sol_fastlane_ws_reconnects_total counter\n");
    out.push_str(&format!(
        "sol_fastlane_ws_reconnects_total {}\n",
        ws_stats.reconnects_total
    ));

    out.push_str(
        "# HELP sol_fastlane_ws_replayed_subs_total Total subscriptions replayed after failover\n",
    );
    out.push_str("# TYPE sol_fastlane_ws_replayed_subs_total counter\n");
    out.push_str(&format!(
        "sol_fastlane_ws_replayed_subs_total {}\n",
        ws_stats.replayed_subs_total
    ));

    out.push_str(
        "# HELP sol_fastlane_ws_rejected_clients_total WebSocket upgrades rejected at client cap\n",
    );
    out.push_str("# TYPE sol_fastlane_ws_rejected_clients_total counter\n");
    out.push_str(&format!(
        "sol_fastlane_ws_rejected_clients_total {}\n",
        ws_stats.rejected_clients_total
    ));

    out.push_str("# HELP sol_fastlane_endpoint_score Real-time health score (0-100)\n");
    out.push_str("# TYPE sol_fastlane_endpoint_score gauge\n");
    for ep in &endpoints {
        out.push_str(&format!(
            "sol_fastlane_endpoint_score{{name=\"{}\"}} {:.2}\n",
            escape_prom_label(&ep.name),
            ep.score
        ));
    }

    out.push_str("# HELP sol_fastlane_endpoint_avg_rtt_ms Average RTT in milliseconds\n");
    out.push_str("# TYPE sol_fastlane_endpoint_avg_rtt_ms gauge\n");
    for ep in &endpoints {
        out.push_str(&format!(
            "sol_fastlane_endpoint_avg_rtt_ms{{name=\"{}\"}} {:.2}\n",
            escape_prom_label(&ep.name),
            ep.avg_rtt_ms
        ));
    }

    out.push_str("# HELP sol_fastlane_endpoint_slot_lag Slot lag behind cluster tip\n");
    out.push_str("# TYPE sol_fastlane_endpoint_slot_lag gauge\n");
    for ep in &endpoints {
        out.push_str(&format!(
            "sol_fastlane_endpoint_slot_lag{{name=\"{}\"}} {}\n",
            escape_prom_label(&ep.name),
            ep.slot_lag
        ));
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; version=0.0.4")
        .body(out.into())
        .unwrap()
}

fn attach_fastlane_headers(
    headers: &mut HeaderMap,
    cache_status: &str,
    upstream: &str,
    rtt_ms: f64,
    failovers: u32,
) {
    if let Ok(v) = HeaderValue::from_str(cache_status) {
        headers.insert("x-fastlane-cache", v);
    }
    if let Ok(v) = HeaderValue::from_str(upstream) {
        headers.insert("x-fastlane-upstream", v);
    }
    if let Ok(v) = HeaderValue::from_str(&format!("{:.2}", rtt_ms)) {
        headers.insert("x-fastlane-rtt-ms", v);
    }
    if let Ok(v) = HeaderValue::from_str(&failovers.to_string()) {
        headers.insert("x-fastlane-failovers", v);
    }
}

async fn handle_rpc(State(state): State<ProxyState>, headers: HeaderMap, body: Bytes) -> Response {
    if !check_auth(&state.api_key, &headers) {
        return unauthorized_response();
    }

    let parsed = match serde_json::from_slice::<Value>(&body) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "jsonrpc": "2.0",
                    "error": { "code": -32700, "message": format!("Parse error: {}", e) },
                    "id": null
                })),
            )
                .into_response();
        }
    };

    if parsed.is_array() {
        state.cache.record_bypass();
        return forward_uncached(&state, "batch", body.to_vec(), false, Value::Null).await;
    }

    let method = parsed
        .get("method")
        .and_then(|m| m.as_str())
        .unwrap_or("unknown");
    let req_id = parsed.get("id").cloned().unwrap_or(json!(1));
    let is_write = matches!(method, "sendTransaction" | "sendBundle");

    if let Some(ttl) = cache_ttl_for_method(method) {
        let params_key = parsed
            .get("params")
            .map(|p| p.to_string())
            .unwrap_or_default();
        let cache_key = format!("{}::{}", method, params_key);

        match state.cache.reserve(&cache_key) {
            CacheReservation::Hit(hit) => {
                let out_body = rewrite_jsonrpc_id(&hit.result_json, &req_id);
                state.pool.record_event(
                    method,
                    &hit.upstream_name,
                    &hit.upstream_url_redacted,
                    0.05,
                    "HIT",
                    0,
                    true,
                    None,
                    None,
                );
                let mut resp = Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(out_body))
                    .unwrap();
                attach_fastlane_headers(resp.headers_mut(), "HIT", &hit.upstream_name, 0.05, 0);
                return resp;
            }
            CacheReservation::Coalesce(mut rx) => {
                let wait_start = Instant::now();
                let res = loop {
                    if let Some(val) = rx.borrow().clone() {
                        break val;
                    }
                    if rx.changed().await.is_err() {
                        break Err("Singleflight leader cancelled".to_string());
                    }
                };
                let wait_ms = wait_start.elapsed().as_secs_f64() * 1000.0;
                return match res {
                    Ok(cached) => {
                        let out_body = rewrite_jsonrpc_id(&cached.result_json, &req_id);
                        state.pool.record_event(
                            method,
                            &cached.upstream_name,
                            &cached.upstream_url_redacted,
                            wait_ms,
                            "COALESCED",
                            0,
                            true,
                            None,
                            None,
                        );
                        let mut resp = Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(axum::body::Body::from(out_body))
                            .unwrap();
                        attach_fastlane_headers(
                            resp.headers_mut(),
                            "COALESCED",
                            &cached.upstream_name,
                            wait_ms,
                            0,
                        );
                        resp
                    }
                    Err(e) => (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({
                            "jsonrpc": "2.0",
                            "error": { "code": -32000, "message": e },
                            "id": req_id
                        })),
                    )
                        .into_response(),
                };
            }
            CacheReservation::Leader(guard) => {
                return match state
                    .pool
                    .dispatch_raw_rpc(method, body.to_vec(), false)
                    .await
                {
                    Ok(outcome) => {
                        if !outcome.is_rpc_error && outcome.status_code == 200 {
                            guard.finish_ok(CachedResponse {
                                result_json: outcome.body.clone(),
                                upstream_name: outcome.upstream_name.clone(),
                                upstream_url_redacted: outcome.upstream_url_redacted.clone(),
                                rtt_ms: outcome.rtt_ms,
                                expires_at: Instant::now() + ttl,
                            });
                        } else {
                            guard.finish_err("Upstream returned RPC error".to_string());
                        }
                        let mut resp = Response::builder()
                            .status(
                                StatusCode::from_u16(outcome.status_code).unwrap_or(StatusCode::OK),
                            )
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(axum::body::Body::from(outcome.body))
                            .unwrap();
                        attach_fastlane_headers(
                            resp.headers_mut(),
                            if outcome.failovers > 0 {
                                "FAILOVER"
                            } else {
                                "MISS"
                            },
                            &outcome.upstream_name,
                            outcome.rtt_ms,
                            outcome.failovers,
                        );
                        resp
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        guard.finish_err(msg.clone());
                        (
                            StatusCode::BAD_GATEWAY,
                            Json(json!({
                                "jsonrpc": "2.0",
                                "error": { "code": -32000, "message": msg },
                                "id": req_id
                            })),
                        )
                            .into_response()
                    }
                };
            }
            CacheReservation::Bypass => {}
        }
    } else {
        state.cache.record_bypass();
    }

    forward_uncached(&state, method, body.to_vec(), is_write, req_id).await
}

async fn forward_uncached(
    state: &ProxyState,
    method: &str,
    raw_body: Vec<u8>,
    is_write: bool,
    req_id: Value,
) -> Response {
    match state
        .pool
        .dispatch_raw_rpc(method, raw_body, is_write)
        .await
    {
        Ok(outcome) => {
            let mut resp = Response::builder()
                .status(StatusCode::from_u16(outcome.status_code).unwrap_or(StatusCode::OK))
                .header(header::CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(outcome.body))
                .unwrap();
            attach_fastlane_headers(
                resp.headers_mut(),
                if outcome.failovers > 0 {
                    "FAILOVER"
                } else {
                    "BYPASS"
                },
                &outcome.upstream_name,
                outcome.rtt_ms,
                outcome.failovers,
            );
            resp
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "jsonrpc": "2.0",
                "error": { "code": -32000, "message": e.to_string() },
                "id": req_id
            })),
        )
            .into_response(),
    }
}

/// Runs the production JSON-RPC proxy server until SIGINT.
pub async fn serve(bind_addr: SocketAddr, state: ProxyState) -> std::io::Result<()> {
    let app = build_router(state.clone());
    let listener = TcpListener::bind(bind_addr).await?;

    let fee_state = state.clone();
    let fee_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
        loop {
            ticker.tick().await;
            if let Some(best) = fee_state.pool.get_best_endpoint() {
                if let Ok(fees) = fee_state
                    .fee_estimator
                    .fetch_percentiles(&best.http_url, None)
                    .await
                {
                    *fee_state.latest_fees.write() = Some(fees);
                }
            }
        }
    });

    info!("sol-fastlane proxy listening on http://{}", bind_addr);

    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    fee_task.abort();
    result
}
