use axum::extract::ws::{CloseFrame, Message as ClientMsg, WebSocket};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sol_fastlane_core::{redact_url, DynamicConnectionPool, EndpointConfig};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message as UpstreamMsg;
use tracing::{debug, info, warn};

/// Maximum concurrent client WebSocket sessions accepted by the proxy.
pub const MAX_WS_CLIENTS: u64 = 512;
/// Maximum active subscriptions tracked per client WebSocket connection.
pub const MAX_SUBS_PER_CLIENT: usize = 256;
/// Maximum inbound client text frame/message size (1 MiB).
pub const MAX_WS_MESSAGE_BYTES: usize = 1024 * 1024;
/// Maximum upstream message/frame size (4 MiB).
const MAX_UPSTREAM_WS_BYTES: usize = 4 * 1024 * 1024;
/// Maximum pending passthrough request IDs tracked per session.
const MAX_PENDING_PASSTHROUGH: usize = 512;
/// Timeout applied when opening an upstream WebSocket connection.
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const INITIAL_BACKOFF_MS: u64 = 100;
const MAX_BACKOFF_MS: u64 = 2000;

/// Atomic counters for WebSocket proxy observability and admission control.
#[derive(Default)]
pub struct WsMetrics {
    pub active_clients: AtomicU64,
    pub rejected_clients_total: AtomicU64,
    pub reconnects_total: AtomicU64,
    pub replayed_subs_total: AtomicU64,
    pub messages_forwarded_total: AtomicU64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsStats {
    pub active_clients: u64,
    pub rejected_clients_total: u64,
    pub reconnects_total: u64,
    pub replayed_subs_total: u64,
    pub messages_forwarded_total: u64,
}

/// RAII admission permit ensuring `active_clients` always decrements on drop.
pub struct WsClientPermit {
    metrics: Arc<WsMetrics>,
}

impl Drop for WsClientPermit {
    fn drop(&mut self) {
        self.metrics.active_clients.fetch_sub(1, Ordering::Relaxed);
    }
}

impl WsMetrics {
    /// Atomically reserves a client slot up to `MAX_WS_CLIENTS`.
    pub fn try_acquire_client(self: &Arc<Self>) -> Option<WsClientPermit> {
        self.try_acquire_with_limit(MAX_WS_CLIENTS)
    }

    pub fn try_acquire_with_limit(self: &Arc<Self>, limit: u64) -> Option<WsClientPermit> {
        let mut current = self.active_clients.load(Ordering::Relaxed);
        loop {
            if current >= limit {
                self.rejected_clients_total.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            match self.active_clients.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(WsClientPermit {
                        metrics: Arc::clone(self),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub fn snapshot(&self) -> WsStats {
        WsStats {
            active_clients: self.active_clients.load(Ordering::Relaxed),
            rejected_clients_total: self.rejected_clients_total.load(Ordering::Relaxed),
            reconnects_total: self.reconnects_total.load(Ordering::Relaxed),
            replayed_subs_total: self.replayed_subs_total.load(Ordering::Relaxed),
            messages_forwarded_total: self.messages_forwarded_total.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone)]
struct ActiveSub {
    payload: Value,
    upstream_id: Option<u64>,
    pending_client_id: Option<Value>,
    client_notified: bool,
}

#[derive(Debug)]
struct PendingSub {
    virtual_id: u64,
    /// `None` on silent reconnect replays so the client never gets duplicate ACKs.
    client_id: Option<Value>,
}

/// Tracks virtual subscription IDs and remaps every outbound JSON-RPC request ID
/// (subscribe, unsubscribe, and passthrough) through a single monotonic namespace so
/// client IDs can never collide with proxy-managed replay or subscribe IDs.
struct SubTable {
    next_virtual_id: u64,
    next_req_id: u64,
    subs: HashMap<u64, ActiveSub>,
    upstream_to_virtual: HashMap<u64, u64>,
    pending_subs: HashMap<u64, PendingSub>,
    pending_passthrough: HashMap<u64, Value>,
}

impl SubTable {
    fn new() -> Self {
        Self {
            next_virtual_id: 1,
            next_req_id: 1,
            subs: HashMap::new(),
            upstream_to_virtual: HashMap::new(),
            pending_subs: HashMap::new(),
            pending_passthrough: HashMap::new(),
        }
    }

    fn alloc_req_id(&mut self) -> u64 {
        let id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1).max(1);
        id
    }

    fn register_subscribe(&mut self, mut payload: Value, client_id: Value) -> (u64, Value) {
        let virtual_id = self.next_virtual_id;
        self.next_virtual_id = self.next_virtual_id.wrapping_add(1).max(1);
        let req_id = self.alloc_req_id();

        if let Some(obj) = payload.as_object_mut() {
            obj.insert("id".to_string(), json!(req_id));
        }

        self.subs.insert(
            virtual_id,
            ActiveSub {
                payload: payload.clone(),
                upstream_id: None,
                pending_client_id: Some(client_id.clone()),
                client_notified: false,
            },
        );
        self.pending_subs.insert(
            req_id,
            PendingSub {
                virtual_id,
                client_id: Some(client_id),
            },
        );
        (virtual_id, payload)
    }

    fn register_passthrough(&mut self, mut payload: Value, client_id: Value) -> Option<Value> {
        if self.pending_passthrough.len() >= MAX_PENDING_PASSTHROUGH {
            return None;
        }
        let req_id = self.alloc_req_id();
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("id".to_string(), json!(req_id));
        }
        self.pending_passthrough.insert(req_id, client_id);
        Some(payload)
    }

    fn remove_for_unsubscribe(&mut self, virtual_id: u64) -> Option<u64> {
        self.pending_subs.retain(|_, p| p.virtual_id != virtual_id);
        if let Some(sub) = self.subs.remove(&virtual_id) {
            if let Some(up_id) = sub.upstream_id {
                self.upstream_to_virtual.remove(&up_id);
                return Some(up_id);
            }
        }
        None
    }

    fn reset_upstream_bindings(&mut self) {
        self.upstream_to_virtual.clear();
        self.pending_subs.clear();
        for sub in self.subs.values_mut() {
            sub.upstream_id = None;
        }
    }

    fn drain_pending_passthrough_errors(&mut self) -> Vec<String> {
        self.pending_passthrough
            .drain()
            .map(|(_, cid)| {
                json!({
                    "jsonrpc": "2.0",
                    "error": { "code": -32000, "message": "Upstream WebSocket disconnected" },
                    "id": cid
                })
                .to_string()
            })
            .collect()
    }

    fn build_replay_messages(&mut self) -> Vec<String> {
        let vids: Vec<u64> = self.subs.keys().copied().collect();
        let mut msgs = Vec::with_capacity(vids.len());
        for vid in vids {
            let req_id = self.alloc_req_id();
            if let Some(sub) = self.subs.get_mut(&vid) {
                let mut payload = sub.payload.clone();
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert("id".to_string(), json!(req_id));
                }
                let client_id = if sub.client_notified {
                    None
                } else {
                    sub.pending_client_id.clone()
                };
                self.pending_subs.insert(
                    req_id,
                    PendingSub {
                        virtual_id: vid,
                        client_id,
                    },
                );
                if let Ok(s) = serde_json::to_string(&payload) {
                    msgs.push(s);
                }
            }
        }
        msgs
    }

    /// Handles an incoming text message from the active upstream.
    /// Returns `Some(json_text)` to forward to the client, or `None` for silent replay ACKs.
    fn handle_upstream_text(&mut self, text: &str) -> Option<String> {
        let Ok(mut val) = serde_json::from_str::<Value>(text) else {
            return Some(text.to_string());
        };

        if let Some(req_id) = val.get("id").and_then(|v| v.as_u64()) {
            // Case 1: Subscribe response (initial or silent reconnect replay).
            if let Some(pending) = self.pending_subs.remove(&req_id) {
                if let Some(err) = val.get("error").cloned() {
                    self.subs.remove(&pending.virtual_id);
                    return pending.client_id.map(|cid| {
                        json!({
                            "jsonrpc": "2.0",
                            "error": err,
                            "id": cid
                        })
                        .to_string()
                    });
                }

                if let Some(up_sub_id) = val.get("result").and_then(|r| r.as_u64()) {
                    if let Some(sub) = self.subs.get_mut(&pending.virtual_id) {
                        if let Some(old_up) = sub.upstream_id.replace(up_sub_id) {
                            self.upstream_to_virtual.remove(&old_up);
                        }
                        self.upstream_to_virtual
                            .insert(up_sub_id, pending.virtual_id);
                        sub.client_notified = true;
                        sub.pending_client_id = None;
                    }
                    return pending.client_id.map(|cid| {
                        json!({
                            "jsonrpc": "2.0",
                            "result": pending.virtual_id,
                            "id": cid
                        })
                        .to_string()
                    });
                }
                return None;
            }

            // Case 2: Remapped passthrough/unsubscribe response -> restore original client ID.
            if let Some(orig_id) = self.pending_passthrough.remove(&req_id) {
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("id".to_string(), orig_id);
                }
                return serde_json::to_string(&val).ok();
            }
        }

        // Case 3: Subscription notification -> rewrite upstream sub ID to stable virtual ID.
        if let Some(method) = val.get("method").and_then(|m| m.as_str()) {
            if method.ends_with("Notification") {
                let is_one_shot = method == "signatureNotification";
                if let Some(params) = val.get_mut("params").and_then(|p| p.as_object_mut()) {
                    if let Some(up_sub_id) = params.get("subscription").and_then(|s| s.as_u64()) {
                        if let Some(&vid) = self.upstream_to_virtual.get(&up_sub_id) {
                            params.insert("subscription".to_string(), json!(vid));
                            if is_one_shot {
                                self.upstream_to_virtual.remove(&up_sub_id);
                                self.subs.remove(&vid);
                            }
                            return serde_json::to_string(&val).ok();
                        }
                    }
                }
            }
        }

        Some(text.to_string())
    }
}

fn is_subscribe_method(method: &str) -> bool {
    matches!(
        method,
        "accountSubscribe"
            | "logsSubscribe"
            | "programSubscribe"
            | "signatureSubscribe"
            | "slotSubscribe"
            | "slotsUpdatesSubscribe"
            | "rootSubscribe"
            | "blockSubscribe"
            | "voteSubscribe"
    )
}

fn is_unsubscribe_method(method: &str) -> bool {
    matches!(
        method,
        "accountUnsubscribe"
            | "logsUnsubscribe"
            | "programUnsubscribe"
            | "signatureUnsubscribe"
            | "slotUnsubscribe"
            | "slotsUpdatesUnsubscribe"
            | "rootUnsubscribe"
            | "blockUnsubscribe"
            | "voteUnsubscribe"
    )
}

async fn connect_best_upstream(
    pool: &DynamicConnectionPool,
    avoid_http_url: Option<&str>,
) -> Option<(
    EndpointConfig,
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
)> {
    let ranked = pool.get_ranked_ws_endpoints();
    if ranked.is_empty() {
        return None;
    }

    let mut ordered: Vec<EndpointConfig> = ranked
        .iter()
        .filter(|ep| avoid_http_url.is_none_or(|a| ep.http_url != a))
        .cloned()
        .collect();
    if ordered.is_empty() {
        ordered = ranked;
    } else if let Some(prev) = avoid_http_url {
        if let Some(last) = ranked.iter().find(|ep| ep.http_url == prev) {
            ordered.push(last.clone());
        }
    }

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(MAX_UPSTREAM_WS_BYTES);
    ws_cfg.max_frame_size = Some(MAX_UPSTREAM_WS_BYTES);

    for ep in ordered {
        let Some(ref ws_url) = ep.ws_url else {
            continue;
        };
        let redacted = redact_url(ws_url);
        let conn = tokio::time::timeout(
            UPSTREAM_CONNECT_TIMEOUT,
            tokio_tungstenite::connect_async_with_config(ws_url.as_str(), Some(ws_cfg), false),
        )
        .await;

        match conn {
            Ok(Ok((stream, _))) => {
                info!("ws proxy connected to {} ({})", ep.name, redacted);
                return Some((ep, stream));
            }
            Ok(Err(e)) => {
                let msg = redact_url(&e.to_string());
                warn!("ws connect failed on {} ({}): {}", ep.name, redacted, msg);
                pool.record_ws_outcome(&ep.http_url, false, Some(msg));
            }
            Err(_) => {
                let msg = "WebSocket connect timed out".to_string();
                warn!("ws connect timed out on {} ({})", ep.name, redacted);
                pool.record_ws_outcome(&ep.http_url, false, Some(msg));
            }
        }
    }
    None
}

/// Handles a single admitted client WebSocket session with automatic upstream failover
/// and transparent subscription replay using stable virtual subscription IDs.
pub async fn handle_client_ws(
    socket: WebSocket,
    pool: Arc<DynamicConnectionPool>,
    metrics: Arc<WsMetrics>,
    _permit: WsClientPermit,
) {
    let (mut client_tx, mut client_rx) = socket.split();
    let mut table = SubTable::new();
    let mut last_failed_url: Option<String> = None;
    let mut backoff_ms = INITIAL_BACKOFF_MS;
    let mut is_reconnect = false;

    'reconnect: loop {
        let Some((upstream_cfg, upstream_stream)) =
            connect_best_upstream(&pool, last_failed_url.as_deref()).await
        else {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {
                    backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                    continue 'reconnect;
                }
                msg = client_rx.next() => {
                    match msg {
                        None | Some(Ok(ClientMsg::Close(_))) | Some(Err(_)) => return,
                        Some(Ok(ClientMsg::Text(text))) => {
                            if text.len() > MAX_WS_MESSAGE_BYTES {
                                let _ = client_tx.send(ClientMsg::Close(Some(CloseFrame {
                                    code: 1009,
                                    reason: "message too large".into(),
                                }))).await;
                                return;
                            }
                            if let Some(reply) = handle_disconnected_client_text(&mut table, text.as_str()) {
                                if client_tx.send(ClientMsg::Text(reply.into())).await.is_err() {
                                    return;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            continue 'reconnect;
        };

        let (mut up_tx, mut up_rx) = upstream_stream.split();

        if is_reconnect {
            metrics.reconnects_total.fetch_add(1, Ordering::Relaxed);
            table.reset_upstream_bindings();
            let replays = table.build_replay_messages();
            if !replays.is_empty() {
                pool.record_event(
                    "ws:reconnect_replay",
                    &upstream_cfg.name,
                    &upstream_cfg.http_url,
                    0.0,
                    "FAILOVER",
                    1,
                    true,
                    None,
                    None,
                );
            }
            for replay in replays {
                metrics.replayed_subs_total.fetch_add(1, Ordering::Relaxed);
                if up_tx.send(UpstreamMsg::Text(replay.into())).await.is_err() {
                    pool.record_ws_outcome(
                        &upstream_cfg.http_url,
                        false,
                        Some("WebSocket replay send failed".to_string()),
                    );
                    last_failed_url = Some(upstream_cfg.http_url);
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                    continue 'reconnect;
                }
            }
        }
        backoff_ms = INITIAL_BACKOFF_MS;
        is_reconnect = true;

        let upstream_dropped;
        loop {
            tokio::select! {
                c_msg = client_rx.next() => {
                    match c_msg {
                        None | Some(Ok(ClientMsg::Close(_))) | Some(Err(_)) => {
                            let _ = up_tx.send(UpstreamMsg::Close(None)).await;
                            debug!("client closed ws session");
                            return;
                        }
                        Some(Ok(ClientMsg::Ping(data))) => {
                            if client_tx.send(ClientMsg::Pong(data)).await.is_err() {
                                return;
                            }
                        }
                        Some(Ok(ClientMsg::Text(text))) => {
                            if text.len() > MAX_WS_MESSAGE_BYTES {
                                let _ = client_tx.send(ClientMsg::Close(Some(CloseFrame {
                                    code: 1009,
                                    reason: "message too large".into(),
                                }))).await;
                                return;
                            }

                            match process_client_text(&mut table, text.as_str()) {
                                ClientAction::Forward(out) => {
                                    if up_tx.send(UpstreamMsg::Text(out.into())).await.is_err() {
                                        upstream_dropped = true;
                                        break;
                                    }
                                }
                                ClientAction::ReplyClient(reply) => {
                                    if client_tx.send(ClientMsg::Text(reply.into())).await.is_err() {
                                        return;
                                    }
                                }
                                ClientAction::Ignore => {}
                            }
                        }
                        _ => {}
                    }
                }
                u_msg = up_rx.next() => {
                    match u_msg {
                        Some(Ok(UpstreamMsg::Text(text))) => {
                            if let Some(out) = table.handle_upstream_text(text.as_str()) {
                                metrics.messages_forwarded_total.fetch_add(1, Ordering::Relaxed);
                                if client_tx.send(ClientMsg::Text(out.into())).await.is_err() {
                                    let _ = up_tx.send(UpstreamMsg::Close(None)).await;
                                    return;
                                }
                            }
                        }
                        Some(Ok(UpstreamMsg::Ping(data))) => {
                            if up_tx.send(UpstreamMsg::Pong(data)).await.is_err() {
                                upstream_dropped = true;
                                break;
                            }
                        }
                        Some(Ok(UpstreamMsg::Close(_))) | Some(Err(_)) | None => {
                            upstream_dropped = true;
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        if upstream_dropped {
            warn!(
                "ws upstream {} disconnected; failing over",
                upstream_cfg.name
            );
            for err_msg in table.drain_pending_passthrough_errors() {
                if client_tx
                    .send(ClientMsg::Text(err_msg.into()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            pool.record_ws_outcome(
                &upstream_cfg.http_url,
                false,
                Some("WebSocket upstream disconnected".to_string()),
            );
            last_failed_url = Some(upstream_cfg.http_url);
            tokio::time::sleep(Duration::from_millis(INITIAL_BACKOFF_MS)).await;
        }
    }
}

enum ClientAction {
    Forward(String),
    ReplyClient(String),
    Ignore,
}

fn process_client_text(table: &mut SubTable, text: &str) -> ClientAction {
    let Ok(mut val) = serde_json::from_str::<Value>(text) else {
        return ClientAction::Forward(text.to_string());
    };
    let Some(method) = val.get("method").and_then(|m| m.as_str()) else {
        return ClientAction::Forward(text.to_string());
    };
    let method_owned = method.to_string();
    let client_id = val.get("id").cloned().unwrap_or(json!(null));

    if is_subscribe_method(&method_owned) {
        if table.subs.len() >= MAX_SUBS_PER_CLIENT {
            return ClientAction::ReplyClient(
                json!({
                    "jsonrpc": "2.0",
                    "error": {
                        "code": -32004,
                        "message": "Subscription limit exceeded"
                    },
                    "id": client_id
                })
                .to_string(),
            );
        }
        let (_vid, rewritten) = table.register_subscribe(val, client_id);
        return match serde_json::to_string(&rewritten) {
            Ok(s) => ClientAction::Forward(s),
            Err(_) => ClientAction::Ignore,
        };
    }

    if is_unsubscribe_method(&method_owned) {
        let vid = val
            .get("params")
            .and_then(|p| p.get(0))
            .and_then(|v| v.as_u64());
        if let Some(virtual_id) = vid {
            if let Some(up_id) = table.remove_for_unsubscribe(virtual_id) {
                if let Some(params) = val.get_mut("params").and_then(|p| p.as_array_mut()) {
                    params[0] = json!(up_id);
                }
                if let Some(rewritten) = table.register_passthrough(val, client_id) {
                    if let Ok(s) = serde_json::to_string(&rewritten) {
                        return ClientAction::Forward(s);
                    }
                }
                return ClientAction::Ignore;
            }
            return ClientAction::ReplyClient(
                json!({
                    "jsonrpc": "2.0",
                    "result": true,
                    "id": client_id
                })
                .to_string(),
            );
        }
    }

    if val.get("id").is_some() {
        let Some(rewritten) = table.register_passthrough(val, client_id.clone()) else {
            return ClientAction::ReplyClient(
                json!({
                    "jsonrpc": "2.0",
                    "error": { "code": -32005, "message": "Too many in-flight WS requests" },
                    "id": client_id
                })
                .to_string(),
            );
        };
        return match serde_json::to_string(&rewritten) {
            Ok(s) => ClientAction::Forward(s),
            Err(_) => ClientAction::Ignore,
        };
    }

    ClientAction::Forward(text.to_string())
}

fn handle_disconnected_client_text(table: &mut SubTable, text: &str) -> Option<String> {
    let val: Value = serde_json::from_str(text).ok()?;
    let method = val.get("method").and_then(|m| m.as_str())?;
    let client_id = val.get("id").cloned().unwrap_or(json!(null));
    if is_unsubscribe_method(method) {
        if let Some(vid) = val
            .get("params")
            .and_then(|p| p.get(0))
            .and_then(|v| v.as_u64())
        {
            table.remove_for_unsubscribe(vid);
            return Some(
                json!({
                    "jsonrpc": "2.0",
                    "result": true,
                    "id": client_id
                })
                .to_string(),
            );
        }
    }
    None
}
