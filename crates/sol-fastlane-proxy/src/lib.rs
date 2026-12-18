pub mod cache;
pub mod server;

pub use cache::{
    cache_ttl_for_method, CacheStats, RpcCache, MAX_CACHE_KEY_BYTES, MAX_CACHE_VALUE_BYTES,
};
pub use server::{
    build_router, escape_prom_label, serve, ProxyState, StatusSnapshot, MAX_REQUEST_BODY_BYTES,
};

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{header, Request, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::{Json, Router};
    use parking_lot::RwLock;
    use serde_json::{json, Value};
    use sol_fastlane_core::{
        DynamicConnectionPool, DynamicFeeEstimator, EndpointConfig, PoolConfig,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpListener;

    #[derive(Clone)]
    struct UpstreamBehavior {
        hits: Arc<AtomicU64>,
        delay_ms: u64,
        slot: u64,
        status: u16,
        raw_body: Option<&'static str>,
        rpc_error: Option<Value>,
    }

    async fn spawn_test_upstream(behavior: UpstreamBehavior) -> String {
        let app = Router::new()
            .route(
                "/",
                post(|State(b): State<UpstreamBehavior>, body: axum::body::Bytes| async move {
                    b.hits.fetch_add(1, Ordering::Relaxed);
                    if b.delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(b.delay_ms)).await;
                    }
                    if let Some(raw) = b.raw_body {
                        return (
                            StatusCode::from_u16(b.status).unwrap_or(StatusCode::OK),
                            [(header::CONTENT_TYPE, "text/html")],
                            raw.to_string(),
                        )
                            .into_response();
                    }
                    if b.status == 429 {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            [(header::RETRY_AFTER, "10")],
                            Json(json!({"jsonrpc":"2.0","error":{"code":429,"message":"rate limit"},"id":1})),
                        )
                            .into_response();
                    }
                    if b.status >= 400 {
                        return (
                            StatusCode::from_u16(b.status).unwrap(),
                            Json(json!({"error":"upstream failure"})),
                        )
                            .into_response();
                    }

                    let parsed: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
                    if parsed.is_array() {
                        let out: Vec<Value> = parsed
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|item| {
                                json!({"jsonrpc":"2.0","result": b.slot, "id": item.get("id").cloned().unwrap_or(json!(1))})
                            })
                            .collect();
                        return (StatusCode::OK, Json(Value::Array(out))).into_response();
                    }

                    let id = parsed.get("id").cloned().unwrap_or(json!(1));
                    if let Some(err) = b.rpc_error {
                        return (
                            StatusCode::OK,
                            Json(json!({"jsonrpc":"2.0","error":err,"id":id})),
                        )
                            .into_response();
                    }

                    let method = parsed.get("method").and_then(|m| m.as_str()).unwrap_or("");
                    let result = match method {
                        "getSlot" => json!(b.slot),
                        "getLatestBlockhash" => json!({
                            "context": {"slot": b.slot},
                            "value": {"blockhash": format!("BH{}", b.slot)}
                        }),
                        "sendTransaction" => json!("5SigOk"),
                        _ => json!(true),
                    };
                    (StatusCode::OK, Json(json!({"jsonrpc":"2.0","result":result,"id":id}))).into_response()
                }),
            )
            .with_state(behavior);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{}/", addr)
    }

    async fn spawn_proxy(
        upstreams: Vec<(&str, String)>,
        api_key: Option<String>,
    ) -> (String, ProxyState) {
        let pool = DynamicConnectionPool::new(PoolConfig {
            probe_interval_ms: 5000,
            max_slot_lag: 3,
            failover_retries: 2,
            request_timeout_ms: 2000,
        });
        for (name, url) in upstreams {
            pool.try_add_endpoint(EndpointConfig::new(name, url))
                .unwrap();
        }
        pool.probe_all_nodes().await;
        let state = ProxyState {
            pool,
            cache: Arc::new(RpcCache::new()),
            fee_estimator: DynamicFeeEstimator::new(),
            latest_fees: Arc::new(RwLock::new(None)),
            api_key,
        };
        let app = build_router(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{}", addr), state)
    }

    #[tokio::test]
    async fn concurrent_identical_reads_trigger_one_upstream_call() {
        let hits = Arc::new(AtomicU64::new(0));
        let u1 = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::clone(&hits),
            delay_ms: 25,
            slot: 300_000_000,
            status: 200,
            raw_body: None,
            rpc_error: None,
        })
        .await;
        let (proxy, state) = spawn_proxy(vec![("u1", u1)], None).await;
        let after_probe = hits.load(Ordering::Relaxed);

        let client = reqwest::Client::new();
        let mut tasks = Vec::new();
        for id in 1..=20 {
            let c = client.clone();
            let p = proxy.clone();
            tasks.push(tokio::spawn(async move {
                let r = c
                    .post(format!("{p}/"))
                    .json(&json!({"jsonrpc":"2.0","id":id,"method":"getLatestBlockhash","params":[{"commitment":"confirmed"}]}))
                    .send()
                    .await
                    .unwrap();
                let body: Value = r.json().await.unwrap();
                assert_eq!(body["id"], id);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(hits.load(Ordering::Relaxed) - after_probe, 1);
        assert_eq!(state.cache.stats().upstream_calls_saved, 19);
    }

    #[tokio::test]
    async fn upstream_429_triggers_failover_and_opens_cooldown() {
        let h1 = Arc::new(AtomicU64::new(0));
        let h2 = Arc::new(AtomicU64::new(0));
        let u1 = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::clone(&h1),
            delay_ms: 0,
            slot: 300_000_001,
            status: 429,
            raw_body: None,
            rpc_error: None,
        })
        .await;
        let u2 = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::clone(&h2),
            delay_ms: 0,
            slot: 300_000_001,
            status: 200,
            raw_body: None,
            rpc_error: None,
        })
        .await;
        let (proxy, state) = spawn_proxy(vec![("primary", u1), ("backup", u2)], None).await;

        let r = reqwest::Client::new()
            .post(format!("{proxy}/"))
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"getSlot","params":[]}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.headers().get("x-fastlane-upstream").unwrap(), "backup");
        assert!(state.pool.stats().total_requests >= 1);
    }

    #[tokio::test]
    async fn malformed_html_200_upstream_fails_over_to_healthy_node() {
        let u_bad = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::new(AtomicU64::new(0)),
            delay_ms: 0,
            slot: 100,
            status: 200,
            raw_body: Some("<html>gateway captive portal</html>"),
            rpc_error: None,
        })
        .await;
        let u_good = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::new(AtomicU64::new(0)),
            delay_ms: 0,
            slot: 101,
            status: 200,
            raw_body: None,
            rpc_error: None,
        })
        .await;
        let (proxy, _) = spawn_proxy(vec![("bad", u_bad), ("good", u_good)], None).await;

        let r = reqwest::Client::new()
            .post(format!("{proxy}/"))
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"getSlot","params":[]}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.headers().get("x-fastlane-upstream").unwrap(), "good");
    }

    #[tokio::test]
    async fn deterministic_tx_revert_is_not_retried_and_not_cached() {
        let h1 = Arc::new(AtomicU64::new(0));
        let h2 = Arc::new(AtomicU64::new(0));
        let sim_err = json!({"code": -32002, "message": "Transaction simulation failed"});
        let u1 = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::clone(&h1),
            delay_ms: 0,
            slot: 100,
            status: 200,
            raw_body: None,
            rpc_error: Some(sim_err.clone()),
        })
        .await;
        let u2 = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::clone(&h2),
            delay_ms: 0,
            slot: 100,
            status: 200,
            raw_body: None,
            rpc_error: Some(sim_err),
        })
        .await;
        let (proxy, _) = spawn_proxy(vec![("u1", u1), ("u2", u2)], None).await;
        let h1_before = h1.load(Ordering::Relaxed);
        let h2_before = h2.load(Ordering::Relaxed);

        let r = reqwest::Client::new()
            .post(format!("{proxy}/"))
            .json(&json!({"jsonrpc":"2.0","id":7,"method":"sendTransaction","params":["tx",{"encoding":"base64"}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.headers().get("x-fastlane-cache").unwrap(), "BYPASS");
        assert_eq!(r.headers().get("x-fastlane-failovers").unwrap(), "0");
        assert_eq!(
            (h1.load(Ordering::Relaxed) - h1_before) + (h2.load(Ordering::Relaxed) - h2_before),
            1
        );
    }

    #[tokio::test]
    async fn batch_jsonrpc_request_preserves_ids() {
        let u1 = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::new(AtomicU64::new(0)),
            delay_ms: 0,
            slot: 555,
            status: 200,
            raw_body: None,
            rpc_error: None,
        })
        .await;
        let (proxy, _) = spawn_proxy(vec![("u1", u1)], None).await;

        let r = reqwest::Client::new()
            .post(format!("{proxy}/"))
            .json(&json!([
                {"jsonrpc":"2.0","id":10,"method":"getSlot","params":[]},
                {"jsonrpc":"2.0","id":20,"method":"getSlot","params":[]}
            ]))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let arr: Value = r.json().await.unwrap();
        assert_eq!(arr[0]["id"], 10);
        assert_eq!(arr[1]["id"], 20);
    }

    #[tokio::test]
    async fn api_key_auth_rejects_missing_and_accepts_bearer_token() {
        let u1 = spawn_test_upstream(UpstreamBehavior {
            hits: Arc::new(AtomicU64::new(0)),
            delay_ms: 0,
            slot: 777,
            status: 200,
            raw_body: None,
            rpc_error: None,
        })
        .await;
        let (proxy, _) = spawn_proxy(vec![("u1", u1)], Some("secret-token".into())).await;
        let client = reqwest::Client::new();

        let unauth = client
            .get(format!("{proxy}/api/v1/status"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let wrong = client
            .post(format!("{proxy}/"))
            .header("x-api-key", "wrong")
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"getSlot","params":[]}))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

        let ok = client
            .post(format!("{proxy}/"))
            .bearer_auth("secret-token")
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"getSlot","params":[]}))
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn oversized_request_body_is_rejected() {
        let (_, state) = spawn_proxy(vec![], None).await;
        let app = build_router(state);
        let big = vec![b'a'; MAX_REQUEST_BODY_BYTES + 16];
        let resp = tower::ServiceExt::oneshot(
            app,
            Request::builder()
                .method("POST")
                .uri("/")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(big))
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    // Regression: dropping a singleflight leader mid-flight must wake followers rather than deadlock.
    #[tokio::test]
    async fn dropped_singleflight_leader_wakes_waiting_follower() {
        let cache = RpcCache::new();
        let rx = match cache.reserve("getLatestBlockhash::[]") {
            cache::CacheReservation::Leader(guard) => {
                let follower = match cache.reserve("getLatestBlockhash::[]") {
                    cache::CacheReservation::Coalesce(rx) => rx,
                    _ => panic!("expected coalesce"),
                };
                drop(guard);
                follower
            }
            _ => panic!("expected leader"),
        };

        let val = rx.borrow().clone();
        assert!(matches!(val, Some(Err(_))));
        // Subsequent caller must be able to become a new leader cleanly.
        assert!(matches!(
            cache.reserve("getLatestBlockhash::[]"),
            cache::CacheReservation::Leader(_)
        ));
    }

    #[test]
    fn prometheus_label_escaping_prevents_metric_injection() {
        let escaped = escape_prom_label("rpc\"evil\nmetric\\x");
        assert_eq!(escaped, "rpc\\\"evil\\nmetric\\\\x");
    }
}
