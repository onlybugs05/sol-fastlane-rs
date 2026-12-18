pub mod dex;
pub mod error;
pub mod fee;
pub mod pool;
pub mod probe;
pub mod redact;
pub mod types;

pub use dex::{JupiterForecastEngine, JupiterQuoteParams, SOL_MINT, USDC_MINT};
pub use error::{FastlaneError, Result};
pub use fee::{DynamicFeeEstimator, FeeUrgency};
pub use pool::{
    classify_rpc_error, compute_robust_cluster_tip, DynamicConnectionPool, PoolConfig, PoolStats,
    RawRpcOutcome,
};
pub use probe::{NodeHealthTracker, RpcProbe, WsSlotProbe};
pub use redact::redact_url;
pub use types::{
    CircuitState, DexRouteLatencySample, EndpointConfig, NodeHealthScore, PriorityFeePercentiles,
    RoutingEvent, RpcLatencySample, TxErrorKind, WsSlotSample,
};

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn endpoint_config_infers_ws_and_rejects_invalid_schemes() {
        let cases = [
            (
                "https://api.mainnet-beta.solana.com",
                Some("wss://api.mainnet-beta.solana.com"),
                true,
            ),
            ("http://127.0.0.1:8899", Some("ws://127.0.0.1:8899"), true),
            ("ftp://invalid-scheme", None, false),
            ("file:///etc/passwd", None, false),
            ("http://", None, false),
        ];

        for (raw, expected_ws, expected_valid) in cases {
            let ep = EndpointConfig::new("ep", raw);
            assert_eq!(ep.ws_url.as_deref(), expected_ws, "url={raw}");
            assert_eq!(ep.validate(), expected_valid, "url={raw}");
        }
    }

    #[test]
    fn pool_rejects_invalid_upstream_url_scheme() {
        let pool = DynamicConnectionPool::new(PoolConfig::default());
        let err = pool.try_add_endpoint(EndpointConfig::new("bad", "file:///etc/passwd"));
        assert!(err.is_err());
        assert_eq!(pool.stats().total_endpoints, 0);
    }

    #[test]
    fn health_tracker_marks_node_unhealthy_after_consecutive_errors() {
        let tracker = NodeHealthTracker::new("node", "https://test.solana.com");
        for _ in 0..10 {
            tracker.record_sample(RpcLatencySample {
                endpoint: "https://test.solana.com".to_string(),
                timestamp: Utc::now(),
                rtt_ms: 30.0,
                slot: 1000,
                commitment_ms: 30.0,
                is_ok: true,
                error_msg: None,
            });
        }
        let healthy = tracker.compute_health(1000);
        assert!(healthy.is_healthy);
        assert!(healthy.score > 90.0);

        for _ in 0..3 {
            tracker.record_sample(RpcLatencySample {
                endpoint: "https://test.solana.com".to_string(),
                timestamp: Utc::now(),
                rtt_ms: 9999.0,
                slot: 0,
                commitment_ms: 9999.0,
                is_ok: false,
                error_msg: Some("Timeout".to_string()),
            });
        }
        let unhealthy = tracker.compute_health(1005);
        assert!(!unhealthy.is_healthy);
        assert_eq!(unhealthy.circuit_state, CircuitState::Open);
        assert!(unhealthy.score <= 10.0);
    }

    // Regression: NaN latency and >window_size sample counts must remain finite and bounded.
    #[test]
    fn health_tracker_handles_nan_and_caps_sliding_window() {
        let tracker = NodeHealthTracker::new("robust", "https://robust.solana.com");
        for i in 0..35 {
            tracker.record_sample(RpcLatencySample {
                endpoint: "https://robust.solana.com".to_string(),
                timestamp: Utc::now(),
                rtt_ms: if i == 0 { f64::NAN } else { 40.0 },
                slot: 1000 + i,
                commitment_ms: 40.0,
                is_ok: true,
                error_msg: None,
            });
        }
        assert_eq!(tracker.last_slot(), 1034);
        let health = tracker.compute_health(1034);
        assert!(health.is_healthy);
        assert!(health.avg_rtt_ms.is_finite() && health.avg_rtt_ms > 0.0);
    }

    #[test]
    fn ws_jitter_updates_slot_and_penalizes_excess_jitter() {
        let tracker = NodeHealthTracker::new("ws", "https://wsnode.solana.com");
        tracker.record_sample(RpcLatencySample {
            endpoint: "https://wsnode.solana.com".to_string(),
            timestamp: Utc::now(),
            rtt_ms: 20.0,
            slot: 5000,
            commitment_ms: 20.0,
            is_ok: true,
            error_msg: None,
        });
        let baseline = tracker.compute_health(5000).score;

        tracker.record_ws_sample(WsSlotSample {
            endpoint: "https://wsnode.solana.com".to_string(),
            timestamp: Utc::now(),
            slot: 5001,
            parent_slot: 5000,
            root_slot: 4968,
            lag_slots: 0,
            jitter_ms: 350.0,
        });
        let penalized = tracker.compute_health(5001);
        assert_eq!(penalized.last_slot, 5001);
        assert!(penalized.score < baseline);
    }

    #[test]
    fn fee_estimator_maps_urgency_tiers_to_percentiles() {
        let estimator = DynamicFeeEstimator::new();
        let percentiles = PriorityFeePercentiles {
            slot: 280_000_000,
            p25: 1_000,
            p50: 5_000,
            p75: 25_000,
            p90: 100_000,
            p99: 500_000,
            min: 0,
            max: 1_000_000,
            sample_count: 150,
            timestamp: Utc::now(),
        };
        let cases = [
            (FeeUrgency::Low, 1_000),
            (FeeUrgency::Medium, 5_000),
            (FeeUrgency::High, 25_000),
            (FeeUrgency::Turbo, 100_000),
            (FeeUrgency::MaxLanding, 500_000),
        ];
        for (urgency, expected) in cases {
            assert_eq!(estimator.recommend_fee(&percentiles, urgency), expected);
        }
    }

    #[test]
    fn dex_route_window_check_enforces_remaining_slot_budget() {
        let engine = JupiterForecastEngine::new(None);
        assert!(engine.is_executable_in_window(45.0, 150.0, 250.0));
        assert!(!engine.is_executable_in_window(45.0, 150.0, 180.0));
    }

    #[tokio::test]
    async fn empty_pool_fails_secure_with_no_healthy_endpoints() {
        let pool = DynamicConnectionPool::new(PoolConfig::default());
        let result: Result<u64> = pool.dispatch_rpc("getSlot", serde_json::json!([])).await;
        assert!(matches!(result, Err(FastlaneError::NoHealthyEndpoints)));
    }

    #[test]
    fn rpc_error_classification_separates_retryable_from_deterministic_errors() {
        let cases = [
            (
                serde_json::json!({"code": -32002, "message": "Transaction simulation failed: custom program error"}),
                TxErrorKind::DeterministicRevert,
                false,
            ),
            (
                serde_json::json!({"code": -32002, "message": "Blockhash not found"}),
                TxErrorKind::BlockhashExpired,
                false,
            ),
            (
                serde_json::json!({"code": -32000, "message": "Transaction has already been processed"}),
                TxErrorKind::AlreadyProcessed,
                false,
            ),
            (
                serde_json::json!({"code": -32005, "message": "Node is behind by 12 slots"}),
                TxErrorKind::NodeBehind,
                true,
            ),
            (
                serde_json::json!({"code": 429, "message": "Too many requests"}),
                TxErrorKind::RateLimited,
                true,
            ),
        ];
        for (err, expected_kind, expected_retry) in cases {
            let kind = classify_rpc_error(&err);
            assert_eq!(kind, expected_kind, "err={err}");
            assert_eq!(kind.should_retry(), expected_retry, "err={err}");
        }
    }

    // Regression: a single misbehaving node jumping thousands of slots must not poison cluster tip.
    #[test]
    fn robust_cluster_tip_rejects_single_node_outlier() {
        assert_eq!(compute_robust_cluster_tip(vec![1000, 1001, 99999]), 1001);
        assert_eq!(compute_robust_cluster_tip(vec![1000, 1002, 1004]), 1004);
        assert_eq!(compute_robust_cluster_tip(vec![0, 0]), 0);
    }

    #[test]
    fn rate_limit_outcome_opens_circuit_breaker_cooldown() {
        let tracker = NodeHealthTracker::new("rl", "https://rl.solana.com");
        tracker.record_live_outcome(12.0, true, false, None, None);
        assert!(tracker.compute_health(100).is_healthy);

        tracker.record_live_outcome(50.0, false, true, Some(5_000), Some("HTTP 429".into()));
        let health = tracker.compute_health(100);
        assert!(!health.is_healthy);
        assert_eq!(health.circuit_state, CircuitState::Open);
        assert_eq!(health.rate_limit_count, 1);
    }
}
