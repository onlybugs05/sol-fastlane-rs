use crate::types::{CircuitState, NodeHealthScore, RpcLatencySample, WsSlotSample};
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const DEFAULT_WINDOW_SIZE: usize = 30;
const RATE_LIMIT_COOLDOWN_SECS: u64 = 10;

/// Sliding-window health and circuit-breaker tracker for a single RPC node.
#[derive(Debug)]
pub struct NodeHealthTracker {
    endpoint: String,
    name: String,
    window_size: usize,
    samples: RwLock<VecDeque<RpcLatencySample>>,
    ws_samples: RwLock<VecDeque<WsSlotSample>>,
    consecutive_errors: Mutex<u32>,
    highest_seen_slot: Mutex<u64>,
    last_error: Mutex<Option<String>>,
    cooldown_until: Mutex<Option<Instant>>,
    rate_limit_count: AtomicU64,
    total_requests: AtomicU64,
    failed_requests: AtomicU64,
}

impl NodeHealthTracker {
    pub fn new(name: impl Into<String>, endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            name: name.into(),
            window_size: DEFAULT_WINDOW_SIZE,
            samples: RwLock::new(VecDeque::with_capacity(DEFAULT_WINDOW_SIZE)),
            ws_samples: RwLock::new(VecDeque::with_capacity(DEFAULT_WINDOW_SIZE)),
            consecutive_errors: Mutex::new(0),
            highest_seen_slot: Mutex::new(0),
            last_error: Mutex::new(None),
            cooldown_until: Mutex::new(None),
            rate_limit_count: AtomicU64::new(0),
            total_requests: AtomicU64::new(0),
            failed_requests: AtomicU64::new(0),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn record_sample(&self, sample: RpcLatencySample) {
        if sample.is_ok {
            *self.consecutive_errors.lock() = 0;
            let mut highest = self.highest_seen_slot.lock();
            if sample.slot > *highest {
                *highest = sample.slot;
            }
            *self.cooldown_until.lock() = None;
        } else {
            *self.consecutive_errors.lock() += 1;
            if let Some(ref msg) = sample.error_msg {
                *self.last_error.lock() = Some(msg.clone());
            }
        }

        let mut samples = self.samples.write();
        if samples.len() >= self.window_size {
            samples.pop_front();
        }
        samples.push_back(sample);
    }

    /// Feeds live traffic outcomes back into the health model so outages and HTTP 429
    /// responses trigger immediate failover without waiting for the next probe tick.
    pub fn record_live_outcome(
        &self,
        rtt_ms: f64,
        ok: bool,
        is_rate_limited: bool,
        retry_after_ms: Option<u64>,
        error_msg: Option<String>,
    ) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);

        if ok {
            *self.consecutive_errors.lock() = 0;
            *self.cooldown_until.lock() = None;
        } else {
            self.failed_requests.fetch_add(1, Ordering::Relaxed);
            *self.consecutive_errors.lock() += 1;
            if is_rate_limited {
                self.rate_limit_count.fetch_add(1, Ordering::Relaxed);
                let cooldown = Duration::from_millis(
                    retry_after_ms
                        .unwrap_or(RATE_LIMIT_COOLDOWN_SECS * 1000)
                        .clamp(500, 60_000),
                );
                *self.cooldown_until.lock() = Some(Instant::now() + cooldown);
            }
            if let Some(ref msg) = error_msg {
                *self.last_error.lock() = Some(msg.clone());
            }
        }

        let slot = *self.highest_seen_slot.lock();
        let mut samples = self.samples.write();
        if samples.len() >= self.window_size {
            samples.pop_front();
        }
        samples.push_back(RpcLatencySample {
            endpoint: self.endpoint.clone(),
            timestamp: Utc::now(),
            rtt_ms: if ok { rtt_ms } else { 9999.0 },
            slot,
            commitment_ms: rtt_ms,
            is_ok: ok,
            error_msg,
        });
    }

    pub fn record_ws_sample(&self, sample: WsSlotSample) {
        let mut highest = self.highest_seen_slot.lock();
        if sample.slot > *highest {
            *highest = sample.slot;
        }

        let mut ws_samples = self.ws_samples.write();
        if ws_samples.len() >= self.window_size {
            ws_samples.pop_front();
        }
        ws_samples.push_back(sample);
    }

    /// Records a WebSocket transport failure without injecting synthetic RTT values
    /// into the HTTP latency sliding window.
    pub fn record_ws_failure(&self, error_msg: Option<String>) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
        self.failed_requests.fetch_add(1, Ordering::Relaxed);
        *self.consecutive_errors.lock() += 1;
        if let Some(msg) = error_msg {
            *self.last_error.lock() = Some(msg);
        }
    }

    pub fn last_slot(&self) -> u64 {
        *self.highest_seen_slot.lock()
    }

    pub fn in_cooldown(&self) -> bool {
        self.cooldown_until
            .lock()
            .is_some_and(|until| Instant::now() < until)
    }

    pub fn compute_health(&self, cluster_tip_slot: u64) -> NodeHealthScore {
        let samples = self.samples.read();
        let ws_samples = self.ws_samples.read();
        let consecutive_err = *self.consecutive_errors.lock();
        let last_slot = *self.highest_seen_slot.lock();
        let last_error = self.last_error.lock().clone();
        let rate_limit_count = self.rate_limit_count.load(Ordering::Relaxed);
        let total_requests = self.total_requests.load(Ordering::Relaxed);
        let failed_requests = self.failed_requests.load(Ordering::Relaxed);

        let slot_lag = if cluster_tip_slot > last_slot && last_slot > 0 {
            (cluster_tip_slot.saturating_sub(last_slot)).min(i64::MAX as u64) as i64
        } else {
            0
        };

        let ws_jitter_ms = {
            let valid: Vec<f64> = ws_samples
                .iter()
                .map(|s| s.jitter_ms)
                .filter(|j| j.is_finite() && *j >= 0.0)
                .collect();
            if valid.is_empty() {
                0.0
            } else {
                valid.iter().sum::<f64>() / valid.len() as f64
            }
        };

        if samples.is_empty() {
            let mut score = NodeHealthScore::new(self.endpoint.clone(), self.name.clone());
            score.slot_lag = slot_lag;
            score.last_slot = last_slot;
            score.ws_jitter_ms = ws_jitter_ms;
            score.rate_limit_count = rate_limit_count;
            score.total_requests = total_requests;
            score.failed_requests = failed_requests;
            return score;
        }

        let total = samples.len();
        let failed_count = samples.iter().filter(|s| !s.is_ok).count();
        let error_rate = failed_count as f64 / total as f64;

        let mut latencies: Vec<f64> = samples
            .iter()
            .filter(|s| s.is_ok && s.rtt_ms.is_finite() && s.rtt_ms >= 0.0)
            .map(|s| s.rtt_ms)
            .collect();
        latencies.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let (avg_rtt, min_rtt, max_rtt, p95_rtt) = if latencies.is_empty() {
            (9999.0, 9999.0, 9999.0, 9999.0)
        } else {
            let sum: f64 = latencies.iter().sum();
            let avg = sum / latencies.len() as f64;
            let min = *latencies.first().unwrap();
            let max = *latencies.last().unwrap();
            let p95_idx = ((latencies.len() as f64 * 0.95).ceil() as usize).saturating_sub(1);
            let p95 = latencies[p95_idx];
            (avg, min, max, p95)
        };

        let latency_score = if avg_rtt <= 50.0 {
            40.0
        } else if avg_rtt <= 500.0 {
            40.0 * (1.0 - (avg_rtt - 50.0) / 450.0)
        } else {
            0.0
        };

        let lag_score = match slot_lag {
            0 => 35.0,
            1 => 28.0,
            2 => 20.0,
            3 => 12.0,
            4 => 5.0,
            _ => 0.0,
        };

        let reliability_score = (1.0 - error_rate).max(0.0) * 25.0;

        let jitter_penalty = if ws_jitter_ms > 50.0 {
            ((ws_jitter_ms - 50.0) / 25.0).min(10.0)
        } else {
            0.0
        };

        let mut total_score =
            (latency_score + lag_score + reliability_score - jitter_penalty).max(0.0);

        if consecutive_err >= 3 {
            total_score = total_score.min(10.0);
        } else if consecutive_err >= 1 {
            total_score *= 0.7;
        }

        let in_cooldown = self.in_cooldown();
        if in_cooldown {
            total_score = total_score.min(15.0);
        }

        let is_healthy = !in_cooldown && consecutive_err < 3 && slot_lag <= 5 && error_rate < 0.3;
        let circuit_state = if in_cooldown || consecutive_err >= 3 || error_rate >= 0.5 {
            CircuitState::Open
        } else if !is_healthy || consecutive_err >= 1 || slot_lag >= 2 {
            CircuitState::Degraded
        } else {
            CircuitState::Closed
        };

        NodeHealthScore {
            endpoint: self.endpoint.clone(),
            name: self.name.clone(),
            score: total_score.clamp(0.0, 100.0),
            avg_rtt_ms: avg_rtt,
            p95_rtt_ms: p95_rtt,
            min_rtt_ms: min_rtt,
            max_rtt_ms: max_rtt,
            ws_jitter_ms,
            last_slot,
            slot_lag,
            error_rate,
            consecutive_errors: consecutive_err,
            rate_limit_count,
            total_requests,
            failed_requests,
            circuit_state,
            is_healthy,
            last_error,
            last_updated: Utc::now(),
        }
    }
}
