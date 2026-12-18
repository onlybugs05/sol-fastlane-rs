use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Maximum cache key length in bytes (prevents unbounded key allocations).
pub const MAX_CACHE_KEY_BYTES: usize = 4096;
/// Maximum response body size eligible for caching (512 KiB).
pub const MAX_CACHE_VALUE_BYTES: usize = 512 * 1024;
/// Maximum number of entries stored in memory.
const MAX_CACHE_ENTRIES: usize = 2048;

/// Conservative TTL policy for safe, idempotent Solana JSON-RPC reads.
pub fn cache_ttl_for_method(method: &str) -> Option<Duration> {
    match method {
        "getSlot" => Some(Duration::from_millis(250)),
        "getBlockHeight" => Some(Duration::from_millis(400)),
        "getLatestBlockhash" => Some(Duration::from_millis(1500)),
        "getRecentPrioritizationFees" => Some(Duration::from_millis(1000)),
        "getHealth" => Some(Duration::from_millis(2000)),
        "getEpochInfo" => Some(Duration::from_millis(5000)),
        "getVersion" => Some(Duration::from_secs(60)),
        "getGenesisHash" => Some(Duration::from_secs(3600)),
        // Never cache state-mutating or simulation calls.
        "sendTransaction" | "sendBundle" | "simulateTransaction" => None,
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct CachedResponse {
    pub result_json: Vec<u8>,
    pub upstream_name: String,
    pub upstream_url_redacted: String,
    pub rtt_ms: f64,
    pub expires_at: Instant,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheStats {
    pub hits: u64,
    pub coalesced: u64,
    pub misses: u64,
    pub bypasses: u64,
    pub upstream_calls_saved: u64,
    pub hit_rate_pct: f64,
    pub entries: usize,
}

/// RAII singleflight leader guard. Ensures the in-flight map slot is always cleared
/// and waiting followers wake up even if the leader future is cancelled mid-request.
pub struct InflightGuard<'a> {
    cache: &'a RpcCache,
    key: String,
    tx: Option<watch::Sender<Option<Result<CachedResponse, String>>>>,
}

impl<'a> InflightGuard<'a> {
    pub fn finish_ok(mut self, val: CachedResponse) {
        if val.result_json.len() <= MAX_CACHE_VALUE_BYTES {
            if self.cache.entries.len() >= MAX_CACHE_ENTRIES {
                let now = Instant::now();
                self.cache.entries.retain(|_, v| v.expires_at > now);
                if self.cache.entries.len() >= MAX_CACHE_ENTRIES {
                    // Still full of live entries; drop oldest-observed by skipping insert.
                    self.cache.inflight.remove(&self.key);
                    if let Some(tx) = self.tx.take() {
                        let _ = tx.send(Some(Ok(val)));
                    }
                    return;
                }
            }
            self.cache.entries.insert(self.key.clone(), val.clone());
        }
        self.cache.inflight.remove(&self.key);
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(Ok(val)));
        }
    }

    pub fn finish_err(mut self, err: String) {
        self.cache.inflight.remove(&self.key);
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(Err(err)));
        }
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.cache.inflight.remove(&self.key);
            let _ = tx.send(Some(Err("Singleflight leader cancelled".to_string())));
        }
    }
}

pub enum CacheReservation<'a> {
    Hit(CachedResponse),
    Coalesce(watch::Receiver<Option<Result<CachedResponse, String>>>),
    Leader(InflightGuard<'a>),
    Bypass,
}

/// Lock-free short-TTL cache with cancellation-safe singleflight coalescing.
pub struct RpcCache {
    entries: DashMap<String, CachedResponse>,
    inflight: DashMap<String, watch::Sender<Option<Result<CachedResponse, String>>>>,
    hits: AtomicU64,
    coalesced: AtomicU64,
    misses: AtomicU64,
    bypasses: AtomicU64,
}

impl Default for RpcCache {
    fn default() -> Self {
        Self::new()
    }
}

impl RpcCache {
    pub fn new() -> Self {
        Self {
            entries: DashMap::new(),
            inflight: DashMap::new(),
            hits: AtomicU64::new(0),
            coalesced: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            bypasses: AtomicU64::new(0),
        }
    }

    pub fn record_bypass(&self) {
        self.bypasses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn reserve(&self, key: &str) -> CacheReservation<'_> {
        if key.len() > MAX_CACHE_KEY_BYTES {
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            return CacheReservation::Bypass;
        }

        if let Some(entry) = self.entries.get(key) {
            if Instant::now() < entry.expires_at {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return CacheReservation::Hit(entry.clone());
            }
        }
        self.entries.remove(key);

        if let Some(tx) = self.inflight.get(key) {
            self.coalesced.fetch_add(1, Ordering::Relaxed);
            return CacheReservation::Coalesce(tx.subscribe());
        }

        let (tx, _rx) = watch::channel(None);
        match self.inflight.entry(key.to_string()) {
            dashmap::mapref::entry::Entry::Occupied(occ) => {
                self.coalesced.fetch_add(1, Ordering::Relaxed);
                CacheReservation::Coalesce(occ.get().subscribe())
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                vac.insert(tx.clone());
                CacheReservation::Leader(InflightGuard {
                    cache: self,
                    key: key.to_string(),
                    tx: Some(tx),
                })
            }
        }
    }

    pub fn stats(&self) -> CacheStats {
        let hits = self.hits.load(Ordering::Relaxed);
        let coalesced = self.coalesced.load(Ordering::Relaxed);
        let misses = self.misses.load(Ordering::Relaxed);
        let bypasses = self.bypasses.load(Ordering::Relaxed);
        let saved = hits + coalesced;
        let cacheable_total = saved + misses;
        let hit_rate_pct = if cacheable_total == 0 {
            0.0
        } else {
            (saved as f64 / cacheable_total as f64) * 100.0
        };

        CacheStats {
            hits,
            coalesced,
            misses,
            bypasses,
            upstream_calls_saved: saved,
            hit_rate_pct,
            entries: self.entries.len(),
        }
    }
}

/// Rewrites top-level JSON-RPC `id` in a cached response to match the caller's request ID.
pub fn rewrite_jsonrpc_id(body: &[u8], request_id: &serde_json::Value) -> Vec<u8> {
    if let Ok(mut v) = serde_json::from_slice::<serde_json::Value>(body) {
        if let Some(obj) = v.as_object_mut() {
            obj.insert("id".to_string(), request_id.clone());
            if let Ok(out) = serde_json::to_vec(&v) {
                return out;
            }
        }
    }
    body.to_vec()
}
