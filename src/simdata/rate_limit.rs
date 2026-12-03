use crate::simdata::{RateLimitBucket, RateLimitPolicy, DEFAULT_RATE_LIMIT_MAX_BUCKETS};
use axum::http::HeaderMap;
use dashmap::DashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct IpRateLimiter {
    enabled: bool,
    buckets: DashMap<String, RateLimitBucket>,
    sweepCounter: AtomicU64,
    maxBuckets: usize,
}

impl IpRateLimiter {
    pub fn new(enabled: bool) -> Self {
        Self::withMaxBuckets(enabled, DEFAULT_RATE_LIMIT_MAX_BUCKETS)
    }

    pub(crate) fn withMaxBuckets(enabled: bool, max_buckets: usize) -> Self {
        Self {
            enabled,
            buckets: DashMap::new(),
            sweepCounter: AtomicU64::new(0),
            maxBuckets: max_buckets.max(1),
        }
    }

    pub(crate) fn check(
        &self,
        headers: &HeaderMap,
        peer: Option<SocketAddr>,
        policy: RateLimitPolicy,
    ) -> Option<u64> {
        if !self.enabled {
            return None;
        }
        let now_ms = currentEpochMs();
        let client_ip = extractClientIp(headers, peer);
        let key = format!("{}:{client_ip}", policy.key);
        self.checkAt(key, policy, now_ms)
    }

    pub(crate) fn checkAt(&self, key: String, policy: RateLimitPolicy, now_ms: u64) -> Option<u64> {
        if !self.enabled {
            return None;
        }

        let checks = self.sweepCounter.fetch_add(1, Ordering::Relaxed);
        if checks % 4096 == 4095 || self.buckets.len() >= self.maxBuckets {
            self.evictExpired(now_ms);
        }

        let window_ms = policy.windowSecs.saturating_mul(1_000).max(1);
        let mut entry = self.buckets.entry(key).or_insert(RateLimitBucket {
            count: 0,
            resetAtEpochMs: now_ms + window_ms,
        });

        if entry.resetAtEpochMs <= now_ms {
            entry.count = 1;
            entry.resetAtEpochMs = now_ms + window_ms;
            return None;
        }

        if entry.count >= policy.limit {
            let remaining_ms = entry.resetAtEpochMs.saturating_sub(now_ms);
            let retry_after = ((remaining_ms + 999) / 1_000).max(1);
            return Some(retry_after);
        }

        entry.count += 1;
        None
    }

    fn evictExpired(&self, now_ms: u64) {
        self.buckets
            .retain(|_, bucket| bucket.resetAtEpochMs > now_ms);
        if self.buckets.len() > self.maxBuckets {
            self.buckets.clear();
        }
    }
}

pub(crate) fn extractClientIp(headers: &HeaderMap, peer: Option<SocketAddr>) -> String {
    if let Some(ip) = headerStr(headers, "cf-connecting-ip") {
        if !ip.is_empty() {
            return ip.to_string();
        }
    }
    if let Some(forwarded) = headerStr(headers, "x-forwarded-for") {
        if let Some(first) = forwarded.split(',').next().map(str::trim) {
            if !first.is_empty() {
                return first.to_string();
            }
        }
    }
    if let Some(real_ip) = headerStr(headers, "x-real-ip") {
        if !real_ip.is_empty() {
            return real_ip.to_string();
        }
    }
    peer.map_or_else(|| "unknown".to_string(), |addr| addr.ip().to_string())
}

fn headerStr<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|val| val.to_str().ok())
        .map(str::trim)
}

fn currentEpochMs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
