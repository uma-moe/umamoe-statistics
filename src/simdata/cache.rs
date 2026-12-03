use crate::simdata::{ApiError, CacheTier, CachedPayload, SimDataApiConfig};
use bytes::Bytes;
use flate2::write::GzEncoder;
use flate2::Compression;
use moka::future::Cache;
use sha2::{Digest, Sha256};
use std::future::Future;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

impl CachedPayload {
    pub(crate) fn fromJsonBytes(json: Vec<u8>, cache_control: &'static str) -> Arc<Self> {
        let digest = Sha256::digest(&json);
        let etag = format!("\"{}\"", hex::encode(&digest[..8]));

        let mut encoder = GzEncoder::new(Vec::with_capacity(json.len() / 2), Compression::fast());
        let gzip = if encoder.write_all(&json).is_ok() {
            encoder.finish().unwrap_or_default()
        } else {
            Vec::new()
        };

        Arc::new(Self {
            json: Bytes::from(json),
            gzip: Bytes::from(gzip),
            etag,
            cacheControl: cache_control,
        })
    }

    pub(crate) fn weightBytes(&self) -> u32 {
        let total = self.json.len() + self.gzip.len() + self.etag.len() + 128;
        u32::try_from(total).unwrap_or(u32::MAX)
    }
}

pub struct SimDataCache {
    manifest: Cache<String, Arc<CachedPayload>>,
    immutable: Cache<String, Arc<CachedPayload>>,
    query: Cache<String, Arc<CachedPayload>>,
}

impl SimDataCache {
    pub fn fromConfig(config: &SimDataApiConfig) -> Self {
        let total = config.cacheMaxBytes.max(32 * 1024 * 1024);
        let manifest_cap = ((total * 3) / 100).max(4 * 1024 * 1024);
        let immutable_cap = ((total * 75) / 100).max(16 * 1024 * 1024);
        let query_cap = total
            .saturating_sub(manifest_cap + immutable_cap)
            .max(8 * 1024 * 1024);

        Self {
            manifest: buildWeightedCache(manifest_cap, config.manifestCacheTtlSecs.max(1)),
            immutable: buildWeightedCache(immutable_cap, config.immutableCacheTtlSecs.max(1)),
            query: buildWeightedCache(query_cap, config.queryCacheTtlSecs.max(1)),
        }
    }

    pub(crate) async fn getOrCompute<F>(
        &self,
        tier: CacheTier,
        key: String,
        init: F,
    ) -> Result<Arc<CachedPayload>, ApiError>
    where
        F: Future<Output = Result<Arc<CachedPayload>, ApiError>>,
    {
        let cache = match tier {
            CacheTier::Manifest => &self.manifest,
            CacheTier::Immutable => &self.immutable,
            CacheTier::Query => &self.query,
        };
        cache
            .try_get_with(key, init)
            .await
            .map_err(|err| (*err).clone())
    }
}

fn buildWeightedCache(max_bytes: u64, ttl_secs: u64) -> Cache<String, Arc<CachedPayload>> {
    Cache::builder()
        .max_capacity(max_bytes)
        .weigher(|_key: &String, value: &Arc<CachedPayload>| value.weightBytes())
        .time_to_live(Duration::from_secs(ttl_secs))
        .build()
}
