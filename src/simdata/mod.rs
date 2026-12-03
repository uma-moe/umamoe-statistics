use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;
use std::env;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::signal;
use tracing::info;

pub mod cache;
pub mod filter;
pub mod http;
pub mod metadata;
pub mod rate_limit;
pub mod repository;
pub mod service;

#[cfg(test)]
mod tests;

include!("../types/simdata.rs");

pub use cache::SimDataCache;
pub use http::{buildRouter, SimDataAppState};
pub use rate_limit::IpRateLimiter;
pub use repository::{PostgresSimDataStore, SimDataStore};

impl SimDataApiConfig {
    pub fn fromEnv(bind_override: Option<String>) -> Result<Self> {
        let database_url = nonEmptyEnv("SIMDATA_DATABASE_URL")
            .or_else(|| nonEmptyEnv("CM_DATABASE_URL"))
            .or_else(|| nonEmptyEnv("DATABASE_URL"))
            .ok_or_else(|| anyhow!("Set SIMDATA_DATABASE_URL, CM_DATABASE_URL, or DATABASE_URL"))?;

        let bind_addr = bind_override
            .filter(|v| !v.trim().is_empty())
            .or_else(|| nonEmptyEnv("SIMDATA_API_BIND"))
            .unwrap_or_else(|| DEFAULT_BIND_ADDR.to_string());

        Ok(Self {
            bindAddr: bind_addr,
            databaseUrl: database_url,
            dbMaxConns: envUsize("SIMDATA_DB_MAX_CONNS", DEFAULT_DB_MAX_CONNS),
            maxInflightDbQueries: envUsize(
                "SIMDATA_MAX_INFLIGHT_DB_QUERIES",
                DEFAULT_MAX_INFLIGHT_DB_QUERIES,
            ),
            dbStatementTimeoutMs: envU64(
                "SIMDATA_DB_STATEMENT_TIMEOUT_MS",
                DEFAULT_DB_STATEMENT_TIMEOUT_MS,
            ),
            dbReadOnly: envBool("SIMDATA_DB_READ_ONLY", true),
            cacheMaxBytes: envU64("SIMDATA_CACHE_MAX_BYTES", DEFAULT_CACHE_MAX_BYTES),
            manifestCacheTtlSecs: envU64(
                "SIMDATA_MANIFEST_CACHE_TTL_SECS",
                DEFAULT_MANIFEST_CACHE_TTL_SECS,
            ),
            immutableCacheTtlSecs: envU64(
                "SIMDATA_IMMUTABLE_CACHE_TTL_SECS",
                DEFAULT_IMMUTABLE_CACHE_TTL_SECS,
            ),
            queryCacheTtlSecs: envU64("SIMDATA_QUERY_CACHE_TTL_SECS", DEFAULT_QUERY_CACHE_TTL_SECS),
            rateLimitEnabled: envBool("SIMDATA_RATE_LIMIT_ENABLED", true),
        })
    }
}

pub async fn runServer(config: SimDataApiConfig) -> Result<()> {
    let store = Arc::new(
        PostgresSimDataStore::fromConfig(&config)
            .map_err(|err| anyhow!("Failed to configure Postgres pool: {err}"))?,
    );
    let cache = Arc::new(SimDataCache::fromConfig(&config));
    let rate_limiter = Arc::new(IpRateLimiter::new(config.rateLimitEnabled));

    let state = SimDataAppState {
        store,
        cache,
        rateLimiter: rate_limiter,
    };

    let router = buildRouter(state);
    let listener = TcpListener::bind(&config.bindAddr)
        .await
        .with_context(|| format!("bind SimData HTTP listener on {}", config.bindAddr))?;

    info!(
        bind = %config.bindAddr,
        db_max_conns = config.dbMaxConns,
        max_inflight_db_queries = config.maxInflightDbQueries,
        cache_max_bytes = config.cacheMaxBytes,
        manifest_ttl_secs = config.manifestCacheTtlSecs,
        immutable_ttl_secs = config.immutableCacheTtlSecs,
        query_ttl_secs = config.queryCacheTtlSecs,
        rate_limit_enabled = config.rateLimitEnabled,
        "umamoe-simdata-api listening"
    );

    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdownSignal())
    .await
    .context("serve SimData HTTP API")?;

    info!("umamoe-simdata-api shut down cleanly");
    Ok(())
}

pub fn runHealthcheck(bind_override: Option<&str>) -> Result<()> {
    let raw_bind = bind_override
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToString::to_string)
        .or_else(|| nonEmptyEnv("SIMDATA_API_BIND"))
        .unwrap_or_else(|| DEFAULT_BIND_ADDR.to_string());

    let port = raw_bind
        .rsplit_once(':')
        .and_then(|(_, p)| p.parse::<u16>().ok())
        .unwrap_or(3005);
    let target = SocketAddr::from(([127, 0, 0, 1], port));
    let timeout = Duration::from_secs(2);
    let mut stream = TcpStream::connect_timeout(&target, timeout)
        .with_context(|| format!("connect to healthcheck endpoint {target}"))?;
    stream.set_read_timeout(Some(timeout)).ok();
    stream.set_write_timeout(Some(timeout)).ok();
    stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .context("write /healthz request")?;
    let mut buf = [0_u8; 256];
    let n = stream.read(&mut buf).context("read /healthz response")?;
    let head = std::str::from_utf8(&buf[..n]).unwrap_or("");
    if head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200") {
        Ok(())
    } else {
        Err(anyhow!(
            "unhealthy /healthz response: {}",
            head.lines().next().unwrap_or("")
        ))
    }
}

async fn shutdownSignal() {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

fn nonEmptyEnv(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|val| val.trim().to_string())
        .filter(|val| !val.is_empty())
}

fn envUsize(key: &str, default: usize) -> usize {
    nonEmptyEnv(key)
        .and_then(|val| val.parse::<usize>().ok())
        .filter(|val| *val > 0)
        .unwrap_or(default)
}

fn envU64(key: &str, default: u64) -> u64 {
    nonEmptyEnv(key)
        .and_then(|val| val.parse::<u64>().ok())
        .filter(|val| *val > 0)
        .unwrap_or(default)
}

fn envBool(key: &str, default: bool) -> bool {
    match nonEmptyEnv(key) {
        Some(v) => match v.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => default,
        },
        None => default,
    }
}
