mod config;
mod kv_service;
mod lock_service;
mod metrics;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::{routing::get, Router};
use tonic::transport::Server;

use ferrokv_lock::LockManager;
use ferrokv_proto::{
    kv::kv_service_server::KvServiceServer, lock::lock_service_server::LockServiceServer,
};
use ferrokv_storage::LsmEngine;

use config::ServerConfig;
use kv_service::KvServiceImpl;
use lock_service::LockServiceImpl;

#[tokio::main]
async fn main() -> Result<()> {
    // ── Config ────────────────────────────────────────────────────────────
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "ferrokv.toml".into());

    let mut cfg = ServerConfig::from_file(&config_path)?;
    cfg.apply_env();

    println!("starting FerroKV on {}", cfg.kv_addr);

    metrics::init();

    // ── Storage ───────────────────────────────────────────────────────────
    let data_dir = PathBuf::from(&cfg.data_dir);
    let storage = LsmEngine::open(data_dir.clone()).await?;

    // ── Metrics HTTP server (Axum) ────────────────────────────────────────
    let metrics_addr = cfg
        .metrics_addr
        .parse()
        .unwrap_or_else(|_| "0.0.0.0:9090".parse().unwrap());

    tokio::spawn(start_metrics_server(metrics_addr));

    let lock_manager = Arc::new(LockManager::new());

    let kv_svc = KvServiceImpl {
        storage: Arc::clone(&storage),
    };

    let lock_svc = LockServiceImpl {
        manager: lock_manager,
    };

    let kv_addr = cfg
        .kv_addr
        .parse()
        .with_context(|| format!("invalid kv_addr {}", cfg.kv_addr))?;

    println!("gRPC listening on {kv_addr}");

    Server::builder()
        .add_service(KvServiceServer::new(kv_svc))
        .add_service(LockServiceServer::new(lock_svc))
        .serve(kv_addr)
        .await?;

    Ok(())
}

async fn start_metrics_server(addr: SocketAddr) {
    async fn metrics_handler() -> String {
        metrics::render()
    }

    let app = Router::new().route("/metrics", get(metrics_handler));

    println!("metrics endpoint on http://{addr}/metrics");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();

    axum::serve(listener, app).await.unwrap();
}
