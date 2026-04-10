use anyhow::{Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    /// Address for client-facing KV and Lock gRPC services.
    pub kv_addr: String,
    /// Prometheus metrics HTTP endpoint.
    pub metrics_addr: String,
    /// Persistent data directory.
    pub data_dir: String,
}

impl ServerConfig {
    pub fn from_file(path: &str) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading config {path}"))?;
        toml::from_str(&text).map_err(Into::into)
    }

    /// Override fields from environment variables.
    /// Supports: KV_ADDR, METRICS_ADDR, DATA_DIR.
    pub fn apply_env(&mut self) {
        if let Ok(v) = std::env::var("KV_ADDR") {
            self.kv_addr = v;
        }
        if let Ok(v) = std::env::var("METRICS_ADDR") {
            self.metrics_addr = v;
        }
        if let Ok(v) = std::env::var("DATA_DIR") {
            self.data_dir = v;
        }
    }
}
