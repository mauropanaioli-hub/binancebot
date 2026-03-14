//! Runtime configuration for the Signal Relay.

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct RelayConfig {
    /// Address to listen on for incoming gRPC connections (from the Binance bot).
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,

    /// Deduplication cooldown window in milliseconds.
    #[serde(default = "default_dedup_ttl_ms")]
    pub dedup_ttl_ms: i64,

    /// Maximum number of signals held in the priority queue before back-pressure.
    #[serde(default = "default_max_queue_depth")]
    pub max_queue_depth: usize,

    /// How often (seconds) to run the stale-entry eviction sweep.
    #[serde(default = "default_evict_interval_secs")]
    pub evict_interval_secs: u64,

    /// Comma-separated list of UDP target addresses (London endpoints) to blast
    /// every accepted signal to, e.g. `"10.0.1.5:5005,10.0.1.6:5005"`.
    /// Leave empty to disable UDP output.
    #[serde(default)]
    pub udp_targets: String,
}

fn default_listen_addr()         -> String { "0.0.0.0:50051".into() }
fn default_dedup_ttl_ms()        -> i64    { 500 }
fn default_max_queue_depth()     -> usize  { 10_000 }
fn default_evict_interval_secs() -> u64    { 10 }

impl RelayConfig {
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok();
        let cfg = config::Config::builder()
            .add_source(config::Environment::default().separator("__"))
            .build()?
            .try_deserialize()?;
        Ok(cfg)
    }
}
