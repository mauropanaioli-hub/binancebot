//! Runtime configuration – loaded from environment variables / `.env` file.

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct BinanceBotConfig {
    /// Binance API key (used for authenticated REST calls)
    pub binance_api_key: String,

    /// Base64-encoded ED25519 private key seed (32 bytes → 64-char Base64)
    pub binance_ed25519_seed: String,

    /// Binance WebSocket base URL, e.g. "wss://stream.binance.com:9443"
    #[serde(default = "default_ws_url")]
    pub binance_ws_url: String,

    /// Comma-separated list of symbols to track, e.g. "BTCUSDT,ETHUSDT"
    #[serde(default = "default_symbols")]
    pub symbols: String,

    /// gRPC endpoint of the Signal Relay, e.g. "http://signal-relay:50051"
    #[serde(default = "default_relay_url")]
    pub relay_grpc_url: String,

    /// Order-book depth levels to request from Binance (5, 10, or 20)
    #[serde(default = "default_depth_levels")]
    pub depth_levels: u8,

    /// Minimum absolute OBI score to emit a signal (0.0 – 1.0)
    #[serde(default = "default_obi_threshold")]
    pub obi_threshold: f64,

    /// Minimum absolute momentum score to emit a signal (0.0 – 1.0)
    #[serde(default = "default_momentum_threshold")]
    pub momentum_threshold: f64,
}

fn default_ws_url()              -> String { "wss://stream.binance.com:9443".into() }
fn default_symbols()             -> String { "BTCUSDT,ETHUSDT".into() }
fn default_relay_url()           -> String { "http://127.0.0.1:50051".into() }
fn default_depth_levels()        -> u8     { 20 }
fn default_obi_threshold()       -> f64    { 0.3 }
fn default_momentum_threshold()  -> f64    { 0.25 }

impl BinanceBotConfig {
    /// Load configuration from environment variables (with optional `.env` fallback).
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok(); // ignore missing .env file
        let cfg = config::Config::builder()
            .add_source(config::Environment::default().separator("__"))
            .build()?
            .try_deserialize()?;
        Ok(cfg)
    }

    /// Parse the comma-separated symbol list into a `Vec<String>`.
    pub fn symbol_list(&self) -> Vec<String> {
        self.symbols
            .split(',')
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect()
    }
}
