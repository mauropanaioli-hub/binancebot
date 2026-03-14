//! Runtime configuration for the Pepperstone execution bot.

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct PepperstoneConfig {
    /// gRPC address of the Signal Relay, e.g. "http://signal-relay:50051"
    #[serde(default = "default_relay_url")]
    pub relay_grpc_url: String,

    /// Symbols to subscribe to (comma-separated), e.g. "BTCUSDT,ETHUSDT"
    #[serde(default = "default_symbols")]
    pub symbols: String,

    /// Minimum signal priority to execute (0–100)
    #[serde(default = "default_min_priority")]
    pub min_priority: i32,

    /// Minimum signal strength to execute (0 = unknown, 1 = weak, 2 = moderate, 3 = strong)
    #[serde(default = "default_min_strength")]
    pub min_strength: i32,

    /// Maximum position size in USD
    #[serde(default = "default_max_position_usd")]
    pub max_position_usd: f64,

    /// Maximum daily drawdown in USD before the bot halts trading
    #[serde(default = "default_max_daily_drawdown_usd")]
    pub max_daily_drawdown_usd: f64,

    /// Maximum open positions at any given time
    #[serde(default = "default_max_open_positions")]
    pub max_open_positions: usize,

    /// Correlation threshold above which two symbols are considered correlated.
    /// Range [0.0, 1.0].
    #[serde(default = "default_correlation_threshold")]
    pub correlation_threshold: f64,

    /// UDP address to listen on for signals from the Signal Relay,
    /// e.g. `"0.0.0.0:5005"`.  Leave empty to disable UDP input.
    #[serde(default)]
    pub udp_listen_addr: String,

    /// Optional source IP to allow for UDP datagrams.  If set, datagrams
    /// arriving from any other IP are silently dropped, providing a basic
    /// source-IP allowlist.  E.g. `"10.0.1.5"`.  Leave empty to accept
    /// datagrams from any source.
    #[serde(default)]
    pub udp_allowed_sender_ip: String,
}

fn default_relay_url()               -> String { "http://127.0.0.1:50051".into() }
fn default_symbols()                 -> String { "BTCUSDT,ETHUSDT".into() }
fn default_min_priority()            -> i32    { 50 }
fn default_min_strength()            -> i32    { 2 }
fn default_max_position_usd()        -> f64    { 10_000.0 }
fn default_max_daily_drawdown_usd()  -> f64    { 500.0 }
fn default_max_open_positions()      -> usize  { 5 }
fn default_correlation_threshold()   -> f64    { 0.8 }

impl PepperstoneConfig {
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok();
        let cfg = config::Config::builder()
            .add_source(config::Environment::default().separator("__"))
            .build()?
            .try_deserialize()?;
        Ok(cfg)
    }

    pub fn symbol_list(&self) -> Vec<String> {
        self.symbols
            .split(',')
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect()
    }
}
