use crate::error::{BotError, Result};
use std::time::Duration;

/// Bot configuration loaded from environment variables or `.env` file.
#[derive(Debug, Clone)]
pub struct Config {
    /// Binance API key (public key identifier)
    pub api_key: String,
    /// Path to the Ed25519 private key in PKCS#8 PEM format
    pub private_key_path: String,
    /// Trading symbol, e.g. "BTCUSDT"
    pub symbol: String,
    /// Quote asset used to buy the base asset, e.g. "USDT"
    pub quote_asset: String,
    /// Base asset being traded, e.g. "BTC"
    pub base_asset: String,
    /// Minimum order size in quote asset
    pub min_order_size: f64,
    /// Maximum order size in quote asset
    pub max_order_size: f64,
    /// Spread target for market-making (as a fraction, e.g. 0.001 = 0.1%)
    pub spread: f64,
    /// Polling / strategy interval
    pub interval: Duration,
    /// Binance REST base URL
    pub rest_base_url: String,
    /// Binance WebSocket base URL
    pub ws_base_url: String,
    /// Dry-run mode: log orders but do not submit them
    pub dry_run: bool,
}

impl Config {
    /// Load configuration from environment variables.
    ///
    /// Call `dotenv::dotenv().ok()` before this to support `.env` files.
    pub fn from_env() -> Result<Self> {
        let api_key = std::env::var("BINANCE_API_KEY")
            .map_err(|_| BotError::Config("BINANCE_API_KEY not set".into()))?;

        let private_key_path = std::env::var("BINANCE_PRIVATE_KEY_PATH")
            .map_err(|_| BotError::Config("BINANCE_PRIVATE_KEY_PATH not set".into()))?;

        let symbol = std::env::var("TRADING_SYMBOL").unwrap_or_else(|_| "BTCUSDT".into());
        let quote_asset = std::env::var("QUOTE_ASSET").unwrap_or_else(|_| "USDT".into());
        let base_asset = std::env::var("BASE_ASSET").unwrap_or_else(|_| "BTC".into());

        let min_order_size: f64 = std::env::var("MIN_ORDER_SIZE")
            .unwrap_or_else(|_| "10.0".into())
            .parse()
            .map_err(|_| BotError::Config("MIN_ORDER_SIZE must be a number".into()))?;

        let max_order_size: f64 = std::env::var("MAX_ORDER_SIZE")
            .unwrap_or_else(|_| "100.0".into())
            .parse()
            .map_err(|_| BotError::Config("MAX_ORDER_SIZE must be a number".into()))?;

        let spread: f64 = std::env::var("SPREAD")
            .unwrap_or_else(|_| "0.001".into())
            .parse()
            .map_err(|_| BotError::Config("SPREAD must be a number".into()))?;

        let interval_ms: u64 = std::env::var("INTERVAL_MS")
            .unwrap_or_else(|_| "5000".into())
            .parse()
            .map_err(|_| BotError::Config("INTERVAL_MS must be an integer".into()))?;

        let rest_base_url = std::env::var("BINANCE_REST_URL")
            .unwrap_or_else(|_| "https://api.binance.com".into());

        let ws_base_url = std::env::var("BINANCE_WS_URL")
            .unwrap_or_else(|_| "wss://stream.binance.com:9443".into());

        let dry_run = std::env::var("DRY_RUN")
            .map(|v| v.to_lowercase() == "true" || v == "1")
            .unwrap_or(false);

        let cfg = Config {
            api_key,
            private_key_path,
            symbol,
            quote_asset,
            base_asset,
            min_order_size,
            max_order_size,
            spread,
            interval: Duration::from_millis(interval_ms),
            rest_base_url,
            ws_base_url,
            dry_run,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate the configuration values.
    pub fn validate(&self) -> Result<()> {
        if self.min_order_size <= 0.0 {
            return Err(BotError::Config(
                "MIN_ORDER_SIZE must be positive".into(),
            ));
        }
        if self.max_order_size < self.min_order_size {
            return Err(BotError::Config(
                "MAX_ORDER_SIZE must be >= MIN_ORDER_SIZE".into(),
            ));
        }
        if !(0.0..1.0).contains(&self.spread) {
            return Err(BotError::Config(
                "SPREAD must be in range [0, 1)".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> Config {
        Config {
            api_key: "test_key".into(),
            private_key_path: "/tmp/key.pem".into(),
            symbol: "BTCUSDT".into(),
            quote_asset: "USDT".into(),
            base_asset: "BTC".into(),
            min_order_size: 10.0,
            max_order_size: 100.0,
            spread: 0.001,
            interval: Duration::from_millis(5000),
            rest_base_url: "https://api.binance.com".into(),
            ws_base_url: "wss://stream.binance.com:9443".into(),
            dry_run: false,
        }
    }

    #[test]
    fn test_config_validate_defaults_ok() {
        assert!(default_config().validate().is_ok());
    }

    #[test]
    fn test_config_validate_zero_min_order_size() {
        let mut cfg = default_config();
        cfg.min_order_size = 0.0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("MIN_ORDER_SIZE"));
    }

    #[test]
    fn test_config_validate_max_less_than_min() {
        let mut cfg = default_config();
        cfg.min_order_size = 100.0;
        cfg.max_order_size = 50.0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("MAX_ORDER_SIZE"));
    }

    #[test]
    fn test_config_validate_spread_out_of_range() {
        let mut cfg = default_config();
        cfg.spread = 1.5;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("SPREAD"));
    }

    #[test]
    fn test_config_default_values() {
        let cfg = default_config();
        assert_eq!(cfg.symbol, "BTCUSDT");
        assert_eq!(cfg.min_order_size, 10.0);
        assert!(!cfg.dry_run);
    }
}
