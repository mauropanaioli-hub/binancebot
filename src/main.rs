//! Binance HF trading bot using Ed25519 API authentication.
//!
//! # Quick start
//!
//! ```
//! cp .env.example .env
//! # Fill in BINANCE_API_KEY and BINANCE_PRIVATE_KEY_PATH
//! cargo run -- --dry-run
//! ```

mod client;
mod config;
mod error;
mod trading;

use clap::Parser;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

/// High-frequency Binance trading bot (Ed25519 auth, Rust).
#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// Override the trading symbol (e.g. ETHUSDT)
    #[arg(long, env = "TRADING_SYMBOL")]
    symbol: Option<String>,

    /// Enable dry-run mode: log orders but do not submit them
    #[arg(long, env = "DRY_RUN")]
    dry_run: bool,

    /// Strategy interval in milliseconds
    #[arg(long, env = "INTERVAL_MS", default_value = "5000")]
    interval_ms: u64,
}

#[tokio::main]
async fn main() {
    // Initialise logging
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    // Load .env file (silently ignore if missing)
    dotenv::dotenv().ok();

    // Parse CLI args
    let args = Args::parse();

    // Load configuration
    let mut cfg = match config::Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            error!("Configuration error: {e}");
            std::process::exit(1);
        }
    };

    // CLI overrides
    if let Some(sym) = args.symbol {
        cfg.symbol = sym;
    }
    if args.dry_run {
        cfg.dry_run = true;
    }
    cfg.interval = std::time::Duration::from_millis(args.interval_ms);

    info!(
        symbol = %cfg.symbol,
        dry_run = cfg.dry_run,
        interval_ms = cfg.interval.as_millis(),
        "Starting Binance HF trading bot"
    );

    // Build REST client
    let rest_client = match client::BinanceClient::new(&cfg) {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to create Binance client: {e}");
            std::process::exit(1);
        }
    };

    // Subscribe to the real-time book-ticker stream (best bid/ask updates)
    let mut ticker_rx =
        match client::websocket::subscribe_book_ticker(&cfg.ws_base_url, &cfg.symbol, 64).await {
            Ok(rx) => {
                info!("Subscribed to WebSocket book-ticker stream");
                rx
            }
            Err(e) => {
                error!("Failed to subscribe to WebSocket stream: {e}");
                std::process::exit(1);
            }
        };

    // Spawn a task that logs real-time ticker updates
    let symbol_clone = cfg.symbol.clone();
    tokio::spawn(async move {
        while let Some(event) = ticker_rx.recv().await {
            info!(
                symbol = %symbol_clone,
                bid = %event.bid_price,
                ask = %event.ask_price,
                "book-ticker update"
            );
        }
        warn!("WebSocket ticker stream ended");
    });

    // Trading loop
    let mut state = trading::StrategyState::default();
    loop {
        if let Err(e) = trading::tick(&rest_client, &cfg, &mut state).await {
            error!("Strategy tick error: {e}");
        }
        tokio::time::sleep(cfg.interval).await;
    }
}
