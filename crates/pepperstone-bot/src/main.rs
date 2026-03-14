//! # Pepperstone Bot – binary entry-point
//!
//! Signal ingestion:
//!   - **UDP** (sole transport): datagrams from the Signal Relay in
//!     `SIG1` magic + protobuf format.
//!
//! Signals are forwarded into a shared `mpsc` channel whose receiver drives
//! the validate → correlation → risk → execute pipeline.

use anyhow::Result;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use pepperstone_bot::{
    config::PepperstoneConfig,
    correlation_monitor::CorrelationMonitor,
    proto::{SignalStrength, TradingSignal},
    risk_manager::RiskManager,
    signal_validator::SignalValidator,
    udp_receiver::run_udp_receiver,
};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("pepperstone_bot=info".parse()?),
        )
        .init();

    let cfg = PepperstoneConfig::from_env()?;
    info!(
        udp    = %cfg.udp_listen_addr,
        "Pepperstone Bot starting"
    );

    let validator   = SignalValidator::new(2_000, false);
    let correlation = CorrelationMonitor::new(50, cfg.correlation_threshold);
    let risk        = RiskManager::new(
        cfg.max_position_usd,
        cfg.max_daily_drawdown_usd,
        cfg.max_open_positions,
    );

    // ── Unified signal channel ────────────────────────────────────────────────
    let (sig_tx, mut sig_rx) = mpsc::channel::<TradingSignal>(4096);

    // ── UDP receiver task ─────────────────────────────────────────────────────
    {
        let addr = cfg.udp_listen_addr.clone();
        let tx   = sig_tx.clone();

        // Parse optional source-IP allowlist entry.
        let allowed_ip: Option<std::net::IpAddr> = if cfg.udp_allowed_sender_ip.is_empty() {
            None
        } else {
            match cfg.udp_allowed_sender_ip.parse() {
                Ok(ip) => Some(ip),
                Err(e) => {
                    warn!(
                        raw   = %cfg.udp_allowed_sender_ip,
                        error = %e,
                        "UDP_ALLOWED_SENDER_IP is not a valid IP; accepting from all sources"
                    );
                    None
                }
            }
        };

        tokio::spawn(async move {
            if let Err(e) = run_udp_receiver(&addr, allowed_ip, tx).await {
                error!(error = %e, "UDP receiver exited");
            }
        });
    }

    // ── Processing loop ───────────────────────────────────────────────────────
    while let Some(signal) = sig_rx.recv().await {
        process_signal(&signal, &cfg, &validator, &correlation, &risk);
    }

    Ok(())
}

// ── Shared processing pipeline ────────────────────────────────────────────────

/// Validate → correlation → risk → execute a single signal.
fn process_signal(
    signal:      &TradingSignal,
    cfg:         &PepperstoneConfig,
    validator:   &SignalValidator,
    correlation: &CorrelationMonitor,
    risk:        &RiskManager,
) {
    // ── 0. Symbol filter ──────────────────────────────────────────────────
    let allowed_symbols = cfg.symbol_list();
    if !allowed_symbols.contains(&signal.symbol) {
        return;
    }

    // ── 0. Priority / strength filter ─────────────────────────────────────
    if signal.priority < cfg.min_priority {
        return;
    }
    if signal.strength < cfg.min_strength {
        return;
    }

    // ── 1. Validate ───────────────────────────────────────────────────────
    if let Err(e) = validator.validate(signal) {
        warn!(signal_id = %signal.id, error = %e, "signal validation failed");
        return;
    }

    // ── 2. Update correlation monitor price ───────────────────────────────
    correlation.update_price(&signal.symbol, signal.price);

    // ── 3. Correlation check ──────────────────────────────────────────────
    let other_symbols: Vec<&str> = allowed_symbols
        .iter()
        .filter(|s| s.as_str() != signal.symbol.as_str())
        .map(|s| s.as_str())
        .collect();

    if correlation.is_blocked(&signal.symbol, &other_symbols, true) {
        warn!(
            signal_id = %signal.id,
            symbol    = %signal.symbol,
            "blocked: high correlation with existing positions"
        );
        return;
    }

    // ── 4. Risk check ─────────────────────────────────────────────────────
    let strength_mult = match signal.strength {
        s if s >= SignalStrength::Strong as i32   => 1.0,
        s if s >= SignalStrength::Moderate as i32 => 0.6,
        _                                          => 0.3,
    };
    let trade_size_usd = cfg.max_position_usd * strength_mult;

    if let Err(e) = risk.check_trade(trade_size_usd) {
        warn!(signal_id = %signal.id, error = %e, "risk check failed");
        return;
    }

    // ── 5. Execute ────────────────────────────────────────────────────────
    execute_order(&signal.symbol, signal.direction, trade_size_usd);
    risk.on_position_opened();
}

/// Stub execution – replace with actual cTrader / MT5 API calls.
fn execute_order(symbol: &str, direction: i32, size_usd: f64) {
    let side = if direction == 1 { "BUY" } else { "SELL" };
    info!(
        symbol, side, size_usd,
        "📈 ORDER SENT to Pepperstone (cTrader/MT5 stub)"
    );
}

