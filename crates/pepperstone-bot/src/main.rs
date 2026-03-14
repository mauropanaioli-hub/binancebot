//! # Pepperstone Bot – binary entry-point
//!
//! 1. Connects to the Signal Relay via gRPC `StreamSignals`.
//! 2. For each received signal: validates → correlation check → risk check → execute.
//! 3. Execution is stubbed as a log message; integrate cTrader Open API or MT5
//!    bridge here.

use anyhow::Result;
use tokio_stream::StreamExt as _;
use tonic::transport::Channel;
use tracing::{error, info, warn};

use pepperstone_bot::{
    config::PepperstoneConfig,
    correlation_monitor::CorrelationMonitor,
    proto::{
        signal_relay_client::SignalRelayClient,
        SignalFilter, SignalStrength,
    },
    risk_manager::RiskManager,
    signal_validator::SignalValidator,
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
    info!(relay = %cfg.relay_grpc_url, "Pepperstone Bot starting");

    let validator   = SignalValidator::new(2_000, false);
    let correlation = CorrelationMonitor::new(50, cfg.correlation_threshold);
    let risk        = RiskManager::new(
        cfg.max_position_usd,
        cfg.max_daily_drawdown_usd,
        cfg.max_open_positions,
    );

    loop {
        match connect_and_process(&cfg, &validator, &correlation, &risk).await {
            Ok(()) => warn!("gRPC stream ended; reconnecting in 2 s"),
            Err(e) => {
                error!(error = %e, "stream error; reconnecting in 5 s");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

async fn connect_and_process(
    cfg:         &PepperstoneConfig,
    validator:   &SignalValidator,
    correlation: &CorrelationMonitor,
    risk:        &RiskManager,
) -> Result<()> {
    let channel = Channel::from_shared(cfg.relay_grpc_url.clone())?
        .connect()
        .await?;
    let mut client = SignalRelayClient::new(channel);
    info!("connected to Signal Relay");

    let filter = SignalFilter {
        symbols:      cfg.symbol_list(),
        min_priority: cfg.min_priority,
        min_strength: cfg.min_strength,
    };

    let mut stream = client.stream_signals(filter).await?.into_inner();

    while let Some(result) = stream.next().await {
        let signal = match result {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "stream item error");
                continue;
            }
        };

        // ── 1. Validate ───────────────────────────────────────────────────
        if let Err(e) = validator.validate(&signal) {
            warn!(signal_id = %signal.id, error = %e, "signal validation failed");
            continue;
        }

        // ── 2. Update correlation monitor price ───────────────────────────
        correlation.update_price(&signal.symbol, signal.price);

        // ── 3. Correlation check ──────────────────────────────────────────
        // (Simplified: check against all other configured symbols.)
        let all_symbols = cfg.symbol_list();
        let other_symbols: Vec<&str> = all_symbols
            .iter()
            .filter(|s| s.as_str() != signal.symbol.as_str())
            .map(|s| s.as_str())
            .collect();

        // direction == 1 → LONG, == 2 → SHORT; same_direction = both same side
        if correlation.is_blocked(&signal.symbol, &other_symbols, true) {
            warn!(
                signal_id = %signal.id,
                symbol    = %signal.symbol,
                "blocked: high correlation with existing positions"
            );
            continue;
        }

        // ── 4. Risk check ─────────────────────────────────────────────────
        // Size the trade: use a fixed fraction of max_position_usd scaled by strength.
        let strength_mult = match signal.strength {
            s if s >= SignalStrength::Strong as i32   => 1.0,
            s if s >= SignalStrength::Moderate as i32 => 0.6,
            _                                          => 0.3,
        };
        let trade_size_usd = cfg.max_position_usd * strength_mult;

        if let Err(e) = risk.check_trade(trade_size_usd) {
            warn!(signal_id = %signal.id, error = %e, "risk check failed");
            continue;
        }

        // ── 5. Execute ────────────────────────────────────────────────────
        execute_order(&signal.symbol, signal.direction, trade_size_usd);
        risk.on_position_opened();

        // TODO: wire in actual cTrader Open API or MT5 bridge; close position
        //       and call risk.on_position_closed(pnl) when the trade exits.
    }
    Ok(())
}

/// Stub execution – replace with actual cTrader / MT5 API calls.
fn execute_order(symbol: &str, direction: i32, size_usd: f64) {
    let side = if direction == 1 { "BUY" } else { "SELL" };
    info!(
        symbol, side, size_usd,
        "📈 ORDER SENT to Pepperstone (cTrader/MT5 stub)"
    );
}
