//! # Pepperstone Bot – binary entry-point
//!
//! Signal ingestion:
//!   - **gRPC** (reliable): `StreamSignals` from the Signal Relay (existing).
//!   - **UDP**  (low-latency, fire-and-forget): datagrams from the Signal Relay
//!              (new – `SIG1` magic + protobuf payload).
//!
//! Both paths feed into a shared `mpsc` channel whose receiver drives the
//! same validate → correlation → risk → execute pipeline.

use anyhow::Result;
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tonic::transport::Channel;
use tracing::{error, info, warn};

use pepperstone_bot::{
    config::PepperstoneConfig,
    correlation_monitor::CorrelationMonitor,
    proto::{
        signal_relay_client::SignalRelayClient,
        SignalFilter, SignalStrength, TradingSignal,
    },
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
        relay  = %cfg.relay_grpc_url,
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
    // Both the gRPC path and the UDP path forward signals here.
    let (sig_tx, mut sig_rx) = mpsc::channel::<TradingSignal>(4096);

    // ── UDP receiver task ─────────────────────────────────────────────────────
    if !cfg.udp_listen_addr.is_empty() {
        let addr = cfg.udp_listen_addr.clone();
        let tx   = sig_tx.clone();

        // Parse optional source-IP allowlist entry.
        let allowed_ip: Option<std::net::IpAddr> = if cfg.udp_allowed_sender_ip.is_empty() {
            None
        } else {
            match cfg.udp_allowed_sender_ip.parse() {
                Ok(ip) => Some(ip),
                Err(e) => {
                    tracing::warn!(
                        raw = %cfg.udp_allowed_sender_ip,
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
    } else {
        info!("UDP input disabled (UDP_LISTEN_ADDR not set)");
    }

    // ── gRPC receiver task ────────────────────────────────────────────────────
    {
        let cfg_clone  = cfg.clone();
        let tx         = sig_tx.clone();
        tokio::spawn(async move {
            loop {
                match grpc_stream(&cfg_clone, tx.clone()).await {
                    Ok(()) => warn!("gRPC stream ended; reconnecting in 2 s"),
                    Err(e) => {
                        error!(error = %e, "gRPC stream error; reconnecting in 5 s");
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        });
    }

    // ── Processing loop ───────────────────────────────────────────────────────
    // Signals from both transports are processed sequentially.  `process_signal`
    // performs only in-memory work (DashMap lookups, atomic increments) with no
    // I/O, so sequential processing is sufficient at typical signal rates
    // (~1 000/hr).  If throughput requirements grow, each call can be wrapped
    // in `tokio::spawn` with cloned Arc references to the shared state.
    while let Some(signal) = sig_rx.recv().await {
        process_signal(&signal, &cfg, &validator, &correlation, &risk);
    }

    Ok(())
}

// ── gRPC ingestion ────────────────────────────────────────────────────────────

/// Connect to the relay and forward every received signal to `tx`.
async fn grpc_stream(
    cfg: &PepperstoneConfig,
    tx:  mpsc::Sender<TradingSignal>,
) -> Result<()> {
    let channel = Channel::from_shared(cfg.relay_grpc_url.clone())?
        .connect()
        .await?;
    let mut client = SignalRelayClient::new(channel);
    info!("gRPC: connected to Signal Relay");

    let filter = SignalFilter {
        symbols:      cfg.symbol_list(),
        min_priority: cfg.min_priority,
        min_strength: cfg.min_strength,
    };

    let mut stream = client.stream_signals(filter).await?.into_inner();

    while let Some(result) = stream.next().await {
        match result {
            Ok(signal) => {
                if tx.send(signal).await.is_err() {
                    break;
                }
            }
            Err(e) => {
                warn!(error = %e, "gRPC stream item error");
            }
        }
    }
    Ok(())
}

// ── Shared processing pipeline ────────────────────────────────────────────────

/// Validate → correlation → risk → execute a single signal.
///
/// Called for signals arriving from **either** the gRPC stream or the UDP
/// receiver, ensuring identical treatment regardless of transport.
fn process_signal(
    signal:      &TradingSignal,
    cfg:         &PepperstoneConfig,
    validator:   &SignalValidator,
    correlation: &CorrelationMonitor,
    risk:        &RiskManager,
) {
    // ── 1. Validate ───────────────────────────────────────────────────────
    if let Err(e) = validator.validate(signal) {
        warn!(signal_id = %signal.id, error = %e, "signal validation failed");
        return;
    }

    // ── 2. Update correlation monitor price ───────────────────────────────
    correlation.update_price(&signal.symbol, signal.price);

    // ── 3. Correlation check ──────────────────────────────────────────────
    let all_symbols = cfg.symbol_list();
    let other_symbols: Vec<&str> = all_symbols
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
