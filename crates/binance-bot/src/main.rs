//! # Binance Bot – binary entry-point
//!
//! Orchestrates:
//! 1. Loading configuration from the environment.
//! 2. Spawning per-symbol `SignalEngine` tasks.
//! 3. Starting the Binance WebSocket stream listener.
//! 4. Starting the UDP publisher task (sends signals to the Signal Relay).

use std::collections::HashMap;

use anyhow::Result;
use tokio::sync::mpsc;
use tracing::info;

use binance_bot::{
    config::BinanceBotConfig,
    udp_client::run_udp_publisher,
    proto::TradingSignal,
    signal_engine::SignalEngine,
    signing::Ed25519Signer,
    websocket::{run_streams, BinanceEvent},
};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("binance_bot=info".parse()?),
        )
        .init();

    let cfg = BinanceBotConfig::from_env()?;
    info!(symbols = %cfg.symbols, relay = %cfg.relay_udp_addr, "Binance Bot starting");

    let symbols = cfg.symbol_list();
    let signer  = Ed25519Signer::from_base64_seed(&cfg.binance_ed25519_seed)?;
    info!(public_key = %signer.public_key_base64(), "ED25519 signer initialised");

    // Channel: WebSocket handler → main loop (raw Binance events)
    let (ws_tx, mut ws_rx) = mpsc::channel::<BinanceEvent>(4096);
    // Channel: main loop → UDP publisher (signed TradingSignals)
    let (sig_tx, sig_rx) = mpsc::channel::<TradingSignal>(1024);

    // Build one SignalEngine per symbol.
    let mut engines: HashMap<String, SignalEngine> = symbols
        .iter()
        .map(|sym| {
            (
                sym.clone(),
                SignalEngine::new(
                    sym.as_str(),
                    cfg.obi_threshold,
                    cfg.momentum_threshold,
                    signer.clone(),
                ),
            )
        })
        .collect();

    // Spawn the WebSocket listener.
    let ws_url   = cfg.binance_ws_url.clone();
    let syms_ws  = symbols.clone();
    let depth_lv = cfg.depth_levels;
    tokio::spawn(async move {
        if let Err(e) = run_streams(&ws_url, &syms_ws, depth_lv, ws_tx).await {
            tracing::error!(error = %e, "WebSocket stream exited with error");
        }
    });

    // Spawn the UDP publisher.
    tokio::spawn(async move {
        if let Err(e) = run_udp_publisher(cfg.relay_udp_addr.clone(), sig_rx).await {
            tracing::error!(error = %e, "UDP publisher exited with error");
        }
    });

    // Main loop: receive Binance events, run through signal engines, forward signals.
    while let Some(event) = ws_rx.recv().await {
        match event {
            BinanceEvent::Trade { symbol, tick } => {
                if let Some(engine) = engines.get_mut(&symbol) {
                    engine.on_trade(&tick);
                }
            }
            BinanceEvent::Depth { symbol, update } => {
                if let Some(engine) = engines.get(&symbol) {
                    // Use the last known price from the depth mid-point.
                    let mid = depth_mid(&update);
                    match engine.evaluate(&update, mid) {
                        Ok(Some(signal)) => {
                            info!(
                                symbol = %symbol,
                                direction = signal.direction,
                                strength  = signal.strength,
                                priority  = signal.priority,
                                "signal emitted"
                            );
                            let _ = sig_tx.send(signal).await;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            tracing::warn!(error = %e, "signal engine error");
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

fn depth_mid(depth: &binance_bot::signal_engine::DepthUpdate) -> f64 {
    let best_bid = depth.bids.first().map(|l| l.price).unwrap_or(0.0);
    let best_ask = depth.asks.first().map(|l| l.price).unwrap_or(0.0);
    if best_bid > 0.0 && best_ask > 0.0 {
        (best_bid + best_ask) / 2.0
    } else {
        best_bid.max(best_ask)
    }
}
