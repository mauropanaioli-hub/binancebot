//! Binance WebSocket stream handlers.
//!
//! Connects to the combined `<symbol>@depth20@100ms` and `<symbol>@trade`
//! streams and forwards parsed updates to the signal engine.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};

use crate::signal_engine::{DepthUpdate, Level, TradeTick};

// ── Raw JSON shapes from Binance ──────────────────────────────────────────────

/// Raw level from the depth stream (price, qty as strings).
#[derive(Deserialize)]
struct RawLevel(String, String);

impl RawLevel {
    fn to_level(&self) -> Option<Level> {
        let price = self.0.parse::<f64>().ok()?;
        let qty   = self.1.parse::<f64>().ok()?;
        Some(Level { price, qty })
    }
}

/// Combined stream envelope: `{"stream":"...", "data":{...}}`.
#[derive(Deserialize)]
struct StreamEnvelope {
    data: serde_json::Value,
}

/// Depth partial book update (`@depth<N>@100ms`).
#[derive(Deserialize)]
struct RawDepth {
    bids: Vec<RawLevel>,
    asks: Vec<RawLevel>,
}

/// Aggregate trade event (`@trade`).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawTrade {
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    qty: String,
    #[serde(rename = "m")]
    is_buyer_maker: bool,
}

// ── Event enum sent on the mpsc channel ──────────────────────────────────────

/// A parsed event from any Binance WebSocket stream.
#[derive(Debug)]
pub enum BinanceEvent {
    Depth  { symbol: String, update: DepthUpdate },
    Trade  { symbol: String, tick:   TradeTick   },
}

// ── Public API ────────────────────────────────────────────────────────────────

/// Subscribe to the combined depth + trade streams for every symbol in
/// `symbols` and forward events to `tx`.
///
/// This function runs indefinitely and reconnects on disconnect.
pub async fn run_streams(
    ws_base_url: &str,
    symbols: &[String],
    depth_levels: u8,
    tx: mpsc::Sender<BinanceEvent>,
) -> Result<()> {
    if symbols.is_empty() {
        anyhow::bail!("no symbols configured");
    }

    // Build the combined stream URL:
    // wss://stream.binance.com:9443/stream?streams=btcusdt@depth20@100ms/btcusdt@trade/…
    let streams: Vec<String> = symbols
        .iter()
        .flat_map(|s| {
            let sym = s.to_lowercase();
            vec![
                format!("{}@depth{}@100ms", sym, depth_levels),
                format!("{}@trade", sym),
            ]
        })
        .collect();

    let url = format!("{}/stream?streams={}", ws_base_url, streams.join("/"));
    info!(%url, "connecting to Binance WebSocket streams");

    loop {
        match connect_and_read(&url, symbols, &tx).await {
            Ok(()) => {
                warn!("Binance WebSocket closed cleanly; reconnecting in 2 s");
            }
            Err(e) => {
                error!(error = %e, "Binance WebSocket error; reconnecting in 5 s");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

// ── Internal helpers ──────────────────────────────────────────────────────────

async fn connect_and_read(
    url: &str,
    symbols: &[String],
    tx: &mpsc::Sender<BinanceEvent>,
) -> Result<()> {
    let (mut ws_stream, _) = connect_async(url)
        .await
        .context("WebSocket connect failed")?;

    info!("Binance WebSocket connected");

    while let Some(msg) = ws_stream.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                if let Err(e) = handle_message(&text, symbols, tx).await {
                    warn!(error = %e, "failed to parse Binance message");
                }
            }
            Ok(Message::Ping(data)) => {
                // Respond to server pings to keep the connection alive.
                ws_stream
                    .send(Message::Pong(data))
                    .await
                    .context("pong send failed")?;
            }
            Ok(Message::Close(_)) => {
                info!("Binance WebSocket close frame received");
                return Ok(());
            }
            Err(e) => return Err(e.into()),
            _ => {}
        }
    }
    Ok(())
}

async fn handle_message(
    text: &str,
    symbols: &[String],
    tx: &mpsc::Sender<BinanceEvent>,
) -> Result<()> {
    // Combined stream messages are wrapped in {"stream":"...", "data":{...}}.
    let envelope: StreamEnvelope = serde_json::from_str(text)
        .context("failed to deserialise stream envelope")?;

    // Detect event type from the "e" field inside data.
    let event_type = envelope.data.get("e").and_then(|v| v.as_str()).unwrap_or("");

    match event_type {
        "depthUpdate" => {
            let raw: RawDepth = serde_json::from_value(envelope.data.clone())
                .context("depthUpdate parse failed")?;
            let symbol = envelope
                .data
                .get("s")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_uppercase();
            if symbols.iter().any(|s| s == &symbol) {
                let update = DepthUpdate {
                    bids: raw.bids.iter().filter_map(|l| l.to_level()).collect(),
                    asks: raw.asks.iter().filter_map(|l| l.to_level()).collect(),
                };
                tx.send(BinanceEvent::Depth { symbol, update })
                    .await
                    .ok();
            }
        }
        "trade" => {
            let raw: RawTrade = serde_json::from_value(envelope.data)
                .context("trade parse failed")?;
            let symbol = raw_symbol_from_text(text).to_uppercase();
            if symbols.iter().any(|s| s == &symbol) {
                let tick = TradeTick {
                    price:          raw.price.parse().unwrap_or(0.0),
                    qty:            raw.qty.parse().unwrap_or(0.0),
                    is_buyer_maker: raw.is_buyer_maker,
                };
                tx.send(BinanceEvent::Trade { symbol, tick })
                    .await
                    .ok();
            }
        }
        _ => {} // ignore unknown event types
    }
    Ok(())
}

/// Quick heuristic to extract the `s` symbol field from a raw JSON string
/// (avoids a second full parse).
fn raw_symbol_from_text(text: &str) -> String {
    // Look for `"s":"BTCUSDT"` pattern
    if let Some(start) = text.find("\"s\":\"") {
        let rest = &text[start + 5..];
        if let Some(end) = rest.find('"') {
            return rest[..end].to_string();
        }
    }
    String::new()
}
