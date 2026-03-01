//! Binance WebSocket market data streaming.
//!
//! Connects to the Binance individual symbol book-ticker stream which pushes
//! real-time best-bid / best-ask updates at sub-second latency – ideal for
//! high-frequency strategies.

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};
use url::Url;

use crate::error::Result;

// ---------------------------------------------------------------------------
// Message types
// ---------------------------------------------------------------------------

/// Individual symbol book-ticker stream payload (`<symbol>@bookTicker`).
#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct BookTickerEvent {
    /// Update ID
    #[serde(rename = "u")]
    pub update_id: u64,
    /// Symbol
    #[serde(rename = "s")]
    pub symbol: String,
    /// Best bid price
    #[serde(rename = "b")]
    pub bid_price: String,
    /// Best bid quantity
    #[serde(rename = "B")]
    pub bid_qty: String,
    /// Best ask price
    #[serde(rename = "a")]
    pub ask_price: String,
    /// Best ask quantity
    #[serde(rename = "A")]
    pub ask_qty: String,
}

// ---------------------------------------------------------------------------
// Stream connector
// ---------------------------------------------------------------------------

/// Subscribe to the individual symbol book-ticker stream.
///
/// Returns a `Receiver` that yields [`BookTickerEvent`] messages.
/// The stream reconnects automatically on disconnection.
pub async fn subscribe_book_ticker(
    ws_base_url: &str,
    symbol: &str,
    buffer: usize,
) -> Result<mpsc::Receiver<BookTickerEvent>> {
    let stream_name = format!("{}@bookTicker", symbol.to_lowercase());
    let ws_url = format!("{ws_base_url}/ws/{stream_name}");
    // Validate the URL before spawning
    let _url = Url::parse(&ws_url)?;

    let (tx, rx) = mpsc::channel(buffer);

    let url_str = ws_url.clone();
    tokio::spawn(async move {
        loop {
            info!(url = %url_str, "connecting to WebSocket stream");
            match connect_async(url_str.clone()).await {
                Ok((ws_stream, _)) => {
                    info!("WebSocket connected");
                    let (mut write, mut read) = ws_stream.split();

                    while let Some(msg) = read.next().await {
                        match msg {
                            Ok(Message::Text(text)) => {
                                debug!(payload = %text, "received WS message");
                                match serde_json::from_str::<BookTickerEvent>(&text) {
                                    Ok(event) => {
                                        if tx.send(event).await.is_err() {
                                            // Receiver dropped – stop stream
                                            return;
                                        }
                                    }
                                    Err(e) => {
                                        warn!("failed to parse book-ticker event: {e}");
                                    }
                                }
                            }
                            Ok(Message::Ping(data)) => {
                                if let Err(e) = write.send(Message::Pong(data)).await {
                                    error!("failed to send pong: {e}");
                                    break;
                                }
                            }
                            Ok(Message::Close(_)) => {
                                info!("WebSocket connection closed by server");
                                break;
                            }
                            Ok(_) => {}
                            Err(e) => {
                                error!("WebSocket error: {e}");
                                break;
                            }
                        }
                    }
                    info!("WebSocket disconnected – reconnecting in 5s");
                }
                Err(e) => {
                    error!("WebSocket connect error: {e} – retrying in 5s");
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    });

    Ok(rx)
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_book_ticker_event_deserialize() {
        let json = r#"{
            "u": 400900217,
            "s": "BNBUSDT",
            "b": "25.35190000",
            "B": "31.21000000",
            "a": "25.36520000",
            "A": "40.66000000"
        }"#;
        let event: BookTickerEvent = serde_json::from_str(json).unwrap();
        assert_eq!(event.symbol, "BNBUSDT");
        assert_eq!(event.bid_price, "25.35190000");
        assert_eq!(event.ask_price, "25.36520000");
        assert_eq!(event.update_id, 400900217);
    }
}
