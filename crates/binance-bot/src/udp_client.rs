//! UDP client – publishes `TradingSignal` datagrams to the Signal Relay.
//!
//! Replaces the previous gRPC publisher.  The wire format is identical to
//! what the relay's UDP receiver expects:
//!
//! ```text
//! [ magic: 4 bytes "SIG1" ] [ protobuf-encoded TradingSignal: N bytes ]
//! ```
//!
//! The socket is bound to an ephemeral local port (`0.0.0.0:0`) and each
//! signal is sent to the configured relay address with a single `send_to`
//! call.  The relay and the bot run on the same Tokyo node so UDP is
//! effectively lossless on the loopback path.

use anyhow::{Context, Result};
use prost::Message as _;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::proto::TradingSignal;

/// Magic bytes that prefix every outgoing datagram.
/// Must match `signal_relay::udp_sender::MAGIC`.
pub const MAGIC: &[u8; 4] = b"SIG1";

/// Encode a `TradingSignal` into a UDP datagram: `[MAGIC][protobuf bytes]`.
pub fn encode_packet(signal: &TradingSignal) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + signal.encoded_len());
    buf.extend_from_slice(MAGIC);
    signal.encode(&mut buf).expect("prost encode is infallible into Vec");
    buf
}

/// Bind an ephemeral UDP socket and drain `rx`, sending each signal to
/// `relay_addr` as a `SIG1` datagram.
///
/// Individual send errors are logged as warnings and do not abort the loop.
pub async fn run_udp_publisher(
    relay_addr: String,
    mut rx: mpsc::Receiver<TradingSignal>,
) -> Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0")
        .await
        .context("failed to bind UDP publisher socket")?;

    let target: std::net::SocketAddr = relay_addr
        .parse()
        .with_context(|| format!("invalid relay UDP address: {relay_addr}"))?;

    while let Some(signal) = rx.recv().await {
        let packet = encode_packet(&signal);
        match socket.send_to(&packet, target).await {
            Ok(n) => debug!(
                bytes = n, signal_id = %signal.id,
                "UDP signal sent to relay"
            ),
            Err(e) => warn!(error = %e, "UDP send to relay failed"),
        }
    }
    Ok(())
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_signal() -> TradingSignal {
        TradingSignal {
            id:             "test-udp-client-001".into(),
            symbol:         "BTCUSDT".into(),
            direction:      1,
            strength:       3,
            source:         1,
            price:          50_000.0,
            obi_score:      0.7,
            momentum_score: 0.5,
            timestamp_ns:   1_700_000_000_000_000_000,
            priority:       85,
            signature:      vec![1, 2, 3, 4],
            exchange:       "BINANCE".into(),
        }
    }

    #[test]
    fn encode_packet_starts_with_magic() {
        let packet = encode_packet(&sample_signal());
        assert_eq!(&packet[..4], MAGIC);
    }

    #[test]
    fn encode_packet_is_longer_than_magic() {
        let packet = encode_packet(&sample_signal());
        assert!(packet.len() > 4);
    }

    #[tokio::test]
    async fn run_udp_publisher_sends_datagram() {
        use tokio::net::UdpSocket;

        // Bind a loopback receiver to capture the datagram.
        let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let recv_addr = receiver.local_addr().unwrap().to_string();

        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(run_udp_publisher(recv_addr.clone(), rx));

        let sig = sample_signal();
        tx.send(sig.clone()).await.unwrap();

        let mut buf = vec![0u8; 65_507];
        let (len, _peer) = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            receiver.recv_from(&mut buf),
        )
        .await
        .expect("timed out waiting for datagram")
        .unwrap();

        assert_eq!(&buf[..4], MAGIC);

        // Verify the payload decodes correctly.
        let decoded = TradingSignal::decode(&buf[4..len]).unwrap();
        assert_eq!(decoded.id, sig.id);
        assert_eq!(decoded.symbol, sig.symbol);
    }
}
