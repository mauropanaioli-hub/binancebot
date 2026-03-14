//! UDP receiver – listens for `TradingSignal` datagrams sent by the Signal
//! Relay (Tokyo) and forwards them into the unified processing pipeline.
//!
//! # Wire format
//!
//! Datagrams are expected in the format produced by
//! `signal_relay::udp_sender`:
//! ```text
//! [ magic: 4 bytes "SIG1" ] [ protobuf-encoded TradingSignal: N bytes ]
//! ```
//!
//! Individual datagrams that fail the magic check or protobuf parse are
//! logged as warnings and discarded; the receiver loop continues.

use anyhow::{Context, Result};
use prost::Message as _;
use tokio::{net::UdpSocket, sync::mpsc};
use tracing::{debug, info, warn};

use crate::proto::TradingSignal;

/// Magic bytes expected at the start of every inbound datagram.
/// Must match `signal_relay::udp_sender::MAGIC`.
pub const MAGIC: &[u8; 4] = b"SIG1";

/// Maximum UDP payload we are prepared to receive (full IPv4 UDP limit).
const MAX_DATAGRAM: usize = 65_507;

// ── Packet helper (pure, sync) ────────────────────────────────────────────────

/// Decode a raw datagram into a `TradingSignal`, or return `None` on failure.
pub fn decode_packet(data: &[u8]) -> Option<TradingSignal> {
    if data.len() < 4 || &data[..4] != MAGIC {
        return None;
    }
    TradingSignal::decode(&data[4..]).ok()
}

// ── Public API ────────────────────────────────────────────────────────────────

/// Bind to `listen_addr` and forward every successfully decoded signal to `tx`.
///
/// If `allowed_sender` is `Some(ip)`, only datagrams arriving from that IP
/// are accepted; all others are silently dropped.  This provides a lightweight
/// source-IP whitelist that limits injection to the known relay address.
/// For stronger guarantees, use DTLS (e.g. `openssl-dtls`) which provides
/// mutual authentication and encryption at the transport layer.
///
/// This function loops indefinitely.  Errors on individual datagrams are
/// logged and skipped rather than aborting the loop.  The loop exits only when
/// the receiver side of `tx` is dropped (application shutdown).
pub async fn run_udp_receiver(
    listen_addr:     &str,
    allowed_sender:  Option<std::net::IpAddr>,
    tx:              mpsc::Sender<TradingSignal>,
) -> Result<()> {
    let socket = UdpSocket::bind(listen_addr)
        .await
        .with_context(|| format!("failed to bind UDP receiver on {listen_addr}"))?;
    info!(%listen_addr, ?allowed_sender, "UDP receiver listening");

    let mut buf = vec![0u8; MAX_DATAGRAM];

    loop {
        match socket.recv_from(&mut buf).await {
            Ok((len, peer)) => {
                // Optional source-IP allowlist check.
                if let Some(allowed_ip) = allowed_sender {
                    if peer.ip() != allowed_ip {
                        warn!(%peer, "UDP datagram rejected (source IP not allowed)");
                        continue;
                    }
                }

                match decode_packet(&buf[..len]) {
                    Some(signal) => {
                        debug!(signal_id = %signal.id, %peer, "UDP signal received");
                        if tx.send(signal).await.is_err() {
                            // Channel closed → application is shutting down.
                            break;
                        }
                    }
                    None => {
                        warn!(
                            %peer, bytes = len,
                            "UDP datagram ignored (bad magic or parse error)"
                        );
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "UDP recv_from error; continuing");
            }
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
            id:             "udp-recv-test".into(),
            symbol:         "ETHUSDT".into(),
            direction:      2,
            strength:       2,
            source:         3,
            price:          3_200.0,
            obi_score:      -0.6,
            momentum_score: -0.4,
            timestamp_ns:   1_700_000_000_000_000_001,
            priority:       70,
            signature:      vec![],
            exchange:       "BINANCE".into(),
        }
    }

    fn encode_packet(signal: &TradingSignal) -> Vec<u8> {
        let mut buf = Vec::with_capacity(4 + signal.encoded_len());
        buf.extend_from_slice(MAGIC);
        signal.encode(&mut buf).unwrap();
        buf
    }

    #[test]
    fn decode_valid_packet() {
        let sig = sample_signal();
        let packet = encode_packet(&sig);
        let decoded = decode_packet(&packet).expect("should decode");
        assert_eq!(decoded.symbol,    "ETHUSDT");
        assert_eq!(decoded.direction, 2);
        assert_eq!(decoded.price,     3_200.0);
    }

    #[test]
    fn decode_rejects_bad_magic() {
        let mut packet = encode_packet(&sample_signal());
        packet[1] = 0x00; // corrupt second magic byte
        assert!(decode_packet(&packet).is_none());
    }

    #[test]
    fn decode_rejects_too_short() {
        // 3 bytes is not enough for the 4-byte magic header
        assert!(decode_packet(&[b'S', b'I', b'G']).is_none());
    }

    #[test]
    fn decode_rejects_empty() {
        assert!(decode_packet(&[]).is_none());
    }

    #[tokio::test]
    async fn loopback_end_to_end() {
        use tokio::net::UdpSocket;

        // Bind sender and receiver on loopback.
        let receiver_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let recv_addr     = receiver_sock.local_addr().unwrap();
        let sender_sock   = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        let sig = sample_signal();
        let packet = encode_packet(&sig);

        sender_sock.send_to(&packet, recv_addr).await.unwrap();

        let mut buf = vec![0u8; MAX_DATAGRAM];
        let (len, _) = receiver_sock.recv_from(&mut buf).await.unwrap();
        let decoded = decode_packet(&buf[..len]).expect("loopback decode failed");

        assert_eq!(decoded.id,     sig.id);
        assert_eq!(decoded.symbol, sig.symbol);
    }

    #[tokio::test]
    async fn run_udp_receiver_delivers_signal() {
        use tokio::net::UdpSocket;

        let (tx, mut rx) = mpsc::channel(8);

        // Start receiver on a random port.
        let listener = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let listen_addr = listener.local_addr().unwrap().to_string();
        // Drop the pre-bound socket so run_udp_receiver can bind to the same port.
        drop(listener);

        let addr_clone = listen_addr.clone();
        tokio::spawn(async move {
            // No source-IP restriction for this test.
            run_udp_receiver(&addr_clone, None, tx).await.ok();
        });

        // Give the receiver a moment to bind.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let sig = sample_signal();
        let packet = encode_packet(&sig);
        let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        sender.send_to(&packet, listen_addr.as_str()).await.unwrap();

        let received = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            rx.recv(),
        )
        .await
        .expect("timed out waiting for signal")
        .expect("channel closed unexpectedly");

        assert_eq!(received.id,     sig.id);
        assert_eq!(received.symbol, sig.symbol);
    }

    #[tokio::test]
    async fn run_udp_receiver_blocks_disallowed_sender() {
        use std::net::IpAddr;
        use tokio::net::UdpSocket;

        let (tx, mut rx) = mpsc::channel(8);

        let listener = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let listen_addr = listener.local_addr().unwrap().to_string();
        drop(listener);

        let addr_clone = listen_addr.clone();
        tokio::spawn(async move {
            // Only accept from 10.0.0.1 (not localhost).
            let blocked_ip: IpAddr = "10.0.0.1".parse().unwrap();
            run_udp_receiver(&addr_clone, Some(blocked_ip), tx).await.ok();
        });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let sig = sample_signal();
        let packet = encode_packet(&sig);
        let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        sender.send_to(&packet, listen_addr.as_str()).await.unwrap();

        // Nothing should arrive because 127.0.0.1 ≠ 10.0.0.1.
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            rx.recv(),
        )
        .await;
        assert!(result.is_err(), "signal should have been blocked");
    }
}
