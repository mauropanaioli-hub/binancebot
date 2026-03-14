//! UDP sender – broadcasts accepted `TradingSignal`s to one or more
//! London endpoints alongside the existing gRPC stream.
//!
//! # Wire format
//!
//! Every UDP datagram has the layout:
//! ```text
//! [ magic: 4 bytes "SIG1" ] [ protobuf-encoded TradingSignal: N bytes ]
//! ```
//!
//! The 4-byte magic header lets the receiver distinguish genuine datagrams from
//! background noise.  Protobuf encoding (prost) is used directly – the same
//! schema as gRPC – so no extra serialisation dependency is needed.
//!
//! # Why UDP in addition to gRPC?
//!
//! UDP eliminates TCP's connection-setup, ACK, and head-of-line-blocking
//! overhead.  For a signal that must travel Tokyo → London in ≤ 250 ms, even
//! a few hundred microseconds of TCP handshaking adds up over many signals.
//! The trade-off is no delivery guarantee; the gRPC stream remains the
//! reliable fallback.

use anyhow::{Context, Result};
use prost::Message as _;
use tokio::net::UdpSocket;
use tracing::{debug, warn};

use crate::proto::TradingSignal;

/// Magic bytes that prefix every outgoing/incoming datagram.
pub const MAGIC: &[u8; 4] = b"SIG1";

// ── Packet helpers (pure, sync – usable in tests without a runtime) ───────────

/// Encode a `TradingSignal` into a UDP datagram: `[MAGIC][protobuf bytes]`.
pub fn encode_packet(signal: &TradingSignal) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + signal.encoded_len());
    buf.extend_from_slice(MAGIC);
    signal.encode(&mut buf).expect("prost encode is infallible into Vec");
    buf
}

/// Decode a UDP datagram back to a `TradingSignal`.
///
/// Returns `None` when the magic header is missing or the protobuf payload
/// cannot be parsed.
pub fn decode_packet(data: &[u8]) -> Option<TradingSignal> {
    if data.len() < 4 || &data[..4] != MAGIC {
        return None;
    }
    TradingSignal::decode(&data[4..]).ok()
}

// ── UdpSender ─────────────────────────────────────────────────────────────────

/// Sends encoded `TradingSignal` datagrams to a fixed list of remote addresses.
pub struct UdpSender {
    socket:  UdpSocket,
    targets: Vec<std::net::SocketAddr>,
}

impl UdpSender {
    /// Bind to an ephemeral local port and resolve the target address list.
    ///
    /// The socket is bound to `0.0.0.0:0` so the OS assigns any available
    /// local port.  This is standard for a UDP *sender* (it only *sends*
    /// datagrams; it does not listen for inbound traffic).  For a stricter
    /// deployment, replace the bind address with the specific local VPC
    /// interface (e.g. `"10.0.0.1:0"`).
    ///
    /// `targets` is a comma-separated list of `host:port` strings,
    /// e.g. `"10.0.1.5:5005,10.0.1.6:5005"`.
    pub async fn new(targets: &str) -> Result<Self> {
        let socket = UdpSocket::bind("0.0.0.0:0")
            .await
            .context("failed to bind UDP sender socket")?;

        let addrs: Vec<std::net::SocketAddr> = targets
            .split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(|s| {
                s.parse::<std::net::SocketAddr>()
                    .with_context(|| format!("invalid UDP target address: {s}"))
            })
            .collect::<Result<_>>()?;

        Ok(Self { socket, targets: addrs })
    }

    /// Encode `signal` as a datagram and send it to every configured target.
    ///
    /// Individual send errors are logged as warnings and do not abort the loop.
    pub async fn send_signal(&self, signal: &TradingSignal) {
        let packet = encode_packet(signal);
        for addr in &self.targets {
            match self.socket.send_to(&packet, addr).await {
                Ok(n) => debug!(
                    bytes = n, %addr, signal_id = %signal.id,
                    "UDP signal sent"
                ),
                Err(e) => warn!(error = %e, %addr, "UDP send failed"),
            }
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_signal() -> TradingSignal {
        TradingSignal {
            id:             "test-id-001".into(),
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
    fn encode_decode_roundtrip() {
        let sig = sample_signal();
        let packet = encode_packet(&sig);
        let decoded = decode_packet(&packet).expect("should decode successfully");
        assert_eq!(decoded.id,             sig.id);
        assert_eq!(decoded.symbol,         sig.symbol);
        assert_eq!(decoded.price,          sig.price);
        assert_eq!(decoded.priority,       sig.priority);
        assert_eq!(decoded.signature,      sig.signature);
    }

    #[test]
    fn decode_rejects_wrong_magic() {
        let mut packet = encode_packet(&sample_signal());
        packet[0] = 0xFF; // corrupt first magic byte
        assert!(decode_packet(&packet).is_none());
    }

    #[test]
    fn decode_rejects_empty_packet() {
        assert!(decode_packet(&[]).is_none());
    }

    #[test]
    fn decode_rejects_short_packet_without_magic() {
        assert!(decode_packet(&[b'S', b'I', b'G']).is_none());
    }

    #[test]
    fn magic_is_four_bytes() {
        assert_eq!(MAGIC.len(), 4);
    }

    #[test]
    fn packet_starts_with_magic() {
        let packet = encode_packet(&sample_signal());
        assert_eq!(&packet[..4], MAGIC);
    }

    #[tokio::test]
    async fn loopback_send_receive() {
        use tokio::net::UdpSocket;

        // Bind a receiver on a random port.
        let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let recv_addr = receiver.local_addr().unwrap();

        // Create a sender targeting the receiver.
        let sender = UdpSender::new(&recv_addr.to_string()).await.unwrap();

        let sig = sample_signal();
        sender.send_signal(&sig).await;

        let mut buf = vec![0u8; 65_507];
        let (len, _peer) = receiver.recv_from(&mut buf).await.unwrap();
        let decoded = decode_packet(&buf[..len]).expect("loopback decode failed");

        assert_eq!(decoded.id,       sig.id);
        assert_eq!(decoded.symbol,   sig.symbol);
        assert_eq!(decoded.priority, sig.priority);
    }
}
