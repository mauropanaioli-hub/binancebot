//! # Signal Relay – binary entry-point
//!
//! 1. Listens on UDP for signals published by the Binance bot
//!    (`UDP_LISTEN_ADDR`, default `0.0.0.0:5006`).
//! 2. Deduplicates and priority-queues every accepted signal.
//! 3. Blasts every accepted signal over UDP to all configured London
//!    endpoints (`UDP_TARGETS`).
//! 4. Runs periodic stale-entry eviction.

use std::sync::Arc;

use anyhow::Result;
use tokio::net::UdpSocket;
use tracing::{info, warn};

use signal_relay::{
    config::RelayConfig,
    queue::SignalQueue,
    udp_sender::{decode_packet, UdpSender},
};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("signal_relay=info".parse()?),
        )
        .init();

    let cfg = RelayConfig::from_env()?;
    info!(
        listen      = %cfg.udp_listen_addr,
        udp_targets = %cfg.udp_targets,
        "Signal Relay starting"
    );

    // ── Build the optional UDP sender (outbound → London) ─────────────────────
    let udp_sender: Option<Arc<UdpSender>> = if cfg.udp_targets.is_empty() {
        info!("UDP output disabled (UDP_TARGETS not set)");
        None
    } else {
        let sender = UdpSender::new(&cfg.udp_targets).await?;
        info!(targets = %cfg.udp_targets, "UDP sender ready");
        Some(Arc::new(sender))
    };

    let queue = Arc::new(SignalQueue::new(cfg.dedup_ttl_ms));

    // Background eviction task.
    let queue_evict    = Arc::clone(&queue);
    let evict_interval = cfg.evict_interval_secs;
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(std::time::Duration::from_secs(evict_interval));
        loop {
            interval.tick().await;
            queue_evict.evict_stale();
        }
    });

    // ── UDP inbound listener (receive from Binance bot) ────────────────────────
    let socket = UdpSocket::bind(&cfg.udp_listen_addr).await?;
    info!(addr = %cfg.udp_listen_addr, "UDP inbound listener bound");

    let mut buf = vec![0u8; 65_507];

    loop {
        match socket.recv_from(&mut buf).await {
            Ok((len, peer)) => {
                match decode_packet(&buf[..len]) {
                    Some(signal) => {
                        let accepted = queue.push(signal.clone());

                        if accepted {
                            info!(signal_id = %signal.id, %peer, "signal accepted");

                            if let Some(ref sender) = udp_sender {
                                let sender = Arc::clone(sender);
                                tokio::spawn(async move {
                                    sender.send_signal(&signal).await;
                                });
                            }
                        } else {
                            warn!(signal_id = %signal.id, %peer, "signal rejected (duplicate)");
                        }
                    }
                    None => {
                        warn!(%peer, bytes = len, "UDP datagram ignored (bad magic or parse error)");
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "UDP recv_from error; continuing");
            }
        }
    }
}

