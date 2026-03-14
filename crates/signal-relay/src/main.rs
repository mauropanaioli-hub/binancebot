//! # Signal Relay – binary entry-point
//!
//! 1. Starts the gRPC server (listens for signals from the Binance bot via
//!    `PublishSignal`).
//! 2. Streams accepted signals to the Pepperstone bot via `StreamSignals`.
//! 3. **NEW** Blasts every accepted signal over UDP to all configured London
//!    endpoints (low-latency fire-and-forget alongside the gRPC stream).
//! 4. Runs periodic stale-entry eviction.

use std::sync::Arc;
use std::pin::Pin;

use anyhow::Result;
use tokio::sync::broadcast;
use tokio_stream::{wrappers::BroadcastStream, StreamExt as _};
use tonic::{transport::Server, Request, Response, Status};
use tracing::{info, warn};

use signal_relay::{
    config::RelayConfig,
    proto::{
        signal_relay_server::{SignalRelay, SignalRelayServer},
        SignalAck, SignalFilter, TradingSignal,
    },
    queue::SignalQueue,
    udp_sender::UdpSender,
};

// ── gRPC service implementation ───────────────────────────────────────────────

struct RelayService {
    queue:      Arc<SignalQueue>,
    /// Broadcast channel – every accepted signal is sent here so that all
    /// connected Pepperstone bots receive it immediately via gRPC streaming.
    broadcast:  broadcast::Sender<TradingSignal>,
    /// Optional UDP sender – blasts signals to London endpoints in parallel.
    udp_sender: Option<Arc<UdpSender>>,
}

#[tonic::async_trait]
impl SignalRelay for RelayService {
    /// Called by the Binance bot to push a new signal.
    async fn publish_signal(
        &self,
        request: Request<TradingSignal>,
    ) -> Result<Response<SignalAck>, Status> {
        let signal = request.into_inner();
        let signal_id = signal.id.clone();

        let accepted = self.queue.push(signal.clone());

        if accepted {
            // ── gRPC broadcast (reliable) ────────────────────────────────
            let _ = self.broadcast.send(signal.clone());

            // ── UDP blast (low-latency, fire-and-forget) ─────────────────
            if let Some(ref sender) = self.udp_sender {
                let sender = Arc::clone(sender);
                tokio::spawn(async move {
                    sender.send_signal(&signal).await;
                });
            }

            info!(signal_id = %signal_id, "signal accepted");
        } else {
            warn!(signal_id = %signal_id, "signal rejected (duplicate)");
        }

        Ok(Response::new(SignalAck {
            signal_id,
            accepted,
            reason: if accepted {
                String::new()
            } else {
                "duplicate signal within cooldown window".into()
            },
        }))
    }

    type StreamSignalsStream = Pin<
        Box<dyn tokio_stream::Stream<Item = Result<TradingSignal, Status>> + Send + 'static>,
    >;

    /// Called by the Pepperstone bot to receive a live stream of signals.
    async fn stream_signals(
        &self,
        request: Request<SignalFilter>,
    ) -> Result<Response<Self::StreamSignalsStream>, Status> {
        let filter = request.into_inner();
        info!(
            symbols      = ?filter.symbols,
            min_prio     = filter.min_priority,
            min_strength = filter.min_strength,
            "Pepperstone bot connected to StreamSignals"
        );

        let rx = self.broadcast.subscribe();
        let stream = BroadcastStream::new(rx)
            .filter_map(move |result| {
                match result {
                    Ok(signal) => {
                        if !filter.symbols.is_empty()
                            && !filter.symbols.contains(&signal.symbol)
                        {
                            return None;
                        }
                        if signal.priority < filter.min_priority {
                            return None;
                        }
                        if signal.strength < filter.min_strength as i32 {
                            return None;
                        }
                        Some(Ok(signal))
                    }
                    Err(_) => None, // lagged; skip
                }
            });

        Ok(Response::new(Box::pin(stream)))
    }
}

// ── main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("signal_relay=info".parse()?),
        )
        .init();

    let cfg = RelayConfig::from_env()?;
    info!(listen = %cfg.listen_addr, udp_targets = %cfg.udp_targets, "Signal Relay starting");

    // ── Build the optional UDP sender ─────────────────────────────────────────
    let udp_sender: Option<Arc<UdpSender>> = if cfg.udp_targets.is_empty() {
        info!("UDP output disabled (UDP_TARGETS not set)");
        None
    } else {
        let sender = UdpSender::new(&cfg.udp_targets).await?;
        info!(targets = %cfg.udp_targets, "UDP sender ready");
        Some(Arc::new(sender))
    };

    let queue     = Arc::new(SignalQueue::new(cfg.dedup_ttl_ms));
    let (tx, _rx) = broadcast::channel::<TradingSignal>(1024);

    let service = RelayService {
        queue:      Arc::clone(&queue),
        broadcast:  tx,
        udp_sender,
    };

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

    let addr = cfg.listen_addr.parse()?;
    Server::builder()
        .add_service(SignalRelayServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}
