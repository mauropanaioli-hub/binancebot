//! # Signal Relay – binary entry-point
//!
//! 1. Starts the gRPC server (listens for signals from the Binance bot via
//!    `PublishSignal`).
//! 2. Streams accepted signals to the Pepperstone bot via `StreamSignals`.
//! 3. Runs periodic stale-entry eviction.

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
};

// ── gRPC service implementation ───────────────────────────────────────────────

struct RelayService {
    queue:     Arc<SignalQueue>,
    /// Broadcast channel – every accepted signal is sent here so that all
    /// connected Pepperstone bots receive it immediately.
    broadcast: broadcast::Sender<TradingSignal>,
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
            // Broadcast to all streaming clients.
            let _ = self.broadcast.send(signal);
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
            symbols    = ?filter.symbols,
            min_prio   = filter.min_priority,
            min_strength = filter.min_strength,
            "Pepperstone bot connected to StreamSignals"
        );

        let rx = self.broadcast.subscribe();
        let stream = BroadcastStream::new(rx)
            .filter_map(move |result| {
                match result {
                    Ok(signal) => {
                        // Apply client-supplied filter.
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
    info!(listen = %cfg.listen_addr, "Signal Relay starting");

    let queue     = Arc::new(SignalQueue::new(cfg.dedup_ttl_ms));
    let (tx, _rx) = broadcast::channel::<TradingSignal>(1024);

    let service = RelayService {
        queue:     Arc::clone(&queue),
        broadcast: tx,
    };

    // Background eviction task.
    let queue_evict   = Arc::clone(&queue);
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
