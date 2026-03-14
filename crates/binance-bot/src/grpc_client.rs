//! gRPC client – publishes `TradingSignal` messages to the Signal Relay.

use anyhow::Result;
use tokio::sync::mpsc;
use tonic::transport::Channel;
use tracing::{error, info, warn};

use crate::proto::{
    signal_relay_client::SignalRelayClient,
    TradingSignal,
};

/// Connects to the relay and drains the signal channel, publishing each signal
/// via `PublishSignal`.  Reconnects automatically on failure.
pub async fn run_publisher(
    relay_url: String,
    mut rx: mpsc::Receiver<TradingSignal>,
) -> Result<()> {
    loop {
        match try_connect_and_publish(&relay_url, &mut rx).await {
            Ok(()) => {
                warn!("gRPC channel closed; reconnecting in 2 s");
            }
            Err(e) => {
                error!(error = %e, "gRPC publisher error; reconnecting in 5 s");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

async fn try_connect_and_publish(
    relay_url: &str,
    rx: &mut mpsc::Receiver<TradingSignal>,
) -> Result<()> {
    let channel = Channel::from_shared(relay_url.to_string())?
        .connect()
        .await?;
    let mut client = SignalRelayClient::new(channel);
    info!(%relay_url, "gRPC channel connected to Signal Relay");

    while let Some(signal) = rx.recv().await {
        match client.publish_signal(signal.clone()).await {
            Ok(resp) => {
                let ack = resp.into_inner();
                if ack.accepted {
                    info!(signal_id = %ack.signal_id, "relay accepted signal");
                } else {
                    warn!(
                        signal_id = %ack.signal_id,
                        reason  = %ack.reason,
                        "relay rejected signal"
                    );
                }
            }
            Err(e) => {
                error!(error = %e, "PublishSignal RPC failed");
                return Err(e.into());
            }
        }
    }
    Ok(())
}
