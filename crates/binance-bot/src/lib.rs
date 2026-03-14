//! # Binance Bot – library root
//!
//! Re-exports the public API used by the binary entry-point and by tests.

pub mod config;
pub mod signal_engine;
pub mod signing;
pub mod udp_client;
pub mod websocket;

/// Generated protobuf types (produced by `build.rs` + `tonic-build`).
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/signals.rs"));
}
