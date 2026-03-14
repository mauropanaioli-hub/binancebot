//! # Signal Relay – library root

pub mod config;
pub mod dedup;
pub mod priority;
pub mod queue;
pub mod udp_sender;

/// Generated gRPC / protobuf types.
pub mod proto {
    tonic::include_proto!("signals");
}
