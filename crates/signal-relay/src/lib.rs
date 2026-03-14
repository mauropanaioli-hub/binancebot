//! # Signal Relay – library root

pub mod config;
pub mod dedup;
pub mod priority;
pub mod queue;

/// Generated gRPC / protobuf types.
pub mod proto {
    tonic::include_proto!("signals");
}
