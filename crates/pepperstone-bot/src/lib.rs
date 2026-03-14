//! # Pepperstone Bot – library root

pub mod config;
pub mod correlation_monitor;
pub mod risk_manager;
pub mod signal_validator;
pub mod udp_receiver;

/// Generated gRPC / protobuf types.
pub mod proto {
    tonic::include_proto!("signals");
}
