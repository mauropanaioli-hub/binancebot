//! # Pepperstone Bot – library root

pub mod config;
pub mod correlation_monitor;
pub mod risk_manager;
pub mod signal_validator;
pub mod udp_receiver;

/// Generated protobuf types.
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/signals.rs"));
}
