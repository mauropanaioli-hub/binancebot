//! # Signal Relay – library root

pub mod config;
pub mod dedup;
pub mod priority;
pub mod queue;
pub mod udp_sender;

/// Generated protobuf types.
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/signals.rs"));
}
