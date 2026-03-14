fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The Pepperstone bot is a pure gRPC *client* of the Signal Relay.
    tonic_build::configure()
        .build_server(false)
        .build_client(true)
        .compile_protos(&["../../proto/signals.proto"], &["../../proto"])?;
    Ok(())
}
