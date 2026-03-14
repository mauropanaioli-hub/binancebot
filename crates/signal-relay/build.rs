fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile the shared proto definitions into Rust code (message types only;
    // no gRPC service stubs are generated since the relay uses UDP transport).
    tonic_build::configure()
        .build_server(false)
        .build_client(false)
        .compile_protos(&["../../proto/signals.proto"], &["../../proto"])?;
    Ok(())
}
