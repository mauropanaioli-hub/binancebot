fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The relay exposes a gRPC server AND connects as a client (streaming to
    // the Pepperstone bot).  We therefore generate both server and client stubs.
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["../../proto/signals.proto"], &["../../proto"])?;
    Ok(())
}
