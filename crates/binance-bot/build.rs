fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile the shared proto definitions into Rust code.
    // The generated code is placed in `$OUT_DIR/signals.rs` and
    // brought into scope via the `include_proto!` macro in lib.rs.
    tonic_build::configure()
        .build_server(false) // The binance-bot only acts as a gRPC *client*
        .build_client(true)
        .compile_protos(&["../../proto/signals.proto"], &["../../proto"])?;
    Ok(())
}
