//! Build script compiling `proto/chaski/v1/broker.proto` via pure-Rust `protox`.

use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = PathBuf::from("proto");
    let proto_file = proto_root.join("chaski/v1/broker.proto");

    println!("cargo:rerun-if-changed={}", proto_file.display());

    let fds = protox::compile([&proto_file], [&proto_root])?;

    let mut config = tonic_prost_build::Config::new();
    config.bytes(["."]);

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_fds_with_config(fds, config)?;

    Ok(())
}
