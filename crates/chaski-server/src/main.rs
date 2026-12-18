//! Single-binary Chaski broker server entrypoint.

use std::path::PathBuf;

use chaski_server::{ServerConfig, run_version};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config_path = std::env::var("CHASKI_CONFIG").ok().map(PathBuf::from);
    let (config, version) = ServerConfig::load_with_version(config_path.as_deref())?;

    run_version(config, version, chaski_server::shutdown_signal()).await
}
