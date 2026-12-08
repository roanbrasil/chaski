//! Single-binary Chaski broker server entrypoint.

use std::path::PathBuf;

use chaski_server::{ServerConfig, run_server};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config_path = std::env::var("CHASKI_CONFIG").ok().map(PathBuf::from);
    let config = ServerConfig::load(config_path.as_deref())?;

    run_server(config, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
