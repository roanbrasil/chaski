//! Single-binary Chaski broker server entrypoint.

use std::path::PathBuf;

use chaski_server::{ServerConfig, prepare_split_storage, run_version};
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

    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("--init-split-storage") => return prepare_split_storage(&config.data_dir, None),
        Some("--migrate-split-storage") => {
            let source = args
                .next()
                .ok_or_else(|| anyhow::anyhow!("missing legacy source"))?;
            return prepare_split_storage(&config.data_dir, Some(source.as_ref()));
        }
        _ => {}
    }
    run_version(config, version, chaski_server::shutdown_signal()).await
}
