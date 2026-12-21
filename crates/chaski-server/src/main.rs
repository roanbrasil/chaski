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

    if std::env::args_os().nth(1).as_deref()
        == Some(std::ffi::OsStr::new("--migrate-split-storage"))
    {
        let src = std::env::args_os()
            .nth(2)
            .ok_or_else(|| anyhow::anyhow!("missing legacy source"))?;
        let metadata = std::env::var_os("CHASKI_METADATA_DIR")
            .ok_or_else(|| anyhow::anyhow!("CHASKI_METADATA_DIR is required"))?;
        chaski_core::volumes::migrate(
            std::path::Path::new(&src),
            &config.data_dir,
            std::path::Path::new(&metadata),
        )?;
        return Ok(());
    }
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--init-split-storage")) {
        let metadata = std::env::var_os("CHASKI_METADATA_DIR")
            .ok_or_else(|| anyhow::anyhow!("CHASKI_METADATA_DIR is required"))?;
        chaski_core::volumes::initialize(&config.data_dir, std::path::Path::new(&metadata))?;
        return Ok(());
    }
    run_version(config, version, chaski_server::shutdown_signal()).await
}
