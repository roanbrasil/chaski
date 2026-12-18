//! Single-file TOML configuration with `CHASKI_*` environment variable overrides.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::{Deserialize, Serialize};

/// Top-level Chaski server configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Directory where segments and `meta.redb` are stored.
    pub data_dir: PathBuf,
    /// Native gRPC listen address.
    pub grpc_addr: SocketAddr,
    /// HTTP / SSE / WebSocket / Admin REST listen address.
    pub http_addr: SocketAddr,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./data"),
            grpc_addr: SocketAddr::from(([127, 0, 0, 1], 50051)),
            http_addr: SocketAddr::from(([127, 0, 0, 1], 8080)),
        }
    }
}

/// Runtime profile for the server binary.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Version {
    /// Complete server.
    #[default]
    Default,
    /// Durable local broker without agent, database or cluster services.
    Lightweight,
}

#[derive(Default, Deserialize)]
struct Settings {
    #[serde(default)]
    version: Version,
    #[serde(flatten)]
    server: ServerConfig,
}

impl ServerConfig {
    /// Loads configuration from an optional TOML file and applies `CHASKI_*` env overrides.
    ///
    /// # Errors
    /// Returns an error if the config file cannot be read/parsed or an env override is invalid.
    pub fn load(config_path: Option<&Path>) -> anyhow::Result<Self> {
        Ok(Self::load_with_version(config_path)?.0)
    }

    /// Load the binary configuration including the optional runtime profile.
    ///
    /// # Errors
    /// Returns an error for invalid configuration or an unknown version.
    pub fn load_with_version(config_path: Option<&Path>) -> anyhow::Result<(Self, Version)> {
        let Settings {
            server: mut cfg,
            mut version,
        } = match config_path {
            Some(path) => {
                let raw = std::fs::read_to_string(path)
                    .with_context(|| format!("reading config file {}", path.display()))?;
                toml::from_str(&raw)
                    .with_context(|| format!("parsing TOML config {}", path.display()))?
            }
            None => Settings::default(),
        };

        if let Ok(val) = std::env::var("CHASKI_DATA_DIR") {
            cfg.data_dir = PathBuf::from(val);
        }
        if let Ok(val) = std::env::var("CHASKI_GRPC_ADDR") {
            cfg.grpc_addr = val.parse().context("invalid CHASKI_GRPC_ADDR")?;
        }
        if let Ok(val) = std::env::var("CHASKI_HTTP_ADDR") {
            cfg.http_addr = val.parse().context("invalid CHASKI_HTTP_ADDR")?;
        }

        if let Ok(value) = std::env::var("CHASKI_VERSION") {
            version = match value.as_str() {
                "default" => Version::Default,
                "lightweight" => Version::Lightweight,
                _ => anyhow::bail!("CHASKI_VERSION must be default or lightweight"),
            };
        }
        Ok((cfg, version))
    }
}
