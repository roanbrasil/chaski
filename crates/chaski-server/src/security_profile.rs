//! Startup policy for a local TLS terminator and file-mounted administrator secrets.
use crate::ServerConfig;
use anyhow::{Context, ensure};
use chaski_auth::AuditPolicy;
use std::{env, fs::File, io::Read, path::Path};

fn read_secret(path: &Path) -> anyhow::Result<String> {
    ensure!(
        path.is_file(),
        "administrator secret must be a regular file"
    );
    let file = File::open(path).context("cannot open administrator secret")?;
    let meta = file.metadata()?;
    ensure!(
        meta.is_file(),
        "administrator secret must be a regular file"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            meta.permissions().mode().trailing_zeros() >= 6,
            "administrator secret requires owner-only access"
        );
    }
    let mut token = String::new();
    file.take(4099)
        .read_to_string(&mut token)
        .context("cannot read administrator secret")?;
    if token.ends_with('\n') {
        token.pop();
        if token.ends_with('\r') {
            token.pop();
        }
    }
    ensure!(token.len() <= 4096, "administrator secret too long");
    Ok(token)
}

pub(crate) fn credential(config: &ServerConfig) -> anyhow::Result<Option<String>> {
    let restricted = match env::var("CHASKI_SECURITY_PROFILE").as_deref() {
        Err(env::VarError::NotPresent) => false,
        Ok("restricted") => true,
        _ => anyhow::bail!("unknown CHASKI_SECURITY_PROFILE"),
    };
    if restricted {
        ensure!(
            config.http_addr.ip().is_loopback() && config.grpc_addr.ip().is_loopback(),
            "restricted profile requires loopback HTTP and gRPC behind a trusted proxy"
        );
    }
    let direct = env::var_os("CHASKI_STREAM_ADMIN_TOKEN");
    let file = env::var_os("CHASKI_STREAM_ADMIN_TOKEN_FILE");
    let token = match (direct, file) {
        (None, None) if !restricted => return Ok(None),
        (None, Some(path)) => read_secret(Path::new(&path))?,
        (Some(raw), None) => raw
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid administrator credential"))?,
        _ => anyhow::bail!("configure exactly one administrator credential source"),
    };
    ensure!(
        token.len() >= 32 && token.bytes().all(|x| x.is_ascii_graphic()),
        "protected deployment requires at least 32 visible ASCII characters"
    );
    Ok(Some(token))
}

/// Refuses to serve an unauthenticated broker to the network.
pub(crate) fn check_exposure(config: &ServerConfig, protected: bool) -> anyhow::Result<()> {
    if protected || (config.http_addr.ip().is_loopback() && config.grpc_addr.ip().is_loopback()) {
        return Ok(());
    }
    match env::var("CHASKI_ALLOW_INSECURE_LISTEN").as_deref() {
        Ok("true") => {
            tracing::warn!(
                http = %config.http_addr,
                grpc = %config.grpc_addr,
                "authentication is off and the broker listens beyond loopback"
            );
            Ok(())
        }
        Ok("false") | Err(env::VarError::NotPresent) => anyhow::bail!(
            "refusing to listen on {} and {} without authentication: set CHASKI_STREAM_ADMIN_TOKEN_FILE, \
             or CHASKI_ALLOW_INSECURE_LISTEN=true when an isolated network protects the broker",
            config.http_addr,
            config.grpc_addr
        ),
        _ => anyhow::bail!("CHASKI_ALLOW_INSECURE_LISTEN must be true or false"),
    }
}

/// Reads `CHASKI_AUDIT_DURABILITY`: `background`, or `required` to make each allowed operation wait
/// until its audit entry is on disk. The restricted profile and
/// `CHASKI_AUDIT_POLICY=mandatory` always require it.
pub(crate) fn audit_required() -> anyhow::Result<bool> {
    let restricted = env::var_os("CHASKI_SECURITY_PROFILE").is_some()
        || AuditPolicy::from_env() == AuditPolicy::Mandatory;
    match env::var("CHASKI_AUDIT_DURABILITY").as_deref() {
        Err(env::VarError::NotPresent) => Ok(restricted),
        Ok("required") => Ok(true),
        Ok("background") if !restricted => Ok(false),
        Ok("background") => {
            anyhow::bail!(
                "the restricted profile and CHASKI_AUDIT_POLICY=mandatory need CHASKI_AUDIT_DURABILITY=required"
            )
        }
        _ => anyhow::bail!("CHASKI_AUDIT_DURABILITY must be background or required"),
    }
}
