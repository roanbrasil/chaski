//! Explicitly paired storage for new brokers. Normal startup never provisions split storage.
use std::fs::{self, File};
use std::io::{Error, ErrorKind, Write};
use std::path::{Path, PathBuf};

use chaski_log::{LogError, LogResult, MetaStore};
use uuid::Uuid;

const MARKER: &str = ".chaski-volume";

fn invalid(reason: &str) -> LogError {
    Error::new(ErrorKind::InvalidData, reason.to_owned()).into()
}

fn mark(dir: &Path, value: &str) -> LogResult<()> {
    let mut file = File::create_new(dir.join(MARKER))?;
    file.write_all(value.as_bytes())?;
    file.sync_all()?;
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Provision two existing empty directories before the first server start.
///
/// # Errors
/// Refuses overlapping or nonempty directories. Interrupted provisioning
/// leaves a partial pair that must be inspected before trying again.
pub fn initialize(data: &Path, metadata: &Path) -> LogResult<()> {
    let data = data.canonicalize()?;
    let metadata = metadata.canonicalize()?;
    if data.starts_with(&metadata)
        || metadata.starts_with(&data)
        || data.read_dir()?.next().is_some()
        || metadata.read_dir()?.next().is_some()
    {
        return Err(invalid(
            "split storage requires two separate empty directories",
        ));
    }
    let id = Uuid::now_v7();
    mark(&data, &format!("data:{id}"))?;
    fs::create_dir(data.join("streams"))?;
    let db = metadata.join(format!("{id}.redb"));
    MetaStore::create_paired(&db, &id.to_string())?;
    mark(&metadata, &format!("metadata:{id}"))?;
    #[cfg(unix)]
    File::open(data)?.sync_all()?;
    Ok(())
}

pub(crate) fn open(data: &Path, metadata: Option<&Path>) -> LogResult<(PathBuf, MetaStore)> {
    let marker = data.join(MARKER);
    let legacy = data.join("meta.redb");
    let Some(metadata) = metadata else {
        if marker.try_exists()? || marker.is_symlink() {
            return Err(invalid("paired storage requires CHASKI_METADATA_DIR"));
        }
        let streams = data.join("streams");
        if !legacy.try_exists()? && streams.try_exists()? && streams.read_dir()?.next().is_some() {
            return Err(invalid(
                "refusing to recreate missing metadata beside existing streams",
            ));
        }
        let store = MetaStore::open(&legacy)?;
        return Ok((legacy, store));
    };
    let value = fs::read_to_string(marker)?;
    let id = value
        .strip_prefix("data:")
        .and_then(|s| Uuid::parse_str(s).ok())
        .ok_or_else(|| invalid("invalid data volume marker"))?;
    if legacy.try_exists()?
        || !data.join("streams").is_dir()
        || fs::read_to_string(metadata.join(MARKER))? != format!("metadata:{id}")
    {
        return Err(invalid("missing or mismatched split storage"));
    }
    let db = metadata.join(format!("{id}.redb"));
    if !db.symlink_metadata()?.is_file() || db.metadata()?.len() == 0 {
        return Err(invalid("invalid split metadata file"));
    }
    let store = MetaStore::open_paired(&db, &id.to_string())?;
    Ok((db, store))
}
