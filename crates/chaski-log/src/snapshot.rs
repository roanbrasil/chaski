//! Package format of a cluster snapshot: a directory with data files, a manifest that names each of
//! them with its length and SHA-256, and the SHA-256 of the manifest itself.
//!
//! ```text
//! manifest.json      what the package holds
//! manifest.sha256    detects a damaged manifest
//! raft.json          log position, partition ends and deduplication keys
//! streams/<ns>/<stream>/p0000/*.seg
//! stores/meta.redb   streams, receipts, cursors and leases
//! control/*.redb     replicated control-plane state, one file per handler
//! ```
//!
//! The hashes detect damage, not forgery: whoever can write the package can also write its
//! manifest. The package holds events and security state, so it needs the protection of the data
//! directory itself.
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use redb::{ReadTransaction, ReadableTable, TableDefinition, TableHandle, WriteTransaction};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{LogError, LogResult};

/// Version of the layout that this build writes, and the only one it reads.
pub const FORMAT: u32 = 1;
const MANIFEST: &str = "manifest.json";
const MANIFEST_HASH: &str = "manifest.sha256";
/// File with the consensus state.
pub(crate) const RAFT_FILE: &str = "raft.json";
/// Directory with the segments.
pub const STREAMS: &str = "streams";

/// One file of a package.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotFile {
    /// Path inside the package, with `/` between its parts.
    pub path: String,
    /// Length in bytes.
    pub bytes: u64,
    /// SHA-256 as lowercase hexadecimal digits.
    pub sha256: String,
}

/// Where a snapshot comes from and which log position it stands for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotManifest {
    /// Version of the package layout.
    pub format: u32,
    /// Chaski version that wrote the package.
    pub chaski_version: String,
    /// Milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    /// Member that wrote the package.
    pub node_id: u64,
    /// Every member of the cluster, in ascending order.
    pub members: Vec<u64>,
    /// Last log entry that the state includes.
    pub index: u64,
    /// Term of that entry.
    pub term: u64,
    /// Every other file of the package, by path.
    pub files: Vec<SnapshotFile>,
}

impl SnapshotManifest {
    /// Bytes of all files.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.files.iter().map(|f| f.bytes).sum()
    }
}

/// Writes captured state to a file that does not exist yet. The state was fixed when the closure
/// was made; later changes of the store are not in it.
pub type StoreWriter = Box<dyn FnOnce(&Path) -> LogResult<()> + Send>;

/// Captured state of one store and its place in the package.
pub struct StoreExport {
    pub(crate) path: String,
    pub(crate) write: StoreWriter,
}

impl std::fmt::Debug for StoreExport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("StoreExport").field(&self.path).finish()
    }
}

impl StoreExport {
    /// `path` is relative to the package, with `/` between its parts.
    #[must_use]
    pub fn new(path: String, write: StoreWriter) -> Self {
        Self { path, write }
    }
}

fn damaged(reason: impl std::fmt::Display) -> LogError {
    LogError::Corruption(format!("snapshot refused: {reason}"))
}

fn store_error(e: impl std::fmt::Display) -> LogError {
    LogError::Meta(e.to_string())
}

/// Creates the database `path` with what `fill` puts into it, in one transaction.
///
/// # Errors
/// Returns storage errors, also when the file exists.
pub fn write_store(
    path: &Path,
    fill: impl FnOnce(&WriteTransaction) -> LogResult<()>,
) -> LogResult<()> {
    drop(private_file(path)?);
    let db = redb::Database::create(path).map_err(store_error)?;
    let tx = db.begin_write().map_err(store_error)?;
    fill(&tx)?;
    tx.commit().map_err(store_error)
}

/// Copies one table. A table that the source lacks is left out.
///
/// # Errors
/// Returns storage errors.
pub fn copy_table<K: redb::Key + 'static, V: redb::Value + 'static>(
    from: &ReadTransaction,
    to: &WriteTransaction,
    table: TableDefinition<'_, K, V>,
) -> LogResult<()> {
    let source = match from.open_table(table) {
        Ok(source) => source,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
        Err(e) => return Err(store_error(e)),
    };
    let mut target = to.open_table(table).map_err(store_error)?;
    for row in source.iter().map_err(store_error)? {
        let (key, value) = row.map_err(store_error)?;
        target
            .insert(key.value(), value.value())
            .map_err(store_error)?;
    }
    Ok(())
}

/// Fails if the database has a table that is not in `known`, so a table added later cannot be
/// missing from snapshots without anyone noticing.
///
/// # Errors
/// Names the unknown table, or returns storage errors.
pub fn only_tables(from: &ReadTransaction, known: &[&str]) -> LogResult<()> {
    for table in from.list_tables().map_err(store_error)? {
        if !known.contains(&table.name()) {
            return Err(LogError::Meta(format!(
                "snapshots do not cover table '{}'",
                table.name()
            )));
        }
    }
    Ok(())
}

fn private_file(path: &Path) -> LogResult<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    Ok(options.open(path)?)
}

/// Creates a directory that only its owner can enter.
pub(crate) fn private_dir(path: &Path) -> LogResult<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    Ok(builder.create(path)?)
}

fn sync_dir(path: &Path) -> LogResult<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    let _ = path;
    Ok(())
}

/// Syncs `dir` and every directory below it.
fn sync_dirs(dir: &Path) -> LogResult<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_dirs(&entry.path())?;
        }
    }
    sync_dir(dir)
}

fn hex(digest: &[u8]) -> String {
    use std::fmt::Write as _;
    digest.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Reads `source` to its end, copying it to `target` on the way. Returns length and SHA-256.
fn hash(mut source: impl Read, mut target: impl Write) -> LogResult<(u64, String)> {
    let mut digest = Sha256::new();
    let mut buffer = vec![0; 256 * 1024];
    let mut bytes = 0;
    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            return Ok((bytes, hex(&digest.finalize())));
        }
        digest.update(&buffer[..read]);
        target.write_all(&buffer[..read])?;
        bytes += read as u64;
    }
}

/// Every file below `dir` by relative path. Refuses links and special files.
fn files_below(dir: &Path) -> LogResult<BTreeMap<String, PathBuf>> {
    fn walk(dir: &Path, prefix: &str, found: &mut BTreeMap<String, PathBuf>) -> LogResult<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| damaged("a file name is not UTF-8"))?;
            let path = format!("{prefix}{name}");
            let kind = entry.file_type()?;
            if kind.is_dir() {
                walk(&entry.path(), &format!("{path}/"), found)?;
            } else if kind.is_file() {
                found.insert(path, entry.path());
            } else {
                return Err(damaged(format!("'{path}' is not a regular file")));
            }
        }
        Ok(())
    }
    let mut found = BTreeMap::new();
    walk(dir, "", &mut found)?;
    Ok(found)
}

/// Hashes the files in `stage`, writes the manifest and moves the package to `target`. Before the
/// move everything is on disk, so a package under its final name is complete.
pub(crate) fn seal(
    stage: &Path,
    target: &Path,
    mut manifest: SnapshotManifest,
) -> LogResult<SnapshotManifest> {
    manifest.files.clear();
    for (path, file) in files_below(stage)? {
        let file = File::open(file)?;
        let (bytes, sha256) = hash(&file, std::io::sink())?;
        file.sync_all()?;
        manifest.files.push(SnapshotFile {
            path,
            bytes,
            sha256,
        });
    }
    let text = serde_json::to_vec_pretty(&manifest)?;
    for (name, content) in [
        (MANIFEST, text.as_slice()),
        (MANIFEST_HASH, hex(&Sha256::digest(&text)).as_bytes()),
    ] {
        let mut file = private_file(&stage.join(name))?;
        file.write_all(content)?;
        file.sync_all()?;
    }
    place(stage, target)?;
    Ok(manifest)
}

/// Syncs the finished directory `stage` and gives it its final name beside it.
fn place(stage: &Path, target: &Path) -> LogResult<()> {
    sync_dirs(stage)?;
    fs::rename(stage, target)?;
    sync_dir(target.parent().unwrap_or(target))
}

/// Reads the manifest and checks that the package holds exactly the files it names, by length.
/// The content is not read: see [`verify`].
fn open(package: &Path) -> LogResult<(SnapshotManifest, BTreeMap<String, PathBuf>)> {
    let mut found = files_below(package)?;
    let mut take = |name: &str| {
        found
            .remove(name)
            .ok_or_else(|| damaged(format!("no {name}, the package is not complete")))
    };
    let (text, expected) = (fs::read(take(MANIFEST)?)?, fs::read(take(MANIFEST_HASH)?)?);
    if hex(&Sha256::digest(&text)).as_bytes() != expected.trim_ascii() {
        return Err(damaged("the manifest is damaged"));
    }
    let value: serde_json::Value = serde_json::from_slice(&text)?;
    if value["format"] != FORMAT {
        return Err(damaged(format!(
            "this version reads format {FORMAT}, not {}",
            value["format"]
        )));
    }
    let manifest: SnapshotManifest = serde_json::from_value(value)?;
    for file in &manifest.files {
        let path = found
            .get(&file.path)
            .ok_or_else(|| damaged(format!("'{}' is missing", file.path)))?;
        let bytes = fs::metadata(path)?.len();
        if bytes != file.bytes {
            return Err(damaged(format!(
                "'{}' has {bytes} bytes instead of {}",
                file.path, file.bytes
            )));
        }
    }
    // Lengths match for every name in the manifest, so what is left over has no name there.
    if found.len() != manifest.files.len() {
        let known: std::collections::HashSet<_> = manifest.files.iter().map(|f| &f.path).collect();
        let extra = found.keys().find(|path| !known.contains(path));
        return Err(damaged(format!("unexpected file {extra:?}")));
    }
    Ok((manifest, found))
}

fn check(file: &SnapshotFile, source: &Path, target: impl Write) -> LogResult<()> {
    if hash(File::open(source)?, target)? == (file.bytes, file.sha256.clone()) {
        Ok(())
    } else {
        Err(damaged(format!("'{}' is damaged", file.path)))
    }
}

/// Reads the whole package and compares every file with the manifest.
///
/// # Errors
/// Names what is damaged, missing or not expected, or returns I/O errors.
pub fn verify(package: &Path) -> LogResult<SnapshotManifest> {
    let (manifest, found) = open(package)?;
    for file in &manifest.files {
        check(file, &found[&file.path], std::io::sink())?;
    }
    Ok(manifest)
}

/// Who a snapshot is restored for.
#[derive(Debug, Clone)]
pub struct Restore<'a> {
    /// Package to read. It is not changed.
    pub package: &'a Path,
    /// Data directory to create. It must be missing or empty.
    pub target: &'a Path,
    /// Member that will use the directory.
    pub node_id: u64,
    /// The other members. The node itself may be among them.
    pub peers: &'a [u64],
    /// Where the consensus journal goes, relative to `target`.
    pub journal: &'a str,
}

impl Restore<'_> {
    /// Verifies the package while it copies the files, and creates `target` in one step at the
    /// end. `place` gives the path below `target` for each file but the consensus state.
    ///
    /// # Errors
    /// Refuses a damaged package, another set of members, a file without a place and a directory
    /// that holds data. `target` is not touched then.
    pub fn run(&self, place: impl Fn(&str) -> Option<String>) -> LogResult<SnapshotManifest> {
        let (manifest, found) = open(self.package)?;
        let mut members: Vec<u64> = self.peers.iter().copied().chain([self.node_id]).collect();
        members.sort_unstable();
        members.dedup();
        if members != manifest.members {
            return Err(LogError::InvalidArgument(format!(
                "the snapshot belongs to members {:?}, not {members:?}",
                manifest.members
            )));
        }
        let mut plan = Vec::with_capacity(manifest.files.len());
        for file in &manifest.files {
            let to = if file.path == RAFT_FILE {
                None
            } else {
                let to = place(&file.path)
                    .ok_or_else(|| damaged(format!("no place for '{}'", file.path)))?;
                Some(to)
            };
            plan.push((file, to));
        }
        let vacant = match fs::read_dir(self.target) {
            Ok(mut entries) => entries.next().is_none(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
            Err(e) => return Err(e.into()),
        };
        if !vacant {
            return Err(LogError::InvalidArgument(format!(
                "{} is not empty; a snapshot is only restored into an empty directory",
                self.target.display()
            )));
        }
        let parent = match self.target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        fs::create_dir_all(parent)?;
        let stage = parent.join(format!(".restoring-{}", uuid::Uuid::now_v7()));
        private_dir(&stage)?;
        let result = self.fill(&stage, &found, &plan);
        if let Err(e) = result {
            let _ = fs::remove_dir_all(&stage);
            return Err(e);
        }
        Ok(manifest)
    }

    fn fill(
        &self,
        stage: &Path,
        found: &BTreeMap<String, PathBuf>,
        plan: &[(&SnapshotFile, Option<String>)],
    ) -> LogResult<()> {
        let mut consensus = None;
        for (file, to) in plan {
            let source = &found[&file.path];
            let Some(to) = to else {
                let mut text = Vec::new();
                check(file, source, &mut text)?;
                consensus = Some(text);
                continue;
            };
            let to = stage.join(to);
            fs::create_dir_all(to.parent().unwrap_or(stage))?;
            let copy = private_file(&to)?;
            check(file, source, &copy)?;
            copy.sync_all()?;
        }
        let consensus = consensus.ok_or_else(|| damaged("no consensus state"))?;
        let journal = stage.join(self.journal);
        fs::create_dir_all(journal.parent().unwrap_or(stage))?;
        crate::raft::restore_journal(&journal, self.node_id, self.peers, &consensus)?;
        if self.target.exists() {
            // Fails if something was put there in the meantime.
            fs::remove_dir(self.target)?;
        }
        self::place(stage, self.target)
    }
}
