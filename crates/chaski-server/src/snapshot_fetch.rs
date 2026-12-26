//! Copies a cluster snapshot from another member over HTTP.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, bail};
use chaski_core::snapshot::{DESCRIPTION, Download, SnapshotFile, SnapshotManifest};
use reqwest::{Response, StatusCode, header};
use tokio::time::sleep;

/// Attempts in a row that brought no new byte.
const ATTEMPTS: u32 = 10;
const PAUSE: Duration = Duration::from_secs(1);
/// The manifest is read into memory.
const MAX_DESCRIPTION: usize = 256 * 1024 * 1024;

/// The member that has or makes the snapshot.
#[derive(Clone)]
pub struct SnapshotSource {
    /// HTTP address of the member, such as `https://member-2:8080`.
    pub url: String,
    /// Credential of an administrator. Empty for a broker without access control.
    pub token: String,
}

impl std::fmt::Debug for SnapshotSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotSource")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

struct Source {
    http: reqwest::Client,
    base: String,
    token: String,
}

/// Copies a snapshot into the directory `dir` and returns where it is.
///
/// Without a `name` it continues the copy that was interrupted in `dir`, or else asks the member
/// for a new snapshot. The package appears under its name only when every file was compared with
/// the manifest.
///
/// # Errors
/// Fails if the member refuses or stays out of reach, and on damaged data. What has arrived stays
/// for the next call.
pub async fn fetch_cluster_snapshot(
    source: &SnapshotSource,
    dir: &Path,
    name: Option<&str>,
) -> anyhow::Result<(PathBuf, SnapshotManifest)> {
    let source = Source {
        http: reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
        base: source.url.trim_end_matches('/').to_owned(),
        token: source.token.clone(),
    };
    let name = match name {
        Some(name) => name.to_owned(),
        None => match Download::interrupted(dir)? {
            Some(name) => name,
            None => source.create().await?,
        },
    };
    let [text, hash] = DESCRIPTION.map(|file| source.read(&name, file));
    let copy = Arc::new(Download::open(dir, &name, &text.await?, &hash.await?)?);
    for file in &copy.manifest().files {
        source.copy(&name, &copy, file).await?;
    }
    Ok(tokio::task::spawn_blocking(move || copy.finish()).await??)
}

impl Source {
    async fn create(&self) -> anyhow::Result<String> {
        let url = format!("{}/admin/v1/cluster/snapshot", self.base);
        // The answer comes when the snapshot is complete, which can take longer than any pause
        // between two packets of a file.
        let request = self.http.post(url).timeout(Duration::from_secs(3600));
        let answer: serde_json::Value = accept(request.bearer_auth(&self.token).send().await?)
            .await?
            .json()
            .await?;
        let name = answer["name"].as_str();
        Ok(name.context("the member named no snapshot")?.to_owned())
    }

    async fn get(&self, name: &str, path: &str, from: u64) -> anyhow::Result<Response> {
        let mut url = reqwest::Url::parse(&self.base)?;
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("'{}' is not an HTTP address", self.base))?
            .pop_if_empty()
            .extend(["admin", "v1", "cluster", "snapshots", name])
            .extend(path.split('/'));
        let mut request = self.http.get(url).bearer_auth(&self.token);
        if from > 0 {
            request = request.header(header::RANGE, format!("bytes={from}-"));
        }
        Ok(request.send().await?)
    }

    async fn read(&self, name: &str, path: &str) -> anyhow::Result<Vec<u8>> {
        let mut answer = accept(self.get(name, path, 0).await?).await?;
        let mut content = Vec::new();
        while let Some(bytes) = answer.chunk().await? {
            if content.len() + bytes.len() > MAX_DESCRIPTION {
                bail!("{path} is too large");
            }
            content.extend_from_slice(&bytes);
        }
        Ok(content)
    }

    async fn copy(
        &self,
        name: &str,
        copy: &Arc<Download>,
        file: &SnapshotFile,
    ) -> anyhow::Result<()> {
        let mut failures = 0;
        loop {
            let (mut part, start) = copy.part(file)?;
            if start == file.bytes {
                break;
            }
            let mut at = start;
            let result = self.append(name, file, &mut part, &mut at).await;
            let Err(error) = result else { continue };
            if error.is::<Refused>() {
                return Err(error);
            }
            failures = if at > start { 1 } else { failures + 1 };
            if failures == ATTEMPTS {
                return Err(error.context(format!("cannot fetch '{}'", file.path)));
            }
            tracing::warn!(file = %file.path, at, %error, "snapshot transfer interrupted, trying again");
            sleep(PAUSE).await;
        }
        let (copy, file) = (Arc::clone(copy), file.clone());
        Ok(tokio::task::spawn_blocking(move || copy.check(&file)).await??)
    }

    /// Appends the rest of `file` to `part`, from byte `at` on.
    async fn append(
        &self,
        name: &str,
        file: &SnapshotFile,
        part: &mut std::fs::File,
        at: &mut u64,
    ) -> anyhow::Result<()> {
        let mut answer = accept(self.get(name, &file.path, *at).await?).await?;
        if *at > 0 && answer.status() != StatusCode::PARTIAL_CONTENT {
            return Err(Refused("the member does not send parts of files".to_owned()).into());
        }
        while let Some(bytes) = answer.chunk().await? {
            if *at + bytes.len() as u64 > file.bytes {
                return Err(Refused(format!("'{}' is longer than announced", file.path)).into());
            }
            part.write_all(&bytes)?;
            *at += bytes.len() as u64;
        }
        if *at < file.bytes {
            bail!("the file ended early");
        }
        Ok(())
    }
}

/// An answer that another attempt would not change.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Refused(String);

async fn accept(answer: Response) -> anyhow::Result<Response> {
    let status = answer.status();
    if status.is_success() {
        return Ok(answer);
    }
    let text = answer.text().await.unwrap_or_default();
    let text: String = text.chars().take(300).collect();
    let reason = format!("the member answered {status} {text}");
    if status.is_client_error() {
        return Err(Refused(reason.trim_end().to_owned()).into());
    }
    bail!("{reason}")
}
