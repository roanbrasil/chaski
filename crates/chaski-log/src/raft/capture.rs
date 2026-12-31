//! Snapshots of a member's whole state at one log position.
//!
//! The state is fixed inside the state machine, between two entries, so all of it belongs to the
//! same position. That part only takes read transactions, hard links and a copy of the
//! deduplication keys. Files are written afterwards, while the node applies entries again.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::NodeId;
use super::journal::{Purged, create_from_snapshot, err};
use super::machine::Machine;
use super::node::{RaftNode, membership};
use super::types::Vote;
use crate::error::{LogError, LogResult};
use crate::segment::fork::ForkCopy;
use crate::snapshot::{
    FORMAT, RAFT_FILE, STREAMS, SnapshotManifest, StoreExport, package_file, private_dir, seal,
};

/// Directory for finished packages, beside the journal. Hard links need the same filesystem.
const DIR: &str = "snapshots";
const PARTIAL: &str = ".partial-";

/// A finished snapshot.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotReport {
    /// Directory of the package.
    pub path: PathBuf,
    /// What it holds.
    pub manifest: SnapshotManifest,
    /// How long this node applied no entries.
    pub paused: Duration,
}

/// The consensus state in a package.
#[derive(Serialize, Deserialize)]
struct Consensus {
    vote: Option<Vote>,
    purged: Purged,
}

/// State fixed at one log position, not written yet.
struct Capture {
    consensus: Consensus,
    segments: Vec<ForkCopy>,
    stores: Vec<StoreExport>,
    paused: Duration,
}

impl Machine {
    async fn capture(&mut self, stage: &Path) -> LogResult<Capture> {
        let started = Instant::now();
        if self.progress.stopped.load(Ordering::Acquire) {
            return Err(err("faulted node"));
        }
        let hook = self
            .hook
            .as_ref()
            .ok_or_else(|| err("this node replicates no broker state"))?;
        // Segments first: a receipt without its event is repaired by a restart, an event without
        // its receipt could be stored twice.
        let (cursors, segments) = self.store.begin_copy(&stage.join(STREAMS)).await?;
        let stores = hook.export().await?;
        Ok(Capture {
            consensus: Consensus {
                vote: self.journal.vote(),
                purged: Purged::new(self.applied, &cursors, &self.dedup),
            },
            segments,
            stores,
            paused: started.elapsed(),
        })
    }
}

impl RaftNode {
    /// Where a file of the snapshot `name` lies, for sending it to another member. The file may
    /// not exist. `None` without a durable journal and for names that no snapshot can have.
    #[must_use]
    pub fn snapshot_file(&self, name: &str, path: &str) -> Option<PathBuf> {
        package_file(&self.root.as_ref()?.join(DIR), name, path)
    }

    /// Writes a snapshot of everything this member applied into a new package in the directory
    /// `snapshots` beside the journal.
    ///
    /// Any member can do it. It applies no entries for a moment, which delays writers if it is the
    /// leader, so a follower is the better choice. Closed segments share their disk space with the
    /// package. Packages are never removed.
    ///
    /// The work goes on if the caller stops waiting.
    ///
    /// # Errors
    /// Needs a durable, healthy node whose hook can export its state, and no other snapshot in
    /// progress. A failure leaves no package.
    pub async fn create_snapshot(&self) -> LogResult<SnapshotReport> {
        self.durable_and_healthy()?;
        let root = self
            .root
            .as_ref()
            .ok_or_else(|| err("no durable journal"))?;
        let dir = root.join(DIR);
        let busy = Arc::clone(&self.exporting)
            .try_lock_owned()
            .map_err(|_| LogError::InvalidArgument("a snapshot is already being written".into()))?;
        let core = self.core().await?.clone();
        let node_id = self.node_id();
        let members = membership(node_id, &self.peers).voter_ids().collect();
        tokio::spawn(async move {
            let _busy = busy;
            prepare(&dir)?;
            let stage = dir.join(format!("{PARTIAL}{}", uuid::Uuid::now_v7()));
            private_dir(&stage)?;
            let work = async {
                let to = stage.clone();
                let capture = core
                    .with_state_machine(move |machine| {
                        Box::pin(async move { machine.capture(&to).await })
                    })
                    .await
                    .map_err(err)??;
                let from = stage.clone();
                tokio::task::spawn_blocking(move || capture.write(&from, &dir, node_id, members))
                    .await
                    .map_err(err)?
            };
            let result = work.await;
            if result.is_err() {
                let _ = fs::remove_dir_all(&stage);
            }
            result
        })
        .await
        .map_err(err)?
    }
}

/// Creates the directory for packages and removes what an interrupted process left in it.
fn prepare(dir: &Path) -> LogResult<()> {
    if !dir.exists() {
        private_dir(dir)?;
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(PARTIAL) {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}

impl Capture {
    fn write(
        self,
        stage: &Path,
        dir: &Path,
        node_id: NodeId,
        members: Vec<NodeId>,
    ) -> LogResult<SnapshotReport> {
        for segments in self.segments {
            segments.finish()?;
        }
        for store in self.stores {
            let path = stage.join(&store.path);
            fs::create_dir_all(path.parent().unwrap_or(stage))?;
            (store.write)(&path)?;
        }
        let at = self.consensus.purged.log_id;
        let file = fs::File::create_new(stage.join(RAFT_FILE))?;
        let mut out = std::io::BufWriter::new(file);
        serde_json::to_writer(&mut out, &self.consensus)?;
        std::io::Write::flush(&mut out)?;
        drop(out);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let now = u64::try_from(now.as_millis()).unwrap_or(u64::MAX);
        let path = dir.join(format!("{:020}-{now}", at.index));
        let manifest = seal(
            stage,
            &path,
            SnapshotManifest {
                format: FORMAT,
                chaski_version: env!("CARGO_PKG_VERSION").to_owned(),
                created_at_ms: now,
                node_id,
                members,
                index: at.index,
                term: at.leader_id.term,
                files: Vec::new(),
            },
        )?;
        Ok(SnapshotReport {
            path,
            manifest,
            paused: self.paused,
        })
    }
}

/// Creates the journal of `node_id` from the consensus state in a package.
pub(crate) fn restore_journal(
    path: &Path,
    node_id: NodeId,
    peers: &[NodeId],
    consensus: &[u8],
) -> LogResult<()> {
    let Consensus { vote, purged } = serde_json::from_slice(consensus)?;
    let mut peers: Vec<NodeId> = peers.iter().copied().filter(|p| *p != node_id).collect();
    peers.sort_unstable();
    peers.dedup();
    // A vote that a majority granted is a fact for every member. Any other belongs to the member
    // that wrote the package. Voting for itself in that term is always safe: it can then grant
    // the term to nobody else.
    let vote = match vote {
        Some(vote) if vote.committed => vote,
        other => {
            let term = other.map_or(0, |v| v.leader_id().term);
            Vote::new(term.max(purged.log_id.leader_id.term), node_id)
        }
    };
    create_from_snapshot(path, node_id, &peers, &vote, &purged)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::raft::{ApplyHook, DedupKey, RaftCommand};
    use crate::snapshot::{Restore, verify};
    use crate::store::{LocalSequencer, LogStore};
    use crate::{
        AppendReceipt, EmbeddedLogStore, FsyncPolicy, LogRecord, SegmentOptions,
        SingleNodeTransport, StreamId,
    };

    #[derive(Debug)]
    struct Stateless;

    #[async_trait::async_trait]
    impl ApplyHook for Stateless {
        async fn applied(
            &self,
            _: u64,
            _: &RaftCommand,
            _: Option<&AppendReceipt>,
        ) -> LogResult<()> {
            Ok(())
        }
        async fn export(&self) -> LogResult<Vec<StoreExport>> {
            Ok(Vec::new())
        }
    }

    async fn open(dir: &Path) -> Arc<RaftNode> {
        let options = SegmentOptions {
            max_segment_bytes: 600,
            ..SegmentOptions::default()
        };
        let sequencer = Arc::new(LocalSequencer::new());
        let store = EmbeddedLogStore::open_with_options(dir, options, sequencer).unwrap();
        let node = RaftNode::new(1, vec![], Arc::new(store), Arc::new(SingleNodeTransport))
            .with_hook(Arc::new(Stateless));
        let node = Arc::new(node.recover(dir).await.unwrap());
        assert!(node.start_election().await);
        node
    }

    async fn append(node: &Arc<RaftNode>, n: u64) -> (AppendReceipt, bool) {
        let record = LogRecord {
            key: bytes::Bytes::new(),
            headers: bytes::Bytes::new(),
            payload: format!("event-{n}").into(),
            timestamp_ns: 1,
            ttl_ms: 0,
            deliver_at_ns: 0,
        };
        let key = DedupKey {
            key: n.to_string(),
            digest: n.to_string(),
        };
        let stream = StreamId::new("default", "s");
        node.propose_append_outcome(stream, 0, FsyncPolicy::Os, vec![record], None, Some(key))
            .await
            .unwrap()
    }

    /// The source goes on writing to its last segment, and later restarts, while the package
    /// shares its closed segments.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_package_keeps_its_content_while_the_source_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let (source, copy) = (dir.path().join("source"), dir.path().join("copy"));
        let node = open(&source).await;
        for n in 1..=30 {
            assert_eq!(append(&node, n).await.0.first_sequence, n);
        }
        let report = node.create_snapshot().await.unwrap();
        let segments = report.manifest.files.iter();
        assert!(segments.filter(|f| f.path.starts_with(STREAMS)).count() > 3);
        for n in 31..=60 {
            append(&node, n).await;
        }
        drop(node);
        let node = open(&source).await;
        append(&node, 61).await;
        assert_eq!(verify(&report.path).unwrap(), report.manifest);

        let restore = Restore {
            package: &report.path,
            target: &copy,
            node_id: 1,
            peers: &[],
            journal: "consensus.redb",
        };
        restore.run(|path| Some(path.to_owned())).unwrap();
        // Twice, because the second start reads what the first one wrote.
        for next in [31, 32] {
            let node = open(&copy).await;
            assert!(node.current_term() > report.manifest.term);
            for n in 1..=30 {
                let (receipt, repeated) = append(&node, n).await;
                assert!(repeated && receipt.first_sequence == n);
            }
            assert_eq!(append(&node, next).await.0.first_sequence, next);
            let stream = StreamId::new("default", "s");
            let read = node.store().read(&stream, 0, 1, 100, usize::MAX).await;
            let read = read.unwrap();
            let expected: Vec<_> = (1..=next).map(|n| format!("event-{n}")).collect();
            assert_eq!(
                read.iter().map(|r| r.payload.clone()).collect::<Vec<_>>(),
                expected
            );
        }
    }
}
