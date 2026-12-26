//! Restores a cluster snapshot into the data directory of one member.
//!
//! [`chaski_log::RaftNode::create_snapshot`] writes the package. Restoring works offline: the
//! member starts from the new directory as if it had applied the log up to the snapshot.
use std::path::Path;

use chaski_log::LogResult;
use chaski_log::snapshot::{Restore, STREAMS, SnapshotManifest};

/// Data directory of the quorum broker, below the root given to [`crate::Broker::open_quorum`].
pub(crate) const QUORUM_DIR: &str = "quorum-v1";
pub(crate) const META_FILE: &str = "stores/meta.redb";

/// File of the control handler registered for `prefix` in a package.
pub(crate) fn control_file(prefix: &str) -> String {
    format!("control/{prefix}.redb")
}

/// Creates `root`, the directory for [`crate::Broker::open_quorum_with`], from a package.
///
/// `control` names the file below `root` that each control handler opens, by the prefix it is
/// registered for.
///
/// The directory must be missing or empty. A member that is restored has forgotten the votes it
/// gave after the snapshot. Restore every member of a stopped cluster from the same package, or a
/// single member only while all the others are running.
///
/// # Errors
/// Refuses a damaged or incomplete package, a package of other members, one with control state
/// that `control` does not name, and a directory that holds data. Nothing is created then.
pub fn restore(
    package: &Path,
    root: &Path,
    node_id: u64,
    peers: &[u64],
    control: &[(&str, &str)],
) -> LogResult<SnapshotManifest> {
    Restore {
        package,
        target: root,
        node_id,
        peers,
        journal: &format!("{QUORUM_DIR}/consensus.redb"),
    }
    .run(|path| {
        if path == META_FILE {
            return Some(format!("{QUORUM_DIR}/meta.redb"));
        }
        if path.starts_with(STREAMS) {
            return Some(format!("{QUORUM_DIR}/{path}"));
        }
        control
            .iter()
            .find(|(prefix, _)| control_file(prefix) == path)
            .map(|(_, file)| (*file).to_owned())
    })
}
