//! openraft's own log storage suite, run against the redb journal.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use openraft::StorageError;
use openraft::storage::RaftLogStorage;
use openraft::testing::log::{StoreBuilder, Suite};
use tempfile::TempDir;

use super::journal::{CACHE_BYTES, Journal, LogStorage};
use super::machine::Machine;
use super::types::{Membership, TypeConfig};
use crate::embedded::EmbeddedLogStore;

struct Builder {
    cache_bytes: usize,
}

impl StoreBuilder<TypeConfig, LogStorage, Machine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, LogStorage, Machine), StorageError<TypeConfig>> {
        let dir = tempfile::tempdir().unwrap();
        let members = Membership::new_with_defaults(vec![[1].into()], []);
        let journal = Journal::open(&dir.path().join("j.redb"), 1, &[], &members, false)
            .await
            .unwrap()
            .journal;
        let mut log = LogStorage {
            journal: Arc::clone(&journal),
            max_batch_bytes: usize::MAX,
            cache_bytes: self.cache_bytes,
        };
        // The suite expects a log without our first entry.
        log.truncate_after(None).await.unwrap();
        let store = Arc::new(EmbeddedLogStore::open(dir.path()).unwrap());
        let machine = Machine::new(store, journal, members, None, Arc::default());
        Ok((dir, log, machine))
    }
}

type Log = Suite<TypeConfig, LogStorage, Machine, Builder, TempDir>;

macro_rules! suite {
    ($($case:ident),* $(,)?) => {
        async fn run(cache_bytes: usize) {
            let builder = Builder { cache_bytes };
            $({
                let (_dir, log, machine) = builder.build().await.unwrap();
                Log::$case(log, machine).await.expect(stringify!($case));
            })*
        }
    };
}

// The rest of the suite changes members through the log or installs snapshots, which this node
// does not support.
suite!(
    save_vote,
    get_log_entries,
    limited_get_log_entries,
    leader_bounded_stream,
    entries_stream,
    try_get_log_entry,
    log_reader_reads_new_entries,
    initial_logs,
    get_log_state,
    get_log_id,
    purge_logs_upto_0,
    purge_logs_upto_5,
    purge_logs_upto_20,
    delete_logs_after_11,
    delete_logs_after_5,
    delete_logs_after_0,
    delete_logs_after_none,
    append_to_log,
);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_journal_passes_the_openraft_log_suite() {
    run(CACHE_BYTES).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_journal_passes_the_openraft_log_suite_when_entries_are_read_from_disk() {
    run(0).await;
}
