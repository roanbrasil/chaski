//! Decoded stream metadata. Every publication needs it, and it rarely changes.
use std::collections::HashMap;
use std::sync::{PoisonError, RwLock, RwLockWriteGuard};

use crate::{StreamId, StreamMetadata};

/// Beyond this many streams, the cache starts over.
const MAX_STREAMS: usize = 10_000;

#[derive(Debug, Default)]
pub(super) struct Streams(RwLock<State>);

#[derive(Debug, Default)]
struct State {
    /// Counts changes, so that a reader does not keep what it read before one.
    changes: u64,
    known: HashMap<StreamId, StreamMetadata>,
}

impl Streams {
    fn write(&self) -> RwLockWriteGuard<'_, State> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// The cached stream, or the state to pass to [`Self::keep`] after reading the database.
    pub(super) fn get(&self, id: &StreamId) -> Result<StreamMetadata, u64> {
        let state = self.0.read().unwrap_or_else(PoisonError::into_inner);
        state.known.get(id).cloned().ok_or(state.changes)
    }

    pub(super) fn keep(&self, id: &StreamId, stream: &StreamMetadata, changes: u64) {
        let mut state = self.write();
        if state.changes == changes {
            if state.known.len() >= MAX_STREAMS {
                state.known.clear();
            }
            state.known.insert(id.clone(), stream.clone());
        }
    }

    /// Call after the commit and before its writer returns.
    pub(super) fn changed(&self, id: &StreamId) {
        let mut state = self.write();
        state.changes += 1;
        state.known.remove(id);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::{MetaStore, StreamConfig};

    #[test]
    fn a_change_is_visible_at_once_and_late_readers_do_not_undo_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = MetaStore::open(&dir.path().join("meta.redb")).unwrap();
        let mut config = StreamConfig::new("default", "s");
        config.partitions = 1;
        let id = config.id();
        let first = db.create_stream(config.clone(), 1).unwrap();
        let before = db.streams.get(&id).unwrap_err();
        assert_eq!(db.get_stream(&id).unwrap().unwrap().config.partitions, 1);
        assert!(db.streams.get(&id).is_ok());

        assert!(db.expand(&id, 3).unwrap());
        assert_eq!(db.get_stream(&id).unwrap().unwrap().config.partitions, 3);
        let mut adopted = first.clone();
        adopted.stream_id = "other".into();
        db.adopt_stream(&adopted).unwrap();
        assert_eq!(db.get_stream(&id).unwrap().unwrap().stream_id, "other");

        db.delete_stream(&id).unwrap();
        db.streams.keep(&id, &first, before);
        assert!(db.get_stream(&id).unwrap().is_none());
        let second = db.create_stream(config, 2).unwrap();
        assert_eq!(
            db.get_stream(&id).unwrap().unwrap().stream_id,
            second.stream_id
        );
    }
}
