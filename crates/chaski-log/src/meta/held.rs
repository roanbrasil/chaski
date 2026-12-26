//! Receipts of confirmed events, kept in memory until the log is synced.
//!
//! A publication does not wait for `meta.redb`. After a crash the log rebuilds the receipts that
//! never got there, so they need no note, unlike the ones in [`super::settle`].
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::MetaStore;
use super::settle::{Unsettled, partition_key};
use crate::{IdempotencyRecord, StreamId};

/// Beyond this, publications write their own receipts. It bounds memory on a stalled disk, and is
/// enough for about two million receipts.
const MAX_HELD_BYTES: usize = if cfg!(test) { 3 } else { 384 } * 1024 * 1024;

/// A receipt that is not in `meta.redb` yet.
#[derive(Debug, Clone)]
pub struct Held(Arc<Entry>);

/// Kept small, because many of them wait while the disk is behind.
#[derive(Debug)]
struct Entry {
    key: Box<str>,
    stream: Arc<Owner>,
    sequence: u64,
    timestamp_ns: i64,
    sha256: [u8; 32],
    partition: u32,
}

#[derive(Debug)]
struct Owner {
    id: StreamId,
    stream_id: String,
}

impl Held {
    pub(super) fn key(&self) -> &str {
        &self.0.key
    }

    pub(super) fn stream_id(&self) -> &str {
        &self.0.stream.stream_id
    }

    pub(super) fn receipt(&self) -> IdempotencyRecord {
        IdempotencyRecord {
            partition: self.0.partition,
            sequence: self.0.sequence,
            timestamp_ns: self.0.timestamp_ns,
            payload_sha256: to_hex(&self.0.sha256),
        }
    }

    pub(super) fn note(&self) -> Unsettled {
        Unsettled {
            stream_id: self.stream_id().to_owned(),
            partition: partition_key(&self.0.stream.id, self.0.partition),
            sequence: self.0.sequence,
        }
    }

    /// Memory of the entry, its key and its places in the collections, roughly.
    fn size(&self) -> usize {
        160 + self.0.key.len()
    }
}

/// Lowercase hexadecimal digits.
#[must_use]
pub fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        for digit in [byte >> 4, byte & 15] {
            out.push(char::from(HEX[usize::from(digit)]));
        }
    }
    out
}

/// Reads what [`to_hex`] wrote for a SHA-256 value.
fn sha256_from_hex(hex: &str) -> Option<[u8; 32]> {
    let mut out = [0; 32];
    if hex.len() != 64 {
        return None;
    }
    for (byte, digits) in out.iter_mut().zip(hex.as_bytes().as_chunks::<2>().0) {
        let digit = |d: u8| {
            char::from(d)
                .to_digit(16)
                .and_then(|d| u8::try_from(d).ok())
        };
        *byte = (digit(digits[0])? << 4) | digit(digits[1])?;
    }
    Some(out)
}

/// Finds a held receipt by its key.
impl std::borrow::Borrow<str> for Held {
    fn borrow(&self) -> &str {
        self.key()
    }
}

impl std::hash::Hash for Held {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

impl PartialEq for Held {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Held {}

#[derive(Debug, Default)]
pub(super) struct Receipts {
    state: Mutex<State>,
    /// Counts deleted and replaced streams.
    changes: AtomicU64,
}

#[derive(Debug, Default)]
struct State {
    /// Every held receipt.
    known: HashSet<Held>,
    /// The ones no sync has covered yet.
    waiting: Vec<Held>,
    /// Memory of `known`.
    bytes: usize,
}

impl State {
    fn remove(&mut self, held: &Held) {
        if self.known.remove(held) {
            self.bytes -= held.size();
        }
    }
}

impl Receipts {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.state().known.is_empty()
    }

    /// Call before a stream changes its identity.
    pub(super) fn stream_changes(&self) {
        self.changes.fetch_add(1, Ordering::SeqCst);
    }

    /// Call once the stream is gone.
    pub(super) fn forget(&self, prefix: &str) {
        let mut state = self.state();
        state.known.retain(|held| !held.key().starts_with(prefix));
        state.waiting.retain(|held| !held.key().starts_with(prefix));
        state.bytes = state.known.iter().map(Held::size).sum();
    }

    /// The held receipts for `keys`, with the identity of their stream.
    pub(super) fn get<'a>(&self, keys: impl Iterator<Item = &'a str>) -> Vec<Option<Held>> {
        let state = self.state();
        keys.map(|key| state.known.get(key).cloned()).collect()
    }

    /// Forgets receipts that `meta.redb` now has, or that lost their stream.
    pub(super) fn stored(&self, items: &[Held]) {
        let mut state = self.state();
        for item in items {
            let same = state
                .known
                .get(item)
                .is_some_and(|held| Arc::ptr_eq(&held.0, &item.0));
            if same {
                state.remove(item);
            }
        }
    }
}

impl MetaStore {
    /// Changes whenever a stream is deleted or replaced. Read it before the stream.
    #[must_use]
    pub fn stream_epoch(&self) -> u64 {
        self.held.changes.load(Ordering::SeqCst)
    }

    /// Keeps the receipts of stored events, by message ID, in memory. Returns `false`, and keeps
    /// nothing, if a stream changed since `epoch` or too many receipts wait for the disk.
    #[must_use]
    pub fn hold_receipts(
        &self,
        stream: &StreamId,
        stream_id: &str,
        receipts: &[(String, IdempotencyRecord)],
        epoch: u64,
    ) -> bool {
        let stream_key = stream.key();
        let owner = Arc::new(Owner {
            id: stream.clone(),
            stream_id: stream_id.to_owned(),
        });
        let mut entries = Vec::with_capacity(receipts.len());
        for (message_id, receipt) in receipts {
            let Some(sha256) = sha256_from_hex(&receipt.payload_sha256) else {
                return false;
            };
            entries.push(Held(Arc::new(Entry {
                key: format!("{stream_key}/{message_id}").into(),
                stream: Arc::clone(&owner),
                sequence: receipt.sequence,
                timestamp_ns: receipt.timestamp_ns,
                sha256,
                partition: receipt.partition,
            })));
        }
        let added: usize = entries.iter().map(Held::size).sum();
        let mut state = self.held.state();
        if self.stream_epoch() != epoch || state.bytes + added > MAX_HELD_BYTES {
            return false;
        }
        for held in &entries {
            state.remove(held);
            state.known.insert(held.clone());
        }
        state.bytes += added;
        state.waiting.extend(entries);
        true
    }

    /// Takes the receipts that wait for a sync. They stay visible to readers. Sync the log, then
    /// pass them to [`super::batch::CommitQueue::store`], or back to [`Self::keep_held`].
    #[must_use]
    pub fn take_held(&self) -> Vec<Held> {
        std::mem::take(&mut self.held.state().waiting)
    }

    /// Puts receipts back after a failed sync or commit.
    pub fn keep_held(&self, items: Vec<Held>) {
        let mut state = self.held.state();
        let mut items: Vec<_> = items
            .into_iter()
            .filter(|item| state.known.contains(item))
            .collect();
        items.append(&mut state.waiting);
        state.waiting = items;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::StreamConfig;

    #[test]
    fn a_checksum_survives_and_a_malformed_one_is_refused() {
        let bytes: Vec<u8> = (100..132).collect();
        let hex = to_hex(&bytes);
        assert_eq!(sha256_from_hex(&hex).unwrap(), *bytes);
        assert!(sha256_from_hex(&hex[1..]).is_none());
        assert!(sha256_from_hex(&hex.replace('6', "g")).is_none());
    }

    #[test]
    fn memory_is_bounded_and_given_back() {
        let dir = tempfile::tempdir().unwrap();
        let db = MetaStore::open(&dir.path().join("meta.redb")).unwrap();
        let config = StreamConfig::new("default", "s");
        let id = config.id();
        let stream_id = db.create_stream(config, 1).unwrap().stream_id;
        let hold = |message_id: String| {
            let receipt = IdempotencyRecord {
                partition: 0,
                sequence: 1,
                timestamp_ns: 1,
                payload_sha256: to_hex(&[7; 32]),
            };
            db.hold_receipts(&id, &stream_id, &[(message_id, receipt)], 0)
        };
        // Long IDs count with their length.
        let long = "x".repeat(MAX_HELD_BYTES / 3);
        assert!(hold(format!("a{long}")) && hold(format!("b{long}")));
        assert!(!hold(format!("c{long}")));
        let items = db.take_held();
        db.held.stored(&items);
        assert_eq!(db.held.state().bytes, 0);
        assert!(hold(format!("c{long}")));
        db.held.forget("default/s/");
        assert_eq!(db.held.state().bytes, 0);
    }
}
