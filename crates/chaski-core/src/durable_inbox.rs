//! Local transactional inbox used by the HTTP server.
use crate::{InboxClaimRequest, InboxClaimResponse, InboxStats, now_ns};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

type Identity<'a> = (&'a str, &'a str, &'a str);
const CLAIMS: TableDefinition<'_, Identity<'_>, (i64, i64)> = TableDefinition::new("claims");
const CURSOR: TableDefinition<'_, u8, Identity<'_>> = TableDefinition::new("cleanup_cursor");
const CLEANUP_BATCH: usize = 16;
/// New claims, of all groups together, between two cleanup scans.
const CLEANUP_EVERY: u64 = 8;

const COUNTS: TableDefinition<'_, &str, (u64, u64)> = TableDefinition::new("counts");

/// Claims and counters commit together before acknowledgement.
#[derive(Debug)]
pub struct DurableInbox {
    db: Database,
    /// New claims since the start. Opening the database removes every expired claim, so this
    /// count does not have to survive a restart.
    claimed: AtomicU64,
}

impl DurableInbox {
    /// Opens the local database.
    /// # Errors
    /// Returns an error if storage cannot be opened or initialized.
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let db = Database::create(path)?;
        let tx = db.begin_write()?;
        let now = now_ns();
        tx.open_table(CLAIMS)?
            .retain(|_, (_, expiry)| expiry > now)?;
        tx.open_table(COUNTS)?;
        tx.commit()?;
        Ok(Self {
            db,
            claimed: AtomicU64::new(0),
        })
    }

    /// Records a delivery or recognizes a live claim.
    /// # Errors
    /// Returns an error if the transaction cannot be committed.
    pub fn claim(
        &self,
        group: &str,
        req: &InboxClaimRequest,
    ) -> anyhow::Result<InboxClaimResponse> {
        let tx = self.db.begin_write()?;
        let now = now_ns();
        let key = (group, req.source.as_str(), req.event_id.as_str());
        let (duplicate, first, expires) = {
            let mut claims = tx.open_table(CLAIMS)?;
            let mut counts = tx.open_table(COUNTS)?;
            let (unique, repeats) = counts.get(group)?.map(|v| v.value()).unwrap_or_default();
            let prior = claims.get(key)?.map(|v| v.value());
            if let Some((first, expiry)) = prior.filter(|(_, expiry)| *expiry > now) {
                counts.insert(group, (unique, repeats.saturating_add(1)))?;
                (true, first, expiry)
            } else {
                let ttl = i64::try_from(req.ttl_ms.max(1)).unwrap_or(i64::MAX);
                let expiry = now.saturating_add(ttl.saturating_mul(1_000_000));
                // One cursor and one count for all groups, so that many groups with little
                // traffic are cleaned too. A scan reads at most twice as many claims as were
                // added since the last one.
                if self.claimed.fetch_add(1, Ordering::Relaxed) % CLEANUP_EVERY == CLEANUP_EVERY - 1
                {
                    let mut cursor = tx.open_table(CURSOR)?;
                    let previous = cursor.get(0)?;
                    let start = previous
                        .as_ref()
                        .map_or(("", "", ""), redb::AccessGuard::value);
                    let mut entries = claims.range(start..)?;
                    let mut expired = Vec::new();
                    for entry in entries.by_ref().take(CLEANUP_BATCH) {
                        let (identity, value) = entry?;
                        if value.value().1 <= now {
                            let (g, s, e) = identity.value();
                            expired.push((g.to_owned(), s.to_owned(), e.to_owned()));
                        }
                    }
                    let next = entries.next().transpose()?;
                    drop(entries);
                    drop(previous);
                    if let Some((identity, _)) = &next {
                        cursor.insert(0, identity.value())?;
                    } else {
                        cursor.remove(0)?;
                    }
                    drop(next);
                    for (g, s, e) in expired {
                        claims.remove((g.as_str(), s.as_str(), e.as_str()))?;
                    }
                }
                claims.insert(key, (now, expiry))?;
                counts.insert(group, (unique.saturating_add(1), repeats))?;
                (false, now, expiry)
            }
        };
        tx.commit()?;
        Ok(InboxClaimResponse {
            consumer_group: group.to_owned(),
            dedup_key: format!("{}::{}", req.source, req.event_id),
            already_processed: duplicate,
            first_claimed_at_ns: first,
            expires_at_ns: expires,
        })
    }

    /// Reads counters and live keys from one snapshot.
    /// # Errors
    /// Returns an error if the snapshot cannot be read.
    pub fn stats(&self, group: &str) -> anyhow::Result<InboxStats> {
        let tx = self.db.begin_read()?;
        let now = now_ns();
        let mut active_keys = 0;
        for entry in tx.open_table(CLAIMS)?.range((group, "", "")..)? {
            let (key, value) = entry?;
            if key.value().0 != group {
                break;
            }
            if value.value().1 > now {
                active_keys += 1;
            }
        }
        let (total_claimed, duplicates_absorbed) = tx
            .open_table(COUNTS)?
            .get(group)?
            .map(|v| v.value())
            .unwrap_or_default();
        Ok(InboxStats {
            consumer_group: group.to_owned(),
            active_keys,
            total_claimed,
            duplicates_absorbed,
        })
    }
}

#[test]
fn claims_survive_restart() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("claims.redb");
    let req = InboxClaimRequest {
        source: "a".into(),
        event_id: "e".into(),
        ttl_ms: 60_000,
    };
    assert!(
        !DurableInbox::open(&path)?
            .claim("g", &req)?
            .already_processed
    );
    let db = DurableInbox::open(&path)?;
    assert!(db.claim("g", &req)?.already_processed);
    assert!(!db.claim("other", &req)?.already_processed);
    let stats = db.stats("g")?;
    assert_eq!(
        (
            stats.active_keys,
            stats.total_claimed,
            stats.duplicates_absorbed
        ),
        (1, 1, 1)
    );
    Ok(())
}

#[test]
#[ignore = "manual latency sample with synchronous disk commits"]
fn inbox_latency() -> anyhow::Result<()> {
    use std::time::Instant;
    for unrelated in [0, 4096] {
        let dir = tempfile::tempdir()?;
        let db = DurableInbox::open(&dir.path().join("bench.redb"))?;
        let tx = db.db.begin_write()?;
        {
            let mut claims = tx.open_table(CLAIMS)?;
            for id in 0..unrelated {
                let expiry = if id % 2 == 0 { 0 } else { i64::MAX };
                claims.insert(("other", "s", id.to_string().as_str()), (0, expiry))?;
            }
            tx.open_table(COUNTS)?.insert("target", (4095, 0))?;
        }
        tx.commit()?;
        let mut times = Vec::new();
        for id in 0..101 {
            let req = InboxClaimRequest {
                source: "s".into(),
                event_id: id.to_string(),
                ttl_ms: 60_000,
            };
            let start = Instant::now();
            db.claim("target", &req)?;
            times.push(start.elapsed());
        }
        let boundary = times[0];
        times.sort_unstable();
        let start = Instant::now();
        for _ in 0..100 {
            assert_eq!(db.stats("target")?.active_keys, 101);
        }
        println!(
            "other={unrelated} boundary={boundary:?} p50={:?} p95={:?} p99={:?} stats={:?}",
            times[50],
            times[95],
            times[99],
            start.elapsed() / 100
        );
    }
    Ok(())
}

#[test]
fn expiry_cleanup_is_bounded_and_preserves_live_claims() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("claims.redb");
    let db = DurableInbox::open(&path)?;
    let tx = db.db.begin_write()?;
    {
        let mut claims = tx.open_table(CLAIMS)?;
        for id in 0..=CLEANUP_BATCH {
            let name = id.to_string();
            let key = ("g", "s", name.as_str());
            claims.insert(key, (0, 0))?;
        }
    }
    tx.commit()?;
    let req = InboxClaimRequest {
        source: "s".into(),
        event_id: "live".into(),
        ttl_ms: 60_000,
    };
    db.claimed.store(CLEANUP_EVERY - 1, Ordering::Relaxed);
    db.claim("g", &req)?;
    assert_eq!(db.stats("g")?.active_keys, 1);
    assert_eq!(db.stats("ga")?.active_keys, 0);
    assert_eq!(db.db.begin_read()?.open_table(CLAIMS)?.iter()?.count(), 2);
    drop(db);
    let reopened = DurableInbox::open(&path)?;
    assert!(reopened.claim("g", &req)?.already_processed);
    assert_eq!(reopened.stats("g")?.active_keys, 1);
    Ok(())
}

#[test]
fn expiry_cleanup_covers_many_groups_with_little_traffic() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = DurableInbox::open(&dir.path().join("claims.redb"))?;
    let claim = |group: &str, id: usize, ttl_ms| {
        let req = InboxClaimRequest {
            source: "s".into(),
            event_id: id.to_string(),
            ttl_ms,
        };
        db.claim(group, &req)
    };
    claim("live", 0, 60_000)?;
    for id in 0..64 {
        claim(&format!("g{id}"), id, 1)?;
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    let stored = db.db.begin_read()?.open_table(CLAIMS)?.iter()?.count();
    let most = 1 + 2 * usize::try_from(CLEANUP_EVERY)?;
    assert!(stored <= most, "{stored} claims are still stored");
    assert!(claim("live", 0, 60_000)?.already_processed);
    Ok(())
}
