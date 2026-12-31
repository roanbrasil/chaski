//! Local transactional inbox used by the HTTP server.
use crate::{InboxClaimRequest, InboxClaimResponse, InboxStats, now_ns};
use redb::{Database, ReadableDatabase, ReadableTable, Table, TableDefinition, TableHandle};
use std::path::Path;

type Identity<'a> = (&'a str, &'a str, &'a str);
type ExpiryKey<'a> = (i64, &'a str, &'a str, &'a str);

const CLAIMS: TableDefinition<'_, Identity<'_>, (i64, i64)> = TableDefinition::new("claims");
const COUNTS: TableDefinition<'_, &str, (u64, u64)> = TableDefinition::new("counts");
const EXPIRIES: TableDefinition<'_, ExpiryKey<'_>, ()> = TableDefinition::new("expiries");

/// Maximum expired entries reclaimed during a single `claim()` write transaction.
///
/// Reclaiming up to 32 expired entries per unique claim drains expiry backlogs
/// faster than new entries arrive while keeping per-claim write latency bounded
/// regardless of total table size or unrelated consumer groups.
const MAX_EXPIRED_PER_CLAIM: usize = 32;

/// Maximum expired entries reclaimed during `open()` on an already-indexed database.
const MAX_EXPIRED_PER_OPEN: usize = 4096;

fn prune_expired(
    claims: &mut Table<'_, Identity<'_>, (i64, i64)>,
    expiries: &mut Table<'_, ExpiryKey<'_>, ()>,
    now: i64,
    limit: usize,
) -> anyhow::Result<usize> {
    if limit == 0 {
        return Ok(0);
    }
    let mut due: Vec<(i64, String, String, String)> = Vec::new();
    for entry in expiries.iter()? {
        let (key, _) = entry?;
        let (expiry, group, source, event_id) = key.value();
        if expiry > now {
            break;
        }
        due.push((
            expiry,
            group.to_owned(),
            source.to_owned(),
            event_id.to_owned(),
        ));
        if due.len() >= limit {
            break;
        }
    }
    let removed = due.len();
    for (expiry, group, source, event_id) in due {
        expiries.remove((expiry, group.as_str(), source.as_str(), event_id.as_str()))?;
        let claim_key = (group.as_str(), source.as_str(), event_id.as_str());
        let current = claims.get(claim_key)?.map(|v| v.value());
        if let Some((_, current_expiry)) = current
            && current_expiry <= now
        {
            claims.remove(claim_key)?;
        }
    }
    Ok(removed)
}

/// Claims and counters commit together before acknowledgement.
#[derive(Debug)]
pub struct DurableInbox(Database);

impl DurableInbox {
    /// Opens the local database.
    /// # Errors
    /// Returns an error if storage cannot be opened or initialized.
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let db = Database::create(path)?;
        let tx = db.begin_write()?;
        let now = now_ns();
        let had_expiries = tx
            .list_tables()?
            .any(|handle| handle.name() == EXPIRIES.name());
        {
            let mut claims = tx.open_table(CLAIMS)?;
            let mut expiries = tx.open_table(EXPIRIES)?;
            if had_expiries {
                prune_expired(&mut claims, &mut expiries, now, MAX_EXPIRED_PER_OPEN)?;
            } else {
                // One-time migration for databases created before the expiry index existed.
                let mut expired_keys: Vec<(String, String, String)> = Vec::new();
                for entry in claims.iter()? {
                    let (key, value) = entry?;
                    let (group, source, event_id) = key.value();
                    let (_, expiry) = value.value();
                    if expiry <= now {
                        expired_keys.push((
                            group.to_owned(),
                            source.to_owned(),
                            event_id.to_owned(),
                        ));
                    } else {
                        expiries.insert((expiry, group, source, event_id), ())?;
                    }
                }
                for (group, source, event_id) in expired_keys {
                    claims.remove((group.as_str(), source.as_str(), event_id.as_str()))?;
                }
            }
            tx.open_table(COUNTS)?;
        }
        tx.commit()?;
        Ok(Self(db))
    }

    /// Records a delivery or recognizes a live claim.
    /// # Errors
    /// Returns an error if the transaction cannot be committed.
    pub fn claim(
        &self,
        group: &str,
        req: &InboxClaimRequest,
    ) -> anyhow::Result<InboxClaimResponse> {
        let tx = self.0.begin_write()?;
        let now = now_ns();
        let key = (group, req.source.as_str(), req.event_id.as_str());
        let (duplicate, first, expires) = {
            let mut claims = tx.open_table(CLAIMS)?;
            let mut expiries = tx.open_table(EXPIRIES)?;
            let mut counts = tx.open_table(COUNTS)?;
            let (unique, repeats) = counts.get(group)?.map(|v| v.value()).unwrap_or_default();
            let prior = claims.get(key)?.map(|v| v.value());
            if let Some((first, expiry)) = prior.filter(|(_, expiry)| *expiry > now) {
                counts.insert(group, (unique, repeats.saturating_add(1)))?;
                (true, first, expiry)
            } else {
                if let Some((_, prior_expiry)) = prior {
                    expiries.remove((prior_expiry, key.0, key.1, key.2))?;
                }
                prune_expired(&mut claims, &mut expiries, now, MAX_EXPIRED_PER_CLAIM)?;
                let ttl = i64::try_from(req.ttl_ms.max(1)).unwrap_or(i64::MAX);
                let expiry = now.saturating_add(ttl.saturating_mul(1_000_000));
                claims.insert(key, (now, expiry))?;
                expiries.insert((expiry, key.0, key.1, key.2), ())?;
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
        let tx = self.0.begin_read()?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use redb::ReadableTableMetadata;
    use std::time::Duration;

    fn req(source: &str, event_id: &str, ttl_ms: u64) -> InboxClaimRequest {
        InboxClaimRequest {
            source: source.to_owned(),
            event_id: event_id.to_owned(),
            ttl_ms,
        }
    }

    #[test]
    fn claims_survive_restart() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("claims.redb");
        let r = req("a", "e", 60_000);
        assert!(!DurableInbox::open(&path)?.claim("g", &r)?.already_processed);
        let db = DurableInbox::open(&path)?;
        assert!(db.claim("g", &r)?.already_processed);
        assert!(!db.claim("other", &r)?.already_processed);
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
    fn group_range_stats_isolates_prefix_similar_and_empty_groups() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("groups.redb");
        let db = DurableInbox::open(&path)?;

        db.claim("", &req("s", "1", 60_000))?;
        db.claim("g", &req("s", "1", 60_000))?;
        db.claim("g", &req("s", "2", 60_000))?;
        db.claim("g", &req("s", "1", 60_000))?; // duplicate
        db.claim("g0", &req("s", "1", 60_000))?;
        db.claim("g-other", &req("s", "1", 60_000))?;
        db.claim("h", &req("s", "1", 60_000))?;

        let s_empty = db.stats("")?;
        assert_eq!(
            (
                s_empty.active_keys,
                s_empty.total_claimed,
                s_empty.duplicates_absorbed
            ),
            (1, 1, 0)
        );

        let s_g = db.stats("g")?;
        assert_eq!(
            (s_g.active_keys, s_g.total_claimed, s_g.duplicates_absorbed),
            (2, 2, 1)
        );

        let s_g0 = db.stats("g0")?;
        assert_eq!(s_g0.active_keys, 1);

        let s_missing = db.stats("missing-group")?;
        assert_eq!(
            (
                s_missing.active_keys,
                s_missing.total_claimed,
                s_missing.duplicates_absorbed
            ),
            (0, 0, 0)
        );
        Ok(())
    }

    #[test]
    fn expired_claim_reclaims_fresh_and_preserves_counters() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("expiry.redb");
        let db = DurableInbox::open(&path)?;

        let first = db.claim("g", &req("src", "ev-1", 20))?;
        assert!(!first.already_processed);

        // Live duplicate preserves original timestamps and increments duplicates_absorbed.
        let dup = db.claim("g", &req("src", "ev-1", 60_000))?;
        assert!(dup.already_processed);
        assert_eq!(dup.first_claimed_at_ns, first.first_claimed_at_ns);
        assert_eq!(dup.expires_at_ns, first.expires_at_ns);

        // Wait for expiration.
        std::thread::sleep(Duration::from_millis(40));

        // Expired key should not count as active in stats even before cleanup.
        let mid_stats = db.stats("g")?;
        assert_eq!(mid_stats.active_keys, 0);
        assert_eq!(mid_stats.total_claimed, 1);
        assert_eq!(mid_stats.duplicates_absorbed, 1);

        // Re-claiming after expiry succeeds as a fresh claim and replaces the expiry entry.
        let second = db.claim("g", &req("src", "ev-1", 60_000))?;
        assert!(!second.already_processed);
        assert!(second.first_claimed_at_ns > first.first_claimed_at_ns);
        assert!(second.expires_at_ns > first.expires_at_ns);

        let after_stats = db.stats("g")?;
        assert_eq!(after_stats.active_keys, 1);
        assert_eq!(after_stats.total_claimed, 2);
        assert_eq!(after_stats.duplicates_absorbed, 1);

        // Expiry table should contain exactly 1 entry (the old stale entry was removed).
        let read_tx = db.0.begin_read()?;
        assert_eq!(read_tx.open_table(EXPIRIES)?.len()?, 1);
        Ok(())
    }

    #[test]
    fn cleanup_is_bounded_per_claim_and_drains_steadily() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("bounded.redb");
        let db = DurableInbox::open(&path)?;

        // Seed 100 expired entries in an unrelated group and 5 live entries in target group.
        let now = now_ns();
        let expired_at = now - 1_000_000;
        let live_at = now + 3_600_000_000_000;
        {
            let tx = db.0.begin_write()?;
            {
                let mut claims = tx.open_table(CLAIMS)?;
                let mut expiries = tx.open_table(EXPIRIES)?;
                let mut counts = tx.open_table(COUNTS)?;
                for i in 0..100usize {
                    let id = format!("old-{i:04}");
                    claims.insert(("other", "src", id.as_str()), (expired_at - 10, expired_at))?;
                    expiries.insert((expired_at, "other", "src", id.as_str()), ())?;
                }
                counts.insert("other", (100, 0))?;
                for i in 0..5usize {
                    let id = format!("live-{i:04}");
                    claims.insert(("target", "src", id.as_str()), (now, live_at))?;
                    expiries.insert((live_at, "target", "src", id.as_str()), ())?;
                }
                // Position target right at the 4,096 boundary to verify boundary claims stay bounded.
                counts.insert("target", (4095, 0))?;
            }
            tx.commit()?;
        }

        // First claim crosses unique == 4095 and must prune at most MAX_EXPIRED_PER_CLAIM (32) entries.
        let resp = db.claim("target", &req("src", "new-0", 60_000))?;
        assert!(!resp.already_processed);
        {
            let rtx = db.0.begin_read()?;
            let claims_len = rtx.open_table(CLAIMS)?.len()?;
            let expiries_len = rtx.open_table(EXPIRIES)?.len()?;
            // 100 expired - 32 pruned + 5 live + 1 new = 74
            assert_eq!(claims_len, (100 - MAX_EXPIRED_PER_CLAIM + 6) as u64);
            assert_eq!(expiries_len, claims_len);
        }

        // Three more unique claims drain the remaining 68 expired entries (32 + 32 + 4).
        for i in 1..=3 {
            db.claim("target", &req("src", &format!("new-{i}"), 60_000))?;
        }
        {
            let rtx = db.0.begin_read()?;
            let claims_len = rtx.open_table(CLAIMS)?.len()?;
            let expiries_len = rtx.open_table(EXPIRIES)?.len()?;
            // Only the 5 seeded live + 4 newly claimed entries remain.
            assert_eq!(claims_len, 9);
            assert_eq!(expiries_len, 9);
        }

        let stats = db.stats("target")?;
        assert_eq!(stats.active_keys, 9);
        assert_eq!(stats.total_claimed, 4099);
        assert_eq!(stats.duplicates_absorbed, 0);
        Ok(())
    }

    #[test]
    fn legacy_database_without_expiries_table_migrates_on_open() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("legacy.redb");
        let now = now_ns();
        let expired_at = now - 1_000_000;
        let live_at = now + 3_600_000_000_000;

        // Create a legacy database containing only CLAIMS and COUNTS (no EXPIRIES table).
        {
            let raw_db = Database::create(&path)?;
            let tx = raw_db.begin_write()?;
            {
                let mut claims = tx.open_table(CLAIMS)?;
                let mut counts = tx.open_table(COUNTS)?;
                claims.insert(("g", "src", "expired-1"), (expired_at - 10, expired_at))?;
                claims.insert(("g", "src", "live-1"), (now, live_at))?;
                claims.insert(("other", "src", "live-2"), (now, live_at))?;
                counts.insert("g", (2, 3))?;
                counts.insert("other", (1, 0))?;
            }
            tx.commit()?;
        }

        // Opening migrates live entries to EXPIRIES and drops expired entries.
        let db = DurableInbox::open(&path)?;
        {
            let rtx = db.0.begin_read()?;
            assert_eq!(rtx.open_table(CLAIMS)?.len()?, 2);
            assert_eq!(rtx.open_table(EXPIRIES)?.len()?, 2);
        }

        let stats = db.stats("g")?;
        assert_eq!(stats.active_keys, 1);
        assert_eq!(stats.total_claimed, 2);
        assert_eq!(stats.duplicates_absorbed, 3);

        // Live entry is still deduplicated; expired entry can be claimed fresh.
        assert!(
            db.claim("g", &req("src", "live-1", 60_000))?
                .already_processed
        );
        assert!(
            !db.claim("g", &req("src", "expired-1", 60_000))?
                .already_processed
        );

        // Reopen again (already-migrated path) and verify persistence.
        drop(db);
        let reopened = DurableInbox::open(&path)?;
        let stats2 = reopened.stats("g")?;
        assert_eq!(stats2.active_keys, 2);
        assert_eq!(stats2.total_claimed, 3);
        assert_eq!(stats2.duplicates_absorbed, 4);
        Ok(())
    }
}
