//! Local transactional inbox used by the HTTP server.
use crate::{InboxClaimRequest, InboxClaimResponse, InboxStats, now_ns};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::path::Path;

type Identity<'a> = (&'a str, &'a str, &'a str);
const CLAIMS: TableDefinition<'_, Identity<'_>, (i64, i64)> = TableDefinition::new("claims");
const COUNTS: TableDefinition<'_, &str, (u64, u64)> = TableDefinition::new("counts");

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
        tx.open_table(CLAIMS)?
            .retain(|_, (_, expiry)| expiry > now)?;
        tx.open_table(COUNTS)?;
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
            let mut counts = tx.open_table(COUNTS)?;
            let (unique, repeats) = counts.get(group)?.map(|v| v.value()).unwrap_or_default();
            let prior = claims.get(key)?.map(|v| v.value());
            if let Some((first, expiry)) = prior.filter(|(_, expiry)| *expiry > now) {
                counts.insert(group, (unique, repeats.saturating_add(1)))?;
                (true, first, expiry)
            } else {
                let ttl = i64::try_from(req.ttl_ms.max(1)).unwrap_or(i64::MAX);
                let expiry = now.saturating_add(ttl.saturating_mul(1_000_000));
                if unique % 4096 == 4095 {
                    claims.retain(|_, (_, end)| end > now)?;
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
        let tx = self.0.begin_read()?;
        let now = now_ns();
        let mut active_keys = 0;
        for entry in tx.open_table(CLAIMS)?.iter()? {
            let (key, value) = entry?;
            if key.value().0 == group && value.value().1 > now {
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
