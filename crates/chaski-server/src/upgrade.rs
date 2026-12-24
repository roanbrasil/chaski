//! Takes over the registrations that version 0.9.0 kept in other places.

use std::path::Path;

use chaski_auth::{SealedStore, SecurityStore};
use chaski_core::RegistryStore as _;
use serde_json::{Map, Value};
use tracing::info;

/// Where 0.9.0 kept webhooks in `security.redb`.
const OLD_WEBHOOKS: &str = "webhooks.rules";

/// Copies schedules, AI Gateway keys and webhooks into `control`. Each registry is taken over
/// once, before its first use, so a later deletion is final. The old JSON files stay in place.
///
/// # Errors
/// Returns an error if old records exist but cannot be read or saved.
pub(crate) fn import_registrations(
    dir: &Path,
    security: Option<&SecurityStore>,
    control: &SealedStore,
) -> anyhow::Result<()> {
    let schedules = read_file(&dir.join("schedules.json"))?;
    import(control, "schedules", schedules, |r| r["id"].as_str())?;
    let mut keys = read_file(&dir.join("ai_keys.json"))?;
    for key in keys.iter_mut().flatten() {
        // Calls in flight ended with the old process.
        key["reserved_cost_usd_micros"] = 0.into();
    }
    import(control, "ai.virtual_keys", keys, |r| r["key_hash"].as_str())?;
    if let Some(security) = security {
        let failed = |e| anyhow::anyhow!("cannot take over webhooks: {e}");
        let webhooks: Option<Vec<Value>> = security.load(OLD_WEBHOOKS).map_err(failed)?;
        let found = webhooks.as_ref().is_some_and(|w| !w.is_empty());
        import(control, "webhooks", webhooks, |r| r["rule"]["id"].as_str())?;
        if found {
            // They hold signing secrets, which the new store seals.
            let none: [Value; 0] = [];
            security.put_json(OLD_WEBHOOKS, &none).map_err(failed)?;
        }
    }
    Ok(())
}

fn read_file(path: &Path) -> anyhow::Result<Option<Vec<Value>>> {
    let wrap = |e: String| anyhow::anyhow!("cannot read {}: {e}", path.display());
    match std::fs::read(path) {
        Ok(raw) => serde_json::from_slice(&raw)
            .map(Some)
            .map_err(|e| wrap(e.to_string())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(wrap(e.to_string())),
    }
}

fn import(
    control: &SealedStore,
    registry: &str,
    old: Option<Vec<Value>>,
    id: impl Fn(&Value) -> Option<&str>,
) -> anyhow::Result<()> {
    let failed = |e| anyhow::anyhow!("cannot take over {registry}: {e}");
    let Some(old) = old.filter(|old| !old.is_empty()) else {
        return Ok(());
    };
    if control.read(registry).map_err(failed)?.is_some() {
        return Ok(());
    }
    let mut records = Map::new();
    for record in old {
        let id = id(&record)
            .ok_or_else(|| failed("a record has no ID".to_owned()))?
            .to_owned();
        records.insert(id, record);
    }
    let count = records.len();
    control
        .write(registry, &serde_json::to_vec(&records)?)
        .map_err(failed)?;
    info!(registry, count, "took over registrations of version 0.9.0");
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use serde_json::json;

    fn saved(control: &SealedStore, key: &str) -> Value {
        serde_json::from_slice(&control.read(key).unwrap().unwrap()).unwrap()
    }

    #[test]
    fn old_registrations_are_taken_over_once() {
        let dir = tempfile::tempdir().unwrap();
        let control = SealedStore::with_kek(&dir.path().join("c.redb"), Some(&[7; 32])).unwrap();
        let security = SecurityStore::open(&dir.path().join("security.redb")).unwrap();
        std::fs::write(dir.path().join("schedules.json"), r#"[{"id":"s1"}]"#).unwrap();
        std::fs::write(
            dir.path().join("ai_keys.json"),
            r#"[{"key_hash":"h","reserved_cost_usd_micros":9}]"#,
        )
        .unwrap();
        let hook = json!([{"rule": {"id": "wh-1"}, "signing_secret": "s"}]);
        security.put_json(OLD_WEBHOOKS, &hook).unwrap();

        import_registrations(dir.path(), Some(&security), &control).unwrap();
        assert_eq!(saved(&control, "schedules")["s1"]["id"], "s1");
        assert_eq!(
            saved(&control, "ai.virtual_keys")["h"]["reserved_cost_usd_micros"],
            0
        );
        assert_eq!(saved(&control, "webhooks")["wh-1"]["signing_secret"], "s");
        assert_eq!(
            security.load::<Vec<Value>>(OLD_WEBHOOKS).unwrap(),
            Some(vec![])
        );

        control.write("schedules", b"{}").unwrap();
        import_registrations(dir.path(), Some(&security), &control).unwrap();
        assert_eq!(saved(&control, "schedules"), json!({}));
    }

    #[test]
    fn an_unreadable_file_stops_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let control = SealedStore::with_kek(&dir.path().join("c.redb"), None).unwrap();
        std::fs::write(dir.path().join("schedules.json"), "[{").unwrap();
        assert!(import_registrations(dir.path(), None, &control).is_err());
    }
}
