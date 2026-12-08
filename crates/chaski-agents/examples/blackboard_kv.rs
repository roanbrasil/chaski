//! Runnable Sample 2: Blackboard Pattern using Versioned KV (Optimistic CAS)
//! and Content-Addressed Object Store.
//!
//! Run with: `cargo run -p chaski-agents --example blackboard_kv`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_agents::{KvStore, ObjectStore};
use serde_json::json;
use tempfile::tempdir;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let kv = KvStore::open(&dir.path().join("state.redb"))?;
    let objects = ObjectStore::open(dir.path())?;

    // 1. Planner Agent writes initial hypothesis to the Blackboard (CAS version 0 -> 1)
    let blob_hash = objects.put(b"SELECT * FROM invoices WHERE status = 'duplicate';")?;
    let v1 = kv.put(
        "default",
        "blackboard/incident-42",
        json!({
            "stage": "planned",
            "owner": "planner-agent",
            "query_artifact_sha256": blob_hash
        }),
        Some(0),
    )?;
    println!("Planner wrote v{}: {}", v1.version, v1.value);

    // 2. Security Agent & Coder Agent race on v1 — optimistic CAS prevents lost updates
    let v2 = kv.put(
        "default",
        "blackboard/incident-42",
        json!({
            "stage": "security_reviewed",
            "owner": "security-agent",
            "approved": true,
            "query_artifact_sha256": blob_hash
        }),
        Some(v1.version),
    )?;
    println!("Security Agent updated to v{}: {}", v2.version, v2.value);

    // Stale write from Coder Agent using v1 is safely rejected!
    let conflict = kv.put(
        "default",
        "blackboard/incident-42",
        json!({"stage": "patched"}),
        Some(v1.version),
    );
    println!(
        "Stale write rejected by CAS as expected: {:?}",
        conflict.unwrap_err()
    );

    // Fetch content-addressed artifact
    let sql = String::from_utf8(objects.get(&blob_hash)?.to_vec())?;
    println!("Artifact {blob_hash} -> {sql}");

    Ok(())
}
