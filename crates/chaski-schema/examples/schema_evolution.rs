//! Runnable Phase 2 example: demonstrates JSON Schema, Avro, and Protobuf
//! registration, compatibility enforcement, PII extraction, diffing, and linting.
//!
//! Run with: `cargo run -p chaski-schema --example schema_evolution`

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_schema::{CompatibilityMode, ContractMetadata, SchemaRegistry, SchemaType};
use tempfile::tempdir;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let reg = SchemaRegistry::open(&dir.path().join("schemas.redb"))?;
    reg.set_subject_config("orders-value", CompatibilityMode::BackwardTransitive)?;

    let v1 = r#"{
        "title": "Order",
        "description": "Order placed event",
        "type": "object",
        "properties": {
            "order_id": { "type": "string" },
            "buyer_email": { "type": "string", "x-pii": true }
        },
        "required": ["order_id"]
    }"#;

    let s1 = reg.register(
        "orders-value",
        SchemaType::Json,
        v1,
        vec![],
        ContractMetadata {
            owner: "commerce-agents".to_owned(),
            ..Default::default()
        },
    )?;
    println!(
        "Registered orders-value v{} (id={}, pii={:?})",
        s1.version, s1.id, s1.metadata.pii_fields
    );

    let v2_compatible = r#"{
        "title": "Order",
        "description": "Order placed event v2",
        "type": "object",
        "properties": {
            "order_id": { "type": "string" },
            "buyer_email": { "type": "string", "x-pii": true },
            "currency": { "type": "string", "default": "USD" }
        },
        "required": ["order_id"]
    }"#;
    let s2 = reg.register(
        "orders-value",
        SchemaType::Json,
        v2_compatible,
        vec![],
        ContractMetadata::default(),
    )?;
    println!("Evolved to orders-value v{} (id={})", s2.version, s2.id);

    let diff = reg.diff_versions("orders-value", 1, 2)?;
    println!("Diff v1 -> v2: {diff:?}");

    let v3_breaking = r#"{
        "type": "object",
        "properties": {
            "order_id": { "type": "integer" }
        },
        "required": ["order_id"]
    }"#;
    let err = reg
        .register(
            "orders-value",
            SchemaType::Json,
            v3_breaking,
            vec![],
            ContractMetadata::default(),
        )
        .unwrap_err();
    println!("Blocked breaking v3 as expected: {err}");

    Ok(())
}
