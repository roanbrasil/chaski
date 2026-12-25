//! Unit and property-based tests for `chaski-schema` across JSON Schema, Avro, and Protobuf.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use chaski_schema::{
    CompatibilityMode, ContractMetadata, SchemaError, SchemaReference, SchemaRegistry, SchemaType,
};
use proptest::prelude::*;
use tempfile::tempdir;

#[test]
fn json_schema_evolution_pii_soft_delete_and_diff() {
    let dir = tempdir().unwrap();
    let reg = SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap();

    let v1 = r#"{
        "title": "Invoice",
        "description": "Invoice event",
        "type": "object",
        "properties": {
            "invoice_id": { "type": "string" },
            "customer_email": { "type": "string", "x-pii": true }
        },
        "required": ["invoice_id"]
    }"#;

    let s1 = reg
        .register(
            "invoices-value",
            SchemaType::Json,
            v1,
            vec![],
            ContractMetadata {
                owner: "billing-team".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(s1.version, 1);
    assert_eq!(s1.metadata.pii_fields, vec!["customer_email"]);

    // Valid payload passes
    reg.validate_payload_by_id(s1.id, br#"{"invoice_id":"inv-1"}"#)
        .unwrap();
    // Invalid payload (missing required field) fails
    assert!(
        reg.validate_payload_by_id(s1.id, br#"{"customer_email":"a@b.com"}"#)
            .is_err()
    );

    // Breaking v2 (new required field without default) rejected under BACKWARD
    let bad_v2 = r#"{
        "type": "object",
        "properties": {
            "invoice_id": { "type": "string" },
            "currency": { "type": "string" }
        },
        "required": ["invoice_id", "currency"]
    }"#;
    assert!(matches!(
        reg.register(
            "invoices-value",
            SchemaType::Json,
            bad_v2,
            vec![],
            ContractMetadata::default(),
        ),
        Err(SchemaError::IncompatibleSchema(_))
    ));

    // Backward-compatible v2 (optional field added) succeeds
    let good_v2 = r#"{
        "title": "Invoice",
        "description": "Invoice event v2",
        "type": "object",
        "properties": {
            "invoice_id": { "type": "string" },
            "customer_email": { "type": "string", "x-pii": true },
            "currency": { "type": "string", "default": "USD" }
        },
        "required": ["invoice_id"]
    }"#;
    let s2 = reg
        .register(
            "invoices-value",
            SchemaType::Json,
            good_v2,
            vec![],
            ContractMetadata::default(),
        )
        .unwrap();
    assert_eq!(s2.version, 2);

    let diff = reg.diff_versions("invoices-value", 1, 2).unwrap();
    assert_eq!(diff.added_fields, vec!["currency"]);

    // Soft delete v2 -> latest falls back to v1
    reg.delete_version("invoices-value", 2, false).unwrap();
    assert_eq!(reg.get_latest("invoices-value").unwrap().version, 1);
}

#[test]
fn avro_schema_validation_and_compatibility() {
    let dir = tempdir().unwrap();
    let reg = SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap();

    let avro_v1 = r#"{
        "type": "record",
        "name": "AgentTask",
        "namespace": "io.chaski",
        "doc": "Agent task event",
        "fields": [
            { "name": "task_id", "type": "string" },
            { "name": "user_email", "type": "string", "pii": true }
        ]
    }"#;
    let s1 = reg
        .register(
            "avro-tasks-value",
            SchemaType::Avro,
            avro_v1,
            vec![],
            ContractMetadata::default(),
        )
        .unwrap();
    assert_eq!(s1.metadata.pii_fields, vec!["user_email"]);

    reg.validate_payload_by_id(s1.id, br#"{"task_id":"t-1","user_email":"ops@chaski.dev"}"#)
        .unwrap();
    assert!(
        reg.validate_payload_by_id(s1.id, br#"{"task_id":12345}"#)
            .is_err()
    );

    // Adding a field with a default is BACKWARD compatible in Avro
    let avro_v2 = r#"{
        "type": "record",
        "name": "AgentTask",
        "namespace": "io.chaski",
        "fields": [
            { "name": "task_id", "type": "string" },
            { "name": "user_email", "type": "string", "pii": true },
            { "name": "priority", "type": "int", "default": 1 }
        ]
    }"#;
    let s2 = reg
        .register(
            "avro-tasks-value",
            SchemaType::Avro,
            avro_v2,
            vec![],
            ContractMetadata::default(),
        )
        .unwrap();
    assert_eq!(s2.version, 2);

    // Adding a field WITHOUT default fails BACKWARD compatibility in Avro
    let avro_bad = r#"{
        "type": "record",
        "name": "AgentTask",
        "namespace": "io.chaski",
        "fields": [
            { "name": "task_id", "type": "string" },
            { "name": "user_email", "type": "string" },
            { "name": "priority", "type": "int", "default": 1 },
            { "name": "mandatory_new", "type": "string" }
        ]
    }"#;
    assert!(matches!(
        reg.register(
            "avro-tasks-value",
            SchemaType::Avro,
            avro_bad,
            vec![],
            ContractMetadata::default(),
        ),
        Err(SchemaError::IncompatibleSchema(_))
    ));
}

#[test]
fn protobuf_schema_references_validation_and_compatibility() {
    let dir = tempdir().unwrap();
    let reg = SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap();

    let common_proto = r#"
        syntax = "proto3";
        package chaski.common;
        message Meta {
            string trace_id = 1;
        }
    "#;
    let common = reg
        .register(
            "common.proto",
            SchemaType::Protobuf,
            common_proto,
            vec![],
            ContractMetadata::default(),
        )
        .unwrap();

    let order_v1 = r#"
        syntax = "proto3";
        package chaski.orders;
        import "common.proto";
        message OrderEvent {
            string order_id = 1;
            string email = 2; // @pii
            chaski.common.Meta meta = 3;
        }
    "#;
    let refs = vec![SchemaReference {
        name: "common.proto".to_owned(),
        subject: "common.proto".to_owned(),
        version: common.version,
    }];
    let s1 = reg
        .register(
            "orders-proto-value",
            SchemaType::Protobuf,
            order_v1,
            refs.clone(),
            ContractMetadata::default(),
        )
        .unwrap();
    assert_eq!(s1.metadata.pii_fields, vec!["email"]);

    // ProtoJSON validation succeeds
    reg.validate_payload_by_id(
        s1.id,
        br#"{"orderId":"ord-1","email":"a@b.com","meta":{"traceId":"tr-1"}}"#,
    )
    .unwrap();
    // Invalid field type fails ProtoJSON validation
    assert!(
        reg.validate_payload_by_id(s1.id, br#"{"orderId": [1,2,3]}"#)
            .is_err()
    );

    // Changing field #1 from string to int32 breaks wire compatibility
    let order_bad = r#"
        syntax = "proto3";
        package chaski.orders;
        import "common.proto";
        message OrderEvent {
            int32 order_id = 1;
            string email = 2;
            chaski.common.Meta meta = 3;
        }
    "#;
    assert!(matches!(
        reg.register(
            "orders-proto-value",
            SchemaType::Protobuf,
            order_bad,
            refs,
            ContractMetadata::default(),
        ),
        Err(SchemaError::IncompatibleSchema(_))
    ));
}

proptest! {
    #[test]
    fn prop_backward_transitive_allows_monotonic_optional_fields(
        extra_fields in prop::collection::vec("[a-z]{3,8}", 1..6)
    ) {
        let dir = tempdir().unwrap();
        let reg = SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap();
        reg.set_subject_config("prop-subj", CompatibilityMode::FullTransitive).unwrap();

        let mut props = serde_json::Map::new();
        props.insert("id".to_owned(), serde_json::json!({"type": "string"}));

        let mut expected_version = 0u32;
        for field in extra_fields {
            if props.contains_key(&field) {
                continue;
            }
            props.insert(field, serde_json::json!({"type": "string"}));
            let schema = serde_json::json!({
                "type": "object",
                "properties": props,
                "required": ["id"]
            });
            expected_version += 1;
            let s = reg.register(
                "prop-subj",
                SchemaType::Json,
                &schema.to_string(),
                vec![],
                ContractMetadata::default(),
            ).unwrap();
            prop_assert_eq!(s.version, expected_version);
        }
    }
}

#[test]
fn producer_cannot_substitute_a_schema_from_another_subject() {
    use chaski_core::SchemaValidator;
    let dir = tempdir().unwrap();
    let registry = SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap();
    let register = |name: &str| {
        registry
            .register(
                name,
                SchemaType::Json,
                r#"{"type":"number"}"#,
                vec![],
                ContractMetadata::default(),
            )
            .unwrap()
            .id
    };
    let global = register("orders-value");
    let other = register("returns-value");
    assert!(
        registry
            .validate_publish("sales", "orders", global, b"3")
            .is_ok()
    );
    assert!(
        registry
            .validate_publish("sales", "orders", other, b"3")
            .is_err()
    );
    let local = register("sales/orders-value");
    assert!(
        registry
            .validate_publish("sales", "orders", global, b"3")
            .is_err()
    );
    assert!(
        registry
            .validate_publish("sales", "orders", local, b"3")
            .is_ok()
    );
}

#[test]
fn the_latest_version_follows_every_change() {
    let dir = tempfile::tempdir().unwrap();
    let reg = SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap();
    let register = |title: &str| {
        let schema = format!(r#"{{"type":"object","title":"{title}"}}"#);
        reg.register(
            "s-value",
            SchemaType::Json,
            &schema,
            vec![],
            ContractMetadata::default(),
        )
        .unwrap()
    };
    assert!(reg.get_latest("s-value").is_err());
    let first = register("one");
    assert_eq!(reg.get_latest("s-value").unwrap().id, first.id);
    let second = register("two");
    assert_eq!(reg.get_latest("s-value").unwrap().id, second.id);
    reg.delete_version("s-value", second.version, false)
        .unwrap();
    assert_eq!(reg.get_latest("s-value").unwrap().id, first.id);
    reg.delete_subject("s-value", true).unwrap();
    assert!(reg.get_latest("s-value").is_err());
}
