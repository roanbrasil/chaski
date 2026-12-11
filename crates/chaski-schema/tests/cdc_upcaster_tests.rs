#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;

use chaski_schema::{
    CdcRegistry, ConsumerContract, SchemaRegistry, SchemaResult, Upcaster, UpcasterPipeline,
    register_tool_schema,
};
use serde_json::{Value, json};
use tempfile::tempdir;

#[derive(Debug)]
struct OrderV1ToV2;

impl Upcaster for OrderV1ToV2 {
    fn subject(&self) -> &'static str {
        "orders-value"
    }

    fn source_version(&self) -> u32 {
        1
    }

    fn target_version(&self) -> u32 {
        2
    }

    fn upcast(&self, mut payload: Value) -> SchemaResult<Value> {
        if let Some(obj) = payload.as_object_mut()
            && !obj.contains_key("currency")
        {
            obj.insert("currency".to_owned(), Value::String("USD".to_owned()));
        }
        Ok(payload)
    }
}

#[test]
fn cdc_per_consumer_verification_tool_schemas_and_upcaster_pipeline() {
    let dir = tempdir().unwrap();
    let registry = SchemaRegistry::open(&dir.path().join("schemas.redb")).unwrap();
    let cdc = CdcRegistry::new();

    // 1. Register two downstream consumer contracts on `orders-value`
    cdc.register(ConsumerContract {
        subject: "orders-value".to_owned(),
        consumer_agent_id: "billing-agent".to_owned(),
        required_fields: vec!["order_id".to_owned(), "amount".to_owned()],
        required_enum_values: HashMap::from([(
            "status".to_owned(),
            vec!["PAID".to_owned(), "REFUNDED".to_owned()],
        )]),
        example_payloads: vec![json!({"order_id": "o-1", "amount": 50, "status": "PAID"})],
    });
    cdc.register(ConsumerContract {
        subject: "orders-value".to_owned(),
        consumer_agent_id: "analytics-agent".to_owned(),
        required_fields: vec!["order_id".to_owned()],
        required_enum_values: HashMap::new(),
        example_payloads: vec![json!({"order_id": "o-1"})],
    });

    // Candidate schema drops `amount` and removes `REFUNDED` -> breaks billing-agent, passes analytics-agent!
    let breaking_candidate = r#"{
        "type": "object",
        "required": ["order_id"],
        "properties": {
            "order_id": { "type": "string" },
            "status": { "type": "string", "enum": ["PAID"] }
        }
    }"#;
    let reports = cdc
        .verify_candidate_json_schema("orders-value", breaking_candidate)
        .unwrap();
    let analytics = reports
        .iter()
        .find(|r| r.consumer_agent_id == "analytics-agent")
        .unwrap();
    let billing = reports
        .iter()
        .find(|r| r.consumer_agent_id == "billing-agent")
        .unwrap();
    assert!(analytics.passed);
    assert!(!billing.passed);
    assert!(billing.failures.iter().any(|f| f.contains("amount")));
    assert!(billing.failures.iter().any(|f| f.contains("REFUNDED")));

    // 2. Register versioned MCP/tool input + output schemas in SchemaRegistry
    let (inp, out) = register_tool_schema(
        &registry,
        "stripe_charge",
        r#"{"type":"object","required":["amount"],"properties":{"amount":{"type":"integer"}}}"#,
        Some(r#"{"type":"object","required":["charge_id"],"properties":{"charge_id":{"type":"string"}}}"#),
        "payments-team",
    )
    .unwrap();
    assert_eq!(inp.subject, "tool:stripe_charge:input");
    assert_eq!(out.unwrap().subject, "tool:stripe_charge:output");

    // 3. Upcaster pipeline upgrades v1 -> v2 cleanly on replay
    let mut pipeline = UpcasterPipeline::new();
    pipeline.register(Arc::new(OrderV1ToV2));
    let (upgraded, ver) = pipeline
        .upcast_to(
            "orders-value",
            1,
            2,
            json!({"order_id": "o-1", "amount": 50}),
        )
        .unwrap();
    assert_eq!(ver, 2);
    assert_eq!(upgraded["currency"], "USD");
}
