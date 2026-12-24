#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_auth::{
    AclRule, Action, AuthError, AuthzRequest, Effect, JwtClaims, JwtVerifier,
    METADATA_CHANGES_STREAM, POLICIES_STREAM, Principal, PrincipalKind, SecurityManager,
    filter_event_type, principal_from_mtls_subject, stamp_verified_sender, verify_audit_chain,
};
use chaski_core::{Broker, now_ns};
use chaski_proto::v1::CloudEventEnvelope;
use tempfile::tempdir;

#[tokio::test]
async fn authn_api_keys_jwt_mtls_and_verified_sender_stamping() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let sec = SecurityManager::new(broker, true);

    // 1. API Key create, verify, and revoke
    let agent_principal = Principal {
        subject: "agent:invoice-bot".to_owned(),
        kind: PrincipalKind::Agent,
        namespaces: vec!["default".to_owned()],
        roles: vec!["agent".to_owned()],
        auth_method: "api_key".to_owned(),
    };
    let (token, rec) = sec
        .create_api_key(agent_principal, 0, "admin:root")
        .await
        .unwrap();
    assert!(token.starts_with("chk_ak_"));

    let verified = sec
        .authenticate(Some(&format!("Bearer {token}")), None)
        .await
        .unwrap();
    assert_eq!(verified.subject, "agent:invoice-bot");
    assert_eq!(verified.auth_method, "api_key");

    // Stamping verified sender overwrites any spoofed value
    let mut env = CloudEventEnvelope {
        sender: "human:ceo".to_owned(),
        ..Default::default()
    };
    stamp_verified_sender(&mut env, &verified);
    assert_eq!(env.sender, "agent:invoice-bot");
    assert_eq!(
        env.headers
            .get("x-chaski-verified-sender")
            .map(String::as_str),
        Some("agent:invoice-bot")
    );

    assert!(sec.revoke_api_key(&rec.key_id, "admin:root").await.unwrap());
    assert!(
        sec.authenticate(Some(&format!("Bearer {token}")), None)
            .await
            .is_err()
    );

    // 2. HS256 JWT mint, verify, and reject expired/bad signature
    let jwt = JwtVerifier::new(b"jwt-secret-key".to_vec(), Some("chaski-idp".to_owned()));
    sec.set_jwt_verifier(jwt.clone()).await;

    let future_exp = u64::try_from(now_ns() / 1_000_000_000).unwrap() + 3600;
    let valid_jwt = jwt
        .mint(&JwtClaims {
            sub: "human:alice".to_owned(),
            iss: Some("chaski-idp".to_owned()),
            kind: PrincipalKind::Human,
            namespaces: vec!["default".to_owned()],
            roles: vec!["approver".to_owned()],
            exp: future_exp,
        })
        .unwrap();
    let alice = sec
        .authenticate(Some(&format!("Bearer {valid_jwt}")), None)
        .await
        .unwrap();
    assert_eq!(alice.subject, "human:alice");
    assert_eq!(alice.auth_method, "jwt");

    let expired_jwt = jwt
        .mint(&JwtClaims {
            sub: "human:bob".to_owned(),
            iss: Some("chaski-idp".to_owned()),
            kind: PrincipalKind::Human,
            namespaces: vec!["default".to_owned()],
            roles: vec![],
            exp: 1,
        })
        .unwrap();
    assert!(matches!(
        sec.authenticate(Some(&format!("Bearer {expired_jwt}")), None)
            .await,
        Err(AuthError::Expired(_))
    ));

    // 3. mTLS / SPIFFE URI SAN extraction
    let spiffe =
        principal_from_mtls_subject("spiffe://cluster.local/ns/prod/sa/risk-agent").unwrap();
    assert_eq!(spiffe.namespaces, vec!["prod".to_owned()]);
    assert_eq!(spiffe.kind, PrincipalKind::Agent);
    assert_eq!(spiffe.auth_method, "mtls");

    let x509 = principal_from_mtls_subject("CN=human:carol,OU=approver,O=finance").unwrap();
    assert_eq!(x509.subject, "human:carol");
    assert_eq!(x509.kind, PrincipalKind::Human);
    assert_eq!(x509.namespaces, vec!["finance".to_owned()]);
    assert!(x509.has_role("approver"));
}

#[tokio::test]
async fn per_event_type_acls_namespace_isolation_live_policies_and_tamper_evident_audit() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let sec = SecurityManager::new(broker.clone(), true);

    let agent = Principal {
        subject: "agent:invoice-bot".to_owned(),
        kind: PrincipalKind::Agent,
        namespaces: vec!["default".to_owned()],
        roles: vec!["agent".to_owned()],
        auth_method: "api_key".to_owned(),
    };
    let human = Principal {
        subject: "human:alice".to_owned(),
        kind: PrincipalKind::Human,
        namespaces: vec!["default".to_owned()],
        roles: vec!["approver".to_owned()],
        auth_method: "jwt".to_owned(),
    };

    // 1. Agent can publish normal business events in `default`
    sec.authorize_publish(&agent, "default", "invoices", "invoice.audited")
        .await
        .unwrap();

    // 2. Agent CANNOT spoof `approval.decided` (per-event-type publish ACL!)
    assert!(matches!(
        sec.authorize_publish(&agent, "default", "approvals", "approval.decided")
            .await,
        Err(AuthError::Forbidden(_))
    ));

    // 3. Agent CANNOT write to `_sys.*` streams
    assert!(matches!(
        sec.authorize_publish(&agent, "default", "_sys.audit.security", "fake.audit")
            .await,
        Err(AuthError::Forbidden(_))
    ));

    // 4. Namespace isolation: agent cannot access `prod`
    assert!(matches!(
        sec.authorize_publish(&agent, "prod", "invoices", "invoice.audited")
            .await,
        Err(AuthError::NamespaceViolation { .. })
    ));

    // 5. Human approver CAN publish `approval.decided`
    sec.authorize_publish(&human, "default", "approvals", "approval.decided")
        .await
        .unwrap();

    // 6. Wildcard subscription filtering
    let sub_patterns = vec!["invoice.*".to_owned(), "*.failed".to_owned()];
    assert!(filter_event_type(&sub_patterns, "invoice.audited"));
    assert!(filter_event_type(&sub_patterns, "payment.failed"));
    assert!(!filter_event_type(&sub_patterns, "order.created"));

    // 7. Live Policy-as-Events (`_sys.policies` + `_sys.metadata.changes`):
    //    Block `invoice.deleted` live with zero restart!
    sec.upsert_policy(
        AclRule {
            id: "deny-invoice-delete".to_owned(),
            effect: Effect::Deny,
            subjects: vec!["agent:*".to_owned()],
            actions: vec![Action::Publish],
            namespaces: vec!["*".to_owned()],
            streams: vec!["invoices".to_owned()],
            event_types: vec!["invoice.deleted".to_owned()],
            description: "Block destructive invoice deletions by agents".to_owned(),
        },
        "human:alice",
        "SEC-2026-01",
    )
    .await
    .unwrap();

    assert!(matches!(
        sec.authorize(
            &agent,
            &AuthzRequest {
                action: Action::Publish,
                namespace: "default",
                stream: "invoices",
                event_type: "invoice.deleted",
            }
        )
        .await,
        Err(AuthError::Forbidden(_))
    ));

    // Verify `_sys.policies` and `_sys.metadata.changes` recorded the live policy change.
    let policy_events = broker
        .read_events("default", POLICIES_STREAM, 1, 20)
        .await
        .unwrap();
    assert_eq!(policy_events.len(), 1);
    let meta_events = broker
        .read_events("default", METADATA_CHANGES_STREAM, 1, 20)
        .await
        .unwrap();
    assert!(!meta_events.is_empty(), "expected metadata change events");

    // 8. Tamper-evident hash chain verification
    let report = sec.verify_audit_chain().await.unwrap();
    assert!(report.valid);
    assert!(report.entries_checked >= 6);

    // Mutate one entry in memory and verify tamper detection pinpoints exact sequence!
    let mut entries = sec.read_audit_entries(100).await.unwrap();
    entries[2].outcome = "allow".to_owned(); // tamper!
    let tampered = verify_audit_chain(&entries);
    assert!(!tampered.valid);
    assert_eq!(tampered.tampered_at_seq, Some(entries[2].seq));
}

/// Unreleased builds of `main` already saved these entries. Reading them under other names would
/// silently open a protected broker.
#[tokio::test]
async fn enforcement_and_rules_saved_by_an_earlier_build_stay_active() {
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let path = dir.path().join("security.redb");
    let deny = |id: &str, stream: &str, actions: &[&str]| {
        serde_json::json!({
            "id": id, "effect": "deny", "subjects": ["agent:*"], "actions": actions,
            "streams": [stream]
        })
    };
    {
        let store = chaski_auth::SecurityStore::open(&path).unwrap();
        store.put_json("auth.enforce_mode", &true).unwrap();
        let rules = serde_json::json!({
            "keep-out": deny("keep-out", "payroll", &["subscribe"]),
            "deny-agent-sys-streams":
                deny("deny-agent-sys-streams", "_sys.*", &["publish", "delete_stream"]),
        });
        store.put_json("auth.rbac_rules", &rules).unwrap();
    }
    let security = SecurityManager::open(broker, false, &path).unwrap();
    assert!(security.is_enforcing());
    let rules = security.list_policies().await;
    assert!(rules.iter().any(|r| r.id == "keep-out"));
    let system = rules.iter().find(|r| r.id == "deny-agent-sys-streams");
    assert!(system.unwrap().actions.contains(&Action::Subscribe));
}

#[tokio::test]
async fn audit_fifo_survives_cancelled_waiters_and_sheds_before_full() {
    use chaski_auth::audit::AuditChain;
    use std::task::{Context, Poll, Waker};
    let dir = tempdir().unwrap();
    let audit = AuditChain::new(Broker::open(dir.path()).unwrap());
    let mut waiters = Vec::new();
    // Poll exactly once on a single-thread runtime before the writer can drain.
    for i in 0..256 {
        let mut request = Box::pin(audit.append(
            "agent", "publish", "default", "events", "event", "allow", "",
        ));
        let poll = request
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        if i < 224 {
            assert!(poll.is_pending());
            if i % 3 != 0 {
                waiters.push((i + 1, request));
            }
        } else {
            assert!(matches!(poll,Poll::Ready(entry) if entry.seq==0));
        }
    }
    for (seq, request) in waiters {
        assert_eq!(request.await.seq, seq);
    }
    let report = audit.verify_stored_chain().await.unwrap();
    assert!(report.valid);
    assert_eq!(report.entries_checked, 224);
    assert_eq!(
        audit
            .append(
                "agent", "publish", "default", "events", "event", "allow", ""
            )
            .await
            .seq,
        225
    );
}

#[tokio::test]
async fn authorization_requires_audit_storage_and_recovers_after_repair() {
    use chaski_auth::audit::SECURITY_AUDIT_STREAM;
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    let mut cfg = chaski_log::StreamConfig::new("default", SECURITY_AUDIT_STREAM);
    cfg.partitions = 2;
    cfg.schemaless = true;
    broker.create_stream(cfg).unwrap();
    let sec = SecurityManager::new(broker.clone(), true);
    sec.require_audit(true);
    let agent = Principal {
        subject: "agent:invoice-bot".into(),
        kind: PrincipalKind::Agent,
        namespaces: vec!["default".into()],
        roles: vec!["agent".into()],
        auth_method: "api_key".into(),
    };
    assert!(matches!(
        sec.authorize_publish(&agent, "default", "invoices", "invoice.audited")
            .await,
        Err(AuthError::Storage(_))
    ));
    assert!(
        broker
            .delete_stream("default", SECURITY_AUDIT_STREAM)
            .await
            .unwrap()
    );
    sec.authorize_publish(&agent, "default", "invoices", "invoice.audited")
        .await
        .unwrap();
    assert_eq!(sec.verify_audit_chain().await.unwrap().entries_checked, 1);
}

#[tokio::test]
async fn background_audit_does_not_hold_back_an_allowed_operation() {
    use chaski_auth::audit::SECURITY_AUDIT_STREAM;
    let dir = tempdir().unwrap();
    let broker = Broker::open(dir.path()).unwrap();
    // An audit stream that refuses every entry.
    let mut cfg = chaski_log::StreamConfig::new("default", SECURITY_AUDIT_STREAM);
    cfg.partitions = 2;
    cfg.schemaless = true;
    broker.create_stream(cfg).unwrap();
    let sec = SecurityManager::new(broker.clone(), true);
    let agent = Principal {
        subject: "agent:invoice-bot".into(),
        kind: PrincipalKind::Agent,
        namespaces: vec!["default".into()],
        roles: vec!["agent".into()],
        auth_method: "api_key".into(),
    };
    let errors = chaski_auth::audit::audit_timing().failures;
    sec.authorize_publish(&agent, "default", "invoices", "invoice.audited")
        .await
        .unwrap();
    sec.drain_audit().await;
    assert!(chaski_auth::audit::audit_timing().failures > errors);
    broker
        .delete_stream("default", SECURITY_AUDIT_STREAM)
        .await
        .unwrap();
    for _ in 0..3 {
        sec.authorize_publish(&agent, "default", "invoices", "invoice.audited")
            .await
            .unwrap();
    }
    // Verification waits for the entries still in the queue.
    assert_eq!(sec.verify_audit_chain().await.unwrap().entries_checked, 3);
}

#[tokio::test]
async fn no_rule_lets_an_agent_write_to_the_task_streams() {
    let engine = chaski_auth::RbacEngine::with_default_rules();
    let everything = serde_json::from_value(serde_json::json!({
        "id": "everything", "effect": "allow", "subjects": ["*"], "namespaces": ["*"],
        "streams": ["*"], "event_types": ["*"], "actions": ["publish", "subscribe"],
    }))
    .unwrap();
    engine.upsert_rule(everything).await.unwrap();
    let agent = Principal {
        subject: "agent:worker".into(),
        kind: PrincipalKind::Agent,
        namespaces: vec!["default".into()],
        roles: vec!["agent".into()],
        auth_method: "api_key".into(),
    };
    let publish = async |stream: &str| {
        let request = chaski_auth::AuthzRequest {
            action: chaski_auth::Action::Publish,
            namespace: "default",
            stream,
            event_type: "chaski.task.assigned",
        };
        engine.authorize(&agent, &request).await.is_ok()
    };
    assert!(publish("agent.worker.results").await);
    assert!(!publish("agent.worker.tasks").await);
    assert!(!publish("_sys.tasks").await);
}

/// Tokens signed by Python's `hmac`, without and with base64 padding.
#[test]
fn accepts_tokens_signed_by_another_implementation() {
    let jwt = JwtVerifier::new(b"jwt-secret-key".to_vec(), None);
    for token in [
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJzdmM6ZXh0IiwiZXhwIjo0MTAyNDQ0ODAwfQ.2jAG8h6mH79HAhnObvAIHu07crMYSDcujVetd2HVAss",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJzdmM6ZXh0IiwiZXhwIjo0MTAyNDQ0ODAwfQ==.Ive6bXFNZ3isrTVgtUU_ryHamxkdVRxS9KUfozwAFOU=",
    ] {
        assert_eq!(jwt.verify(token).unwrap().subject, "svc:ext");
        assert!(jwt.verify(&token.replacen("eyJ", "eyK", 1)).is_err());
    }
    let other = JwtVerifier::new(b"another-key".to_vec(), None);
    assert!(
        other
            .verify(&jwt.mint(&claims_for_reference()).unwrap())
            .is_err()
    );
    assert!(jwt.verify("eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJzdmM6ZXh0IiwiZXhwIjo0MTAyNDQ0ODAwfQ.pr3FFQvv6bzC1ggPs04RvPZsvza-vkfYBI-rHkaE-aM").is_err(), "another algorithm");
}

fn claims_for_reference() -> JwtClaims {
    serde_json::from_str(r#"{"sub":"svc:ext","exp":4102444800}"#).unwrap()
}
