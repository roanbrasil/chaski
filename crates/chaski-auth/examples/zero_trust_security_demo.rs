//! Runnable Phase 7 sample: Zero-Trust `AuthN`, Per-Event-Type Publish ACLs,
//! Live Policy-as-Events (`_sys.policies`), and Tamper-Evident Audit Chain Verification.
//!
//! Run with:
//! `cargo run -p chaski-auth --example zero_trust_security_demo`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use chaski_auth::{
    AclRule, Action, Effect, JwtClaims, JwtVerifier, Principal, PrincipalKind, SecurityManager,
    verify_audit_chain,
};
use chaski_core::{Broker, now_ns};
use tempfile::tempdir;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let broker = Broker::open(dir.path())?;
    let sec = SecurityManager::new(broker, true);

    // 1. Issue an API key for an autonomous agent & a JWT for a human approver
    let (agent_token, _) = sec
        .create_api_key(
            Principal {
                subject: "agent:billing-bot".to_owned(),
                kind: PrincipalKind::Agent,
                namespaces: vec!["finance".to_owned()],
                roles: vec!["agent".to_owned()],
                auth_method: "api_key".to_owned(),
            },
            0,
            "admin:bootstrap",
        )
        .await?;

    let jwt = JwtVerifier::new(b"demo-hs256-secret".to_vec(), Some("chaski".to_owned()));
    sec.set_jwt_verifier(jwt.clone()).await;
    let exp = u64::try_from(now_ns() / 1_000_000_000).unwrap_or(0) + 3600;
    let human_jwt = jwt.mint(&JwtClaims {
        sub: "human:alice".to_owned(),
        iss: Some("chaski".to_owned()),
        kind: PrincipalKind::Human,
        namespaces: vec!["finance".to_owned()],
        roles: vec!["approver".to_owned()],
        exp,
    })?;

    let agent = sec
        .authenticate(Some(&format!("Bearer {agent_token}")), None)
        .await?;
    let human = sec
        .authenticate(Some(&format!("Bearer {human_jwt}")), None)
        .await?;
    println!(
        "1. Authenticated '{}' ({}) and '{}' ({})",
        agent.subject, agent.auth_method, human.subject, human.auth_method
    );

    // 2. Per-event-type publish ACL enforcement
    sec.authorize_publish(&agent, "finance", "payouts", "payout.requested")
        .await?;
    println!("2. agent:billing-bot -> ALLOWED publish 'payout.requested' in finance/payouts");

    let spoof = sec
        .authorize_publish(&agent, "finance", "payouts", "approval.decided")
        .await;
    println!(
        "3. agent:billing-bot -> BLOCKED forging 'approval.decided': {}",
        spoof.unwrap_err()
    );

    sec.authorize_publish(&human, "finance", "payouts", "approval.decided")
        .await?;
    println!("4. human:alice (approver) -> ALLOWED publish 'approval.decided'");

    // 3. Live Policy-as-Events (`_sys.policies`) — zero restart
    sec.upsert_policy(
        AclRule {
            id: "freeze-payout-wire".to_owned(),
            effect: Effect::Deny,
            subjects: vec!["agent:*".to_owned()],
            actions: vec![Action::Publish],
            namespaces: vec!["finance".to_owned()],
            streams: vec!["payouts".to_owned()],
            event_types: vec!["payout.wire.*".to_owned()],
            description: "Emergency wire transfer freeze".to_owned(),
        },
        "human:alice",
        "INC-2026-42",
    )
    .await?;

    let frozen = sec
        .authorize_publish(&agent, "finance", "payouts", "payout.wire.initiate")
        .await;
    println!(
        "5. Live policy 'freeze-payout-wire' applied -> BLOCKED: {}",
        frozen.unwrap_err()
    );

    // 4. Verify tamper-evident `_sys.audit.security` hash chain
    let report = sec.verify_audit_chain().await?;
    println!(
        "6. Audit chain verified: valid={} entries={} head={}..",
        report.valid,
        report.entries_checked,
        &report.head_hash[..16]
    );

    // Demonstrate tamper detection (flip a denied entry to "allow")
    let mut entries = sec.read_audit_entries(50).await?;
    "allow".clone_into(&mut entries[2].outcome);
    let tampered = verify_audit_chain(&entries);
    println!(
        "7. Simulated tamper detected: valid={} tampered_at_seq={:?}",
        tampered.valid, tampered.tampered_at_seq
    );

    Ok(())
}
