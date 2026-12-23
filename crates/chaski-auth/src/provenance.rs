//! Ed25519 Agent Event Provenance & Attenuated Delegation Chains (`#149`).
//!
//! Prevents spoofing and **Confused Deputy** privilege-escalation attacks in multi-agent
//! workflows by verifying:
//! 1. Ed25519 signatures over canonical `CloudEventEnvelope` payloads (`chaski_signer`, `chaski_signature`).
//! 2. Signed delegation chains (`principal -> agent A -> agent B`) with strict scope
//!    attenuation (each hop's scopes MUST be a subset of its parent's scopes) and expiration.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chaski_core::now_ns;
use chaski_proto::v1::CloudEventEnvelope;
use ed25519_compact::{PublicKey, SecretKey, Signature};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock};

use crate::rbac::matches_glob;
use crate::replicated::Edit;
use crate::store::SecurityStore;

pub(crate) const STORE_KEY_RECORDS: &str = "provenance.keys";
pub(crate) const STORE_KEY_REQUIRE_SIGNED: &str = "provenance.require_signed";

/// Envelope header carrying the signing agent or principal ID.
pub const SIGNER_HEADER: &str = "chaski_signer";
/// Envelope header carrying the base64-encoded Ed25519 signature.
pub const SIGNATURE_HEADER: &str = "chaski_signature";
/// Envelope header carrying an optional JSON-encoded `Vec<DelegationLink>`.
pub const DELEGATION_CHAIN_HEADER: &str = "chaski_delegation_chain";
/// Broker-stamped header confirming Ed25519 provenance verification succeeded.
pub const VERIFIED_PROVENANCE_HEADER: &str = "x-chaski-provenance-verified";
/// Broker-stamped header listing effective attenuated scopes when a delegation chain is present.
pub const EFFECTIVE_SCOPES_HEADER: &str = "x-chaski-effective-scopes";

/// Registered Ed25519 public key record for an agent or root principal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentPublicKeyRecord {
    /// Agent or principal identifier (e.g. `"agent:triage"`, `"principal:alice"`).
    pub agent_id: String,
    /// Standard base64-encoded 32-byte Ed25519 public key.
    pub public_key_b64: String,
    /// Signature algorithm (`"Ed25519"`).
    pub algorithm: String,
    /// Registration timestamp in nanoseconds.
    pub registered_at_ns: i64,
    /// Whether this key has been revoked.
    pub revoked: bool,
}

/// A single cryptographically signed link in a delegation chain (`issuer -> delegate`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DelegationLink {
    /// Principal or parent agent granting authority.
    pub issuer: String,
    /// Child agent receiving attenuated authority.
    pub delegate: String,
    /// Attenuated scopes granted to `delegate` (must be covered by parent link's scopes).
    pub scopes: Vec<String>,
    /// Expiration timestamp in nanoseconds (`0` means no expiration).
    #[serde(default)]
    pub expires_at_ns: i64,
    /// Base64-encoded Ed25519 signature by `issuer` over [`canonical_delegation_bytes`].
    pub signature_b64: String,
}

/// Provenance verification outcome returned on success.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProvenanceVerification {
    /// Whether cryptographic provenance was actually checked (`false` only when unsigned & optional).
    pub verified: bool,
    /// Verified signer ID, if signed.
    pub signer: Option<String>,
    /// Root principal at the head of the delegation chain, if present.
    pub root_principal: Option<String>,
    /// Effective attenuated scopes granted to the leaf signer, if delegated.
    pub effective_scopes: Vec<String>,
    /// Number of delegation hops verified.
    pub delegation_depth: usize,
}

/// Provenance or delegation verification failure.
#[derive(Debug, thiserror::Error)]
pub enum ProvenanceError {
    /// Key or policy state could not be read or persisted.
    #[error("provenance storage error: {0}")]
    Storage(String),

    /// Missing required signature headers when `require_signed` is enabled.
    #[error("unsigned event rejected: missing `{SIGNER_HEADER}` or `{SIGNATURE_HEADER}` header")]
    MissingSignature,
    /// Invalid base64 or malformed Ed25519 public key / signature bytes.
    #[error("invalid cryptographic encoding: {0}")]
    InvalidEncoding(String),
    /// Signer or delegation issuer does not have a registered public key.
    #[error("unknown signer or issuer '{0}': no registered Ed25519 public key")]
    UnknownKey(String),
    /// Signer or delegation issuer key has been revoked.
    #[error("key revoked for '{0}'")]
    KeyRevoked(String),
    /// Ed25519 signature verification failed.
    #[error("invalid Ed25519 signature for '{0}'")]
    InvalidSignature(String),
    /// Delegation chain JSON could not be parsed or was empty.
    #[error("invalid delegation chain: {0}")]
    InvalidDelegation(String),
    /// Delegation chain continuity broken (`link[i].delegate != link[i+1].issuer`).
    #[error("broken delegation chain continuity between '{expected}' and '{actual}'")]
    BrokenChain {
        /// Expected issuer (previous delegate).
        expected: String,
        /// Actual issuer in the next link.
        actual: String,
    },
    /// Delegation link has expired.
    #[error("delegation link from '{issuer}' to '{delegate}' has expired")]
    ExpiredDelegation {
        /// Link issuer.
        issuer: String,
        /// Link delegate.
        delegate: String,
    },
    /// Confused Deputy / privilege escalation detected: child requested a scope not held by parent.
    #[error(
        "privilege escalation blocked (confused deputy): '{issuer}' cannot delegate scope '{scope}' to '{delegate}'"
    )]
    PrivilegeEscalation {
        /// Parent issuer.
        issuer: String,
        /// Child delegate.
        delegate: String,
        /// Escalated scope.
        scope: String,
    },
    /// Leaf delegate does not hold the required scope for the action/event.
    #[error("delegated signer '{signer}' lacks required scope '{required_scope}'")]
    InsufficientScope {
        /// Leaf signer.
        signer: String,
        /// Required scope.
        required_scope: String,
    },
}

/// Computes canonical signing bytes for an event envelope.
///
/// Format: `chaski-event-v1|{ns}|{stream}|{event_type}|{partition_key}|{sha256_hex(payload)}`
#[must_use]
pub fn canonical_event_signing_bytes(
    namespace: &str,
    stream: &str,
    event_type: &str,
    partition_key: &str,
    payload: &[u8],
) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(payload);
    let digest = hasher.finalize();
    let hex_hash = hex_encode(&digest);
    format!("chaski-event-v1|{namespace}|{stream}|{event_type}|{partition_key}|{hex_hash}")
        .into_bytes()
}

/// Computes canonical signing bytes for a [`DelegationLink`].
///
/// Format: `chaski-delegation-v1|{issuer}|{delegate}|{sorted_scopes_csv}|{expires_at_ns}`
#[must_use]
pub fn canonical_delegation_bytes(
    issuer: &str,
    delegate: &str,
    scopes: &[String],
    expires_at_ns: i64,
) -> Vec<u8> {
    let mut sorted: Vec<&str> = scopes.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    let joined = sorted.join(",");
    format!("chaski-delegation-v1|{issuer}|{delegate}|{joined}|{expires_at_ns}").into_bytes()
}

/// Signs a canonical event envelope with an Ed25519 [`SecretKey`] and returns base64 signature.
#[must_use]
pub fn sign_event_envelope(
    signing_key: &SecretKey,
    namespace: &str,
    stream: &str,
    event_type: &str,
    partition_key: &str,
    payload: &[u8],
) -> String {
    let msg = canonical_event_signing_bytes(namespace, stream, event_type, partition_key, payload);
    let sig = signing_key.sign(&msg, None);
    B64.encode(sig.as_ref())
}

/// Creates a cryptographically signed [`DelegationLink`] using `issuer`'s Ed25519 [`SecretKey`].
#[must_use]
pub fn sign_delegation_link(
    signing_key: &SecretKey,
    issuer: impl Into<String>,
    delegate: impl Into<String>,
    scopes: Vec<String>,
    expires_at_ns: i64,
) -> DelegationLink {
    let issuer = issuer.into();
    let delegate = delegate.into();
    let msg = canonical_delegation_bytes(&issuer, &delegate, &scopes, expires_at_ns);
    let sig = signing_key.sign(&msg, None);
    DelegationLink {
        issuer,
        delegate,
        scopes,
        expires_at_ns,
        signature_b64: B64.encode(sig.as_ref()),
    }
}

/// Engine managing Ed25519 agent public keys, event provenance verification, and delegation chains.
#[derive(Debug, Default)]
pub struct ProvenanceEngine {
    keys: Arc<RwLock<HashMap<String, (AgentPublicKeyRecord, PublicKey)>>>,
    require_signed: Arc<AtomicBool>,
    /// Held during a change. Readers are not blocked while a cluster agrees on it.
    changing: Arc<Mutex<()>>,
    store: Option<Arc<SecurityStore>>,
}

type VerifyingKeys = HashMap<String, (AgentPublicKeyRecord, PublicKey)>;

fn saved_keys(store: &SecurityStore) -> Result<VerifyingKeys, ProvenanceError> {
    let records: Vec<AgentPublicKeyRecord> = store
        .load(STORE_KEY_RECORDS)
        .map_err(ProvenanceError::Storage)?
        .unwrap_or_default();
    records
        .into_iter()
        .map(|record| {
            let key = decode_verifying_key(&record.public_key_b64)?;
            Ok((record.agent_id.clone(), (record, key)))
        })
        .collect()
}

impl ProvenanceEngine {
    /// Creates a new [`ProvenanceEngine`] (signatures verified whenever present; optional by default).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a [`ProvenanceEngine`] backed by `store`, restoring all keys and policy on boot.
    ///
    /// # Errors
    /// Returns [`ProvenanceError::Storage`] if saved keys or policy cannot be read, and
    /// [`ProvenanceError::InvalidEncoding`] if a saved key is corrupt.
    pub fn with_store(store: Arc<SecurityStore>) -> Result<Self, ProvenanceError> {
        let map = saved_keys(&store)?;
        let require = store
            .load(STORE_KEY_REQUIRE_SIGNED)
            .map_err(ProvenanceError::Storage)?
            .unwrap_or(false);
        Ok(Self {
            keys: Arc::new(RwLock::new(map)),
            require_signed: Arc::new(AtomicBool::new(require)),
            changing: Arc::default(),
            store: Some(store),
        })
    }

    /// Loads the saved keys and policy again.
    pub(crate) async fn reload(&self) -> Result<(), ProvenanceError> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        let keys = saved_keys(store)?;
        let require = store
            .load(STORE_KEY_REQUIRE_SIGNED)
            .map_err(ProvenanceError::Storage)?
            .unwrap_or(false);
        *self.keys.write().await = keys;
        self.require_signed.store(require, Ordering::SeqCst);
        Ok(())
    }

    async fn begin(&self, key: &'static str) -> Result<Edit<'_>, ProvenanceError> {
        Edit::begin(self.store.as_ref(), key)
            .await
            .map_err(ProvenanceError::Storage)
    }

    /// Toggles whether unsigned events must be rejected (`true`) or allowed (`false`).
    ///
    /// # Errors
    /// Returns [`ProvenanceError::Storage`] if the policy cannot be persisted.
    pub async fn set_require_signed(&self, require: bool) -> Result<(), ProvenanceError> {
        let _changing = self.changing.lock().await;
        let edit = self.begin(STORE_KEY_REQUIRE_SIGNED).await?;
        if !edit
            .save(&require)
            .await
            .map_err(ProvenanceError::Storage)?
        {
            self.require_signed.store(require, Ordering::SeqCst);
        }
        Ok(())
    }

    /// Returns whether unsigned events are rejected.
    #[must_use]
    pub fn is_require_signed(&self) -> bool {
        self.require_signed.load(Ordering::SeqCst)
    }

    /// Registers or rotates an Ed25519 public key (base64-encoded 32 bytes) for `agent_id`.
    ///
    /// # Errors
    /// Returns [`ProvenanceError::InvalidEncoding`] if `agent_id` is empty or the key is invalid,
    /// and [`ProvenanceError::Storage`] if it cannot be persisted.
    pub async fn register_key(
        &self,
        agent_id: impl Into<String>,
        public_key_b64: impl Into<String>,
    ) -> Result<AgentPublicKeyRecord, ProvenanceError> {
        let agent_id = agent_id.into();
        let public_key_b64 = public_key_b64.into();
        if agent_id.trim().is_empty() {
            return Err(ProvenanceError::InvalidEncoding(
                "agent_id must not be empty".to_owned(),
            ));
        }
        let verifying_key = decode_verifying_key(&public_key_b64)?;
        let record = AgentPublicKeyRecord {
            agent_id: agent_id.clone(),
            public_key_b64,
            algorithm: "Ed25519".to_owned(),
            registered_at_ns: now_ns(),
            revoked: false,
        };
        let _changing = self.changing.lock().await;
        let edit = self.begin(STORE_KEY_RECORDS).await?;
        let mut records = self.list_keys().await;
        records.retain(|r| r.agent_id != agent_id);
        records.push(record.clone());
        if !edit
            .save(&records)
            .await
            .map_err(ProvenanceError::Storage)?
        {
            self.keys
                .write()
                .await
                .insert(agent_id, (record.clone(), verifying_key));
        }
        Ok(record)
    }

    /// Marks an agent's registered public key as revoked.
    ///
    /// # Errors
    /// Returns [`ProvenanceError::Storage`] if the revocation cannot be persisted. The key stops
    /// being accepted by this process either way.
    pub async fn revoke_key(&self, agent_id: &str) -> Result<bool, ProvenanceError> {
        let _changing = self.changing.lock().await;
        let edit = self.begin(STORE_KEY_RECORDS).await?;
        let Some((record, _)) = self
            .keys
            .write()
            .await
            .get_mut(agent_id)
            .map(|(record, key)| {
                record.revoked = true;
                (record.clone(), *key)
            })
        else {
            return Ok(false);
        };
        let mut records = self.list_keys().await;
        records.retain(|r| r.agent_id != record.agent_id);
        records.push(record);
        edit.save(&records)
            .await
            .map_err(ProvenanceError::Storage)?;
        Ok(true)
    }

    /// Lists all registered public key records.
    pub async fn list_keys(&self) -> Vec<AgentPublicKeyRecord> {
        let mut list: Vec<AgentPublicKeyRecord> = self
            .keys
            .read()
            .await
            .values()
            .map(|(rec, _)| rec.clone())
            .collect();
        list.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
        list
    }

    /// Verifies a delegation chain with strict scope attenuation (Confused Deputy prevention).
    ///
    /// # Errors
    /// Returns a [`ProvenanceError`] if any signature is invalid, revoked, expired, discontinuous,
    /// or attempts privilege escalation.
    pub async fn verify_delegation_chain(
        &self,
        chain: &[DelegationLink],
        expected_leaf: Option<&str>,
        required_scope: Option<&str>,
        current_time_ns: i64,
    ) -> Result<ProvenanceVerification, ProvenanceError> {
        if chain.is_empty() {
            return Err(ProvenanceError::InvalidDelegation(
                "delegation chain must not be empty".to_owned(),
            ));
        }

        let keys = self.keys.read().await;
        let mut prev_delegate: Option<&str> = None;
        let mut prev_scopes: Option<&[String]> = None;

        for link in chain {
            if let Some(expected_issuer) = prev_delegate
                && link.issuer != expected_issuer
            {
                return Err(ProvenanceError::BrokenChain {
                    expected: expected_issuer.to_owned(),
                    actual: link.issuer.clone(),
                });
            }

            if link.expires_at_ns > 0 && current_time_ns >= link.expires_at_ns {
                return Err(ProvenanceError::ExpiredDelegation {
                    issuer: link.issuer.clone(),
                    delegate: link.delegate.clone(),
                });
            }

            // Strict scope attenuation: every delegated scope must be covered by parent scopes.
            if let Some(parent_scopes) = prev_scopes {
                for scope in &link.scopes {
                    if !scope_covered_by_parent(scope, parent_scopes) {
                        return Err(ProvenanceError::PrivilegeEscalation {
                            issuer: link.issuer.clone(),
                            delegate: link.delegate.clone(),
                            scope: scope.clone(),
                        });
                    }
                }
            }

            let vk = lookup_active_key(&keys, &link.issuer)?;
            let sig = decode_signature(&link.signature_b64)?;
            let msg = canonical_delegation_bytes(
                &link.issuer,
                &link.delegate,
                &link.scopes,
                link.expires_at_ns,
            );
            vk.verify(&msg, &sig)
                .map_err(|_| ProvenanceError::InvalidSignature(link.issuer.clone()))?;

            prev_delegate = Some(link.delegate.as_str());
            prev_scopes = Some(link.scopes.as_slice());
        }

        let leaf = &chain[chain.len() - 1];
        if let Some(expected) = expected_leaf
            && leaf.delegate != expected
        {
            return Err(ProvenanceError::BrokenChain {
                expected: expected.to_owned(),
                actual: leaf.delegate.clone(),
            });
        }

        if let Some(req_scope) = required_scope
            && !scope_covered_by_parent(req_scope, &leaf.scopes)
        {
            return Err(ProvenanceError::InsufficientScope {
                signer: leaf.delegate.clone(),
                required_scope: req_scope.to_owned(),
            });
        }

        Ok(ProvenanceVerification {
            verified: true,
            signer: Some(leaf.delegate.clone()),
            root_principal: Some(chain[0].issuer.clone()),
            effective_scopes: leaf.scopes.clone(),
            delegation_depth: chain.len(),
        })
    }

    /// Verifies cryptographic provenance and optional delegation chain on a `CloudEventEnvelope`.
    ///
    /// Stamps `x-chaski-provenance-verified` (and `x-chaski-effective-scopes` if delegated) on
    /// `env.headers` when verified.
    ///
    /// # Errors
    /// Returns a [`ProvenanceError`] if verification fails or if `require_signed` is enabled
    /// and the event is unsigned.
    pub async fn verify_event(
        &self,
        namespace: &str,
        stream: &str,
        env: &mut CloudEventEnvelope,
        current_time_ns: i64,
    ) -> Result<ProvenanceVerification, ProvenanceError> {
        let signer = env.headers.get(SIGNER_HEADER).cloned();
        let signature = env.headers.get(SIGNATURE_HEADER).cloned();
        let delegation_raw = env.headers.get(DELEGATION_CHAIN_HEADER).cloned();

        let (Some(signer_id), Some(sig_b64)) = (signer, signature) else {
            if self.is_require_signed() {
                return Err(ProvenanceError::MissingSignature);
            }
            return Ok(ProvenanceVerification {
                verified: false,
                signer: None,
                root_principal: None,
                effective_scopes: Vec::new(),
                delegation_depth: 0,
            });
        };

        // 1. Verify Ed25519 event signature
        {
            let keys = self.keys.read().await;
            let vk = lookup_active_key(&keys, &signer_id)?;
            let sig = decode_signature(&sig_b64)?;
            let msg = canonical_event_signing_bytes(
                namespace,
                stream,
                &env.event_type,
                &env.partition_key,
                &env.payload,
            );
            vk.verify(&msg, &sig)
                .map_err(|_| ProvenanceError::InvalidSignature(signer_id.clone()))?;
        }

        // 2. If a delegation chain is attached, verify chain continuity, signatures, expiration,
        //    strict scope attenuation, and that the leaf delegate holds the event_type scope.
        let verification = if let Some(chain_json) = delegation_raw {
            let chain: Vec<DelegationLink> = serde_json::from_str(&chain_json)
                .map_err(|e| ProvenanceError::InvalidDelegation(e.to_string()))?;
            let required_scope = (!env.event_type.is_empty()).then_some(env.event_type.as_str());
            self.verify_delegation_chain(&chain, Some(&signer_id), required_scope, current_time_ns)
                .await?
        } else {
            ProvenanceVerification {
                verified: true,
                signer: Some(signer_id),
                root_principal: None,
                effective_scopes: Vec::new(),
                delegation_depth: 0,
            }
        };

        env.headers
            .insert(VERIFIED_PROVENANCE_HEADER.to_owned(), "true".to_owned());
        if !verification.effective_scopes.is_empty() {
            env.headers.insert(
                EFFECTIVE_SCOPES_HEADER.to_owned(),
                verification.effective_scopes.join(","),
            );
        }

        Ok(verification)
    }
}

fn lookup_active_key<'a>(
    keys: &'a HashMap<String, (AgentPublicKeyRecord, PublicKey)>,
    agent_id: &str,
) -> Result<&'a PublicKey, ProvenanceError> {
    let Some((rec, vk)) = keys.get(agent_id) else {
        return Err(ProvenanceError::UnknownKey(agent_id.to_owned()));
    };
    if rec.revoked {
        return Err(ProvenanceError::KeyRevoked(agent_id.to_owned()));
    }
    Ok(vk)
}

fn decode_verifying_key(b64: &str) -> Result<PublicKey, ProvenanceError> {
    let raw = B64
        .decode(b64.trim())
        .map_err(|e| ProvenanceError::InvalidEncoding(format!("public_key_b64: {e}")))?;
    PublicKey::from_slice(&raw)
        .map_err(|e| ProvenanceError::InvalidEncoding(format!("invalid Ed25519 public key: {e}")))
}

fn decode_signature(b64: &str) -> Result<Signature, ProvenanceError> {
    let raw = B64
        .decode(b64.trim())
        .map_err(|e| ProvenanceError::InvalidEncoding(format!("signature_b64: {e}")))?;
    Signature::from_slice(&raw)
        .map_err(|e| ProvenanceError::InvalidEncoding(format!("invalid Ed25519 signature: {e}")))
}

/// Returns `true` if `child_scope` is covered by at least one `parent_scopes` pattern,
/// while disallowing widening wildcards (e.g. a non-wildcard parent cannot grant `*`).
fn scope_covered_by_parent(child_scope: &str, parent_scopes: &[String]) -> bool {
    parent_scopes.iter().any(|parent| {
        if parent == "*" {
            return true;
        }
        if child_scope == "*" {
            return false;
        }
        if let Some(child_prefix) = child_scope.strip_suffix('*') {
            if let Some(parent_prefix) = parent.strip_suffix('*') {
                return child_prefix.starts_with(parent_prefix);
            }
            return false;
        }
        matches_glob(parent, child_scope)
    })
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn test_key(seed: u8) -> (SecretKey, String) {
        let kp = ed25519_compact::KeyPair::from_seed(ed25519_compact::Seed::new([seed; 32]));
        let pk_b64 = B64.encode(kp.pk.as_ref());
        (kp.sk, pk_b64)
    }

    #[tokio::test]
    async fn verifies_signed_event_and_blocks_tampering() {
        let engine = ProvenanceEngine::new();
        let (sk, pk_b64) = test_key(1);
        engine.register_key("agent:billing", pk_b64).await.unwrap();

        let payload = br#"{"amount":100}"#;
        let sig = sign_event_envelope(&sk, "default", "orders", "order.paid", "ord-1", payload);

        let mut env = CloudEventEnvelope {
            event_type: "order.paid".to_owned(),
            partition_key: "ord-1".to_owned(),
            payload: payload.to_vec().into(),
            ..Default::default()
        };
        env.headers
            .insert(SIGNER_HEADER.to_owned(), "agent:billing".to_owned());
        env.headers.insert(SIGNATURE_HEADER.to_owned(), sig);

        let res = engine
            .verify_event("default", "orders", &mut env, 1_000)
            .await
            .unwrap();
        assert!(res.verified);
        assert_eq!(
            env.headers
                .get(VERIFIED_PROVENANCE_HEADER)
                .map(String::as_str),
            Some("true")
        );

        // Tamper payload -> must fail
        env.payload = br#"{"amount":999999}"#.to_vec().into();
        assert!(matches!(
            engine
                .verify_event("default", "orders", &mut env, 1_000)
                .await,
            Err(ProvenanceError::InvalidSignature(_))
        ));
    }

    #[tokio::test]
    async fn delegation_chain_enforces_attenuation_and_blocks_confused_deputy() {
        let engine = ProvenanceEngine::new();
        let (sk_root, pk_root) = test_key(10);
        let (sk_a, pk_a) = test_key(20);
        let (sk_b, pk_b) = test_key(30);
        engine
            .register_key("principal:alice", pk_root)
            .await
            .unwrap();
        engine.register_key("agent:planner", pk_a).await.unwrap();
        engine.register_key("agent:worker", pk_b).await.unwrap();

        // Valid attenuated chain: alice (orders.*) -> planner (orders.read, orders.create) -> worker (orders.read)
        let l1 = sign_delegation_link(
            &sk_root,
            "principal:alice",
            "agent:planner",
            vec!["orders.*".to_owned()],
            10_000,
        );
        let l2 = sign_delegation_link(
            &sk_a,
            "agent:planner",
            "agent:worker",
            vec!["orders.read".to_owned()],
            9_000,
        );

        let ok = engine
            .verify_delegation_chain(
                &[l1.clone(), l2],
                Some("agent:worker"),
                Some("orders.read"),
                5_000,
            )
            .await
            .unwrap();
        assert_eq!(ok.root_principal.as_deref(), Some("principal:alice"));
        assert_eq!(ok.delegation_depth, 2);

        // Confused deputy attempt: planner tries to escalate to admin.delete
        let bad_l2 = sign_delegation_link(
            &sk_a,
            "agent:planner",
            "agent:worker",
            vec!["admin.delete".to_owned()],
            9_000,
        );
        assert!(matches!(
            engine
                .verify_delegation_chain(
                    &[l1, bad_l2],
                    Some("agent:worker"),
                    Some("admin.delete"),
                    5_000
                )
                .await,
            Err(ProvenanceError::PrivilegeEscalation { .. })
        ));

        // Verify unused key silence
        let _ = sk_b;
    }
}
