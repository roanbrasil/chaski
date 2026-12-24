//! Authentication (API keys, HS256 JWT, mTLS/SPIFFE identities) and verified sender stamping.

use std::collections::HashMap;
use std::sync::Arc;

use chaski_core::now_ns;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::error::{AuthError, AuthResult};
use crate::replicated::Edit;
use crate::store::SecurityStore;

pub(crate) const STORE_KEY_API_KEYS: &str = "auth.api_keys";
/// Length of the key IDs issued by 0.9.0. Current ones have 32 characters.
const OLD_KEY_ID_LEN: usize = 12;
const OLD_KDF_ROUNDS: usize = 10_000;

/// Category of an authenticated Chaski principal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalKind {
    /// Autonomous AI agent.
    Agent,
    /// Human operator / HITL approver.
    Human,
    /// Backend microservice or gateway.
    Service,
    /// Cluster administrator.
    Admin,
}

/// Verified caller identity attached to every authenticated request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Principal {
    /// Canonical subject (e.g. `"agent:invoice-bot"`, `"human:alice"`, `"spiffe://..."`).
    pub subject: String,
    /// Principal category.
    pub kind: PrincipalKind,
    /// Permitted namespaces (`["*"]` grants access to all namespaces).
    pub namespaces: Vec<String>,
    /// Assigned RBAC roles (e.g. `"publisher"`, `"approver"`, `"admin"`).
    pub roles: Vec<String>,
    /// Authentication mechanism (`"api_key"`, `"jwt"`, `"mtls"`, `"anonymous"`).
    pub auth_method: String,
}

impl Principal {
    /// Anonymous fallback principal (used only when `enforce_mode == false`).
    #[must_use]
    pub fn anonymous() -> Self {
        Self {
            subject: "anonymous".to_owned(),
            kind: PrincipalKind::Service,
            namespaces: vec!["*".to_owned()],
            roles: vec!["admin".to_owned()],
            auth_method: "anonymous".to_owned(),
        }
    }

    /// Returns `true` if this principal is permitted to operate in `namespace`.
    #[must_use]
    pub fn allows_namespace(&self, namespace: &str) -> bool {
        self.namespaces
            .iter()
            .any(|ns| ns == "*" || ns == namespace)
    }

    /// Returns `true` if this principal administers every namespace.
    #[must_use]
    pub fn is_global_admin(&self) -> bool {
        self.has_role("admin") && self.allows_namespace("*")
    }

    /// Returns `true` if this principal has `role` (or `"admin"`).
    #[must_use]
    pub fn has_role(&self, role: &str) -> bool {
        self.kind == PrincipalKind::Admin || self.roles.iter().any(|r| r == role || r == "admin")
    }
}

/// Headers only the broker may set. A client that sends them is claiming an identity it has not
/// proven, so every ingress path removes them before stamping its own.
pub const BROKER_IDENTITY_HEADERS: [&str; 4] = [
    "x-chaski-auth-method",
    "x-chaski-verified-sender",
    crate::provenance::VERIFIED_PROVENANCE_HEADER,
    crate::provenance::EFFECTIVE_SCOPES_HEADER,
];

/// Removes broker-owned identity headers supplied by a client.
pub fn strip_forged_identity(envelope: &mut CloudEventEnvelope) {
    envelope.headers.retain(|name, _| {
        !BROKER_IDENTITY_HEADERS
            .iter()
            .any(|owned| name.eq_ignore_ascii_case(owned))
    });
}

/// Stamps the broker-verified `sender` onto a [`CloudEventEnvelope`] so agents cannot spoof it.
pub fn stamp_verified_sender(envelope: &mut CloudEventEnvelope, principal: &Principal) {
    envelope.sender.clone_from(&principal.subject);
    envelope.headers.insert(
        "x-chaski-auth-method".to_owned(),
        principal.auth_method.clone(),
    );
    envelope.headers.insert(
        "x-chaski-verified-sender".to_owned(),
        principal.subject.clone(),
    );
}

/// Metadata for a stored API key (never contains plaintext secret).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    /// Public key identifier (part before `.`).
    pub key_id: String,
    /// Principal bound to this key.
    pub principal: Principal,
    /// Creation timestamp (ns).
    pub created_at_ns: i64,
    /// Optional expiration timestamp (ns, `0` = never expires).
    pub expires_at_ns: i64,
    /// Whether this key has been revoked.
    pub revoked: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredKey {
    record: ApiKeyRecord,
    salt: String,
    derived_hash: [u8; 32],
}

/// Thread-safe API key store. Only salted SHA-256 digests of 256-bit random secrets are kept,
/// in memory and, when opened with a [`SecurityStore`], on disk.
#[derive(Debug, Default)]
pub struct ApiKeyStore {
    keys: RwLock<HashMap<String, StoredKey>>,
    /// Held during a change. Readers are not blocked while a cluster agrees on it.
    changing: Mutex<()>,
    store: Option<Arc<SecurityStore>>,
}

impl ApiKeyStore {
    /// Creates an empty in-memory [`ApiKeyStore`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Restores every issued and revoked key from `store`.
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the catalog cannot be read.
    pub fn with_store(store: Arc<SecurityStore>) -> AuthResult<Self> {
        let keys = store
            .load(STORE_KEY_API_KEYS)
            .map_err(AuthError::Storage)?
            .unwrap_or_default();
        Ok(Self {
            keys: RwLock::new(keys),
            changing: Mutex::new(()),
            store: Some(store),
        })
    }

    /// Loads the saved keys again.
    pub(crate) async fn reload(&self) -> Result<(), String> {
        if let Some(keys) = self
            .store
            .as_ref()
            .map_or(Ok(None), |store| store.load(STORE_KEY_API_KEYS))?
        {
            *self.keys.write().await = keys;
        }
        Ok(())
    }

    async fn begin(&self) -> AuthResult<Edit<'_>> {
        Edit::begin(self.store.as_ref(), STORE_KEY_API_KEYS)
            .await
            .map_err(AuthError::Storage)
    }

    async fn save(&self, edit: Edit<'_>, keys: HashMap<String, StoredKey>) -> AuthResult<()> {
        if !edit.save(&keys).await.map_err(AuthError::Storage)? {
            *self.keys.write().await = keys;
        }
        Ok(())
    }

    /// Issues a new API key (`chk_ak_<id>.<secret>`) for `principal`.
    /// Returns `(plaintext_token, ApiKeyRecord)`. The plaintext token is only returned once.
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the key cannot be persisted. No key is issued then.
    pub async fn create_key(
        &self,
        mut principal: Principal,
        expires_at_ns: i64,
    ) -> AuthResult<(String, ApiKeyRecord)> {
        "api_key".clone_into(&mut principal.auth_method);
        let key_id = Uuid::now_v7().simple().to_string();
        let secret = random_token();
        let salt = random_token();
        let derived_hash = derive_key_hash(&salt, &secret);
        let record = ApiKeyRecord {
            key_id: key_id.clone(),
            principal,
            created_at_ns: now_ns(),
            expires_at_ns,
            revoked: false,
        };
        let token = format!("chk_ak_{key_id}.{secret}");
        let _changing = self.changing.lock().await;
        let edit = self.begin().await?;
        let mut next = self.keys.read().await.clone();
        next.insert(
            key_id,
            StoredKey {
                record: record.clone(),
                salt,
                derived_hash,
            },
        );
        self.save(edit, next).await?;
        Ok((token, record))
    }

    /// Verifies a `chk_ak_<id>.<secret>` token and returns the bound [`Principal`].
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidCredential`] or [`AuthError::Expired`].
    pub async fn verify_key(&self, token: &str) -> AuthResult<Principal> {
        self.verify_record(token).await.map(|r| r.principal)
    }

    /// Verifies a token and returns its full metadata record.
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidCredential`] or [`AuthError::Expired`].
    pub async fn verify_record(&self, token: &str) -> AuthResult<ApiKeyRecord> {
        let stripped = token
            .strip_prefix("chk_ak_")
            .ok_or_else(|| AuthError::InvalidCredential("invalid API key prefix".to_owned()))?;
        let (key_id, secret) = stripped
            .split_once('.')
            .ok_or_else(|| AuthError::InvalidCredential("malformed API key".to_owned()))?;

        let stored = self.keys.read().await.get(key_id).cloned();
        // One message for "unknown" and "wrong secret": key IDs are not an oracle.
        let stored = match stored {
            Some(s) if constant_time_eq(&derive_key_hash(&s.salt, secret), &s.derived_hash) => s,
            Some(s) if self.accept_old_hash(key_id, secret, &s).await => s,
            _ => {
                return Err(AuthError::InvalidCredential("invalid API key".to_owned()));
            }
        };
        if stored.record.revoked {
            return Err(AuthError::InvalidCredential(format!(
                "API key '{key_id}' has been revoked"
            )));
        }
        if stored.record.expires_at_ns > 0 && now_ns() >= stored.record.expires_at_ns {
            return Err(AuthError::Expired(format!("API key '{key_id}' expired")));
        }
        Ok(stored.record)
    }

    /// Checks a key issued by 0.9.0, which hashed in many rounds. The current hash replaces the old
    /// one in memory, so only the first call pays for them, and the next saved change keeps it.
    async fn accept_old_hash(&self, key_id: &str, secret: &str, stored: &StoredKey) -> bool {
        if key_id.len() != OLD_KEY_ID_LEN
            || !constant_time_eq(&derive_old_hash(&stored.salt, secret), &stored.derived_hash)
        {
            return false;
        }
        if let Some(key) = self.keys.write().await.get_mut(key_id)
            && key.derived_hash == stored.derived_hash
        {
            key.derived_hash = derive_key_hash(&stored.salt, secret);
        }
        true
    }

    /// Whether `key_id` still exists, is not revoked and has not expired.
    pub async fn is_active(&self, key_id: &str) -> bool {
        self.keys
            .read()
            .await
            .get(key_id)
            .is_some_and(|s| is_live(&s.record))
    }

    /// Revokes an API key by `key_id`. Returns `true` if found.
    ///
    /// # Errors
    /// Returns [`AuthError::Storage`] if the revocation cannot be persisted.
    pub async fn revoke_key(&self, key_id: &str) -> AuthResult<bool> {
        let _changing = self.changing.lock().await;
        let edit = self.begin().await?;
        let mut next = self.keys.read().await.clone();
        let Some(entry) = next.get_mut(key_id) else {
            return Ok(false);
        };
        entry.record.revoked = true;
        self.save(edit, next).await?;
        Ok(true)
    }

    /// Lists all API key metadata records (secrets are never stored or returned).
    pub async fn list_keys(&self) -> Vec<ApiKeyRecord> {
        let guard = self.keys.read().await;
        let mut out: Vec<ApiKeyRecord> = guard.values().map(|s| s.record.clone()).collect();
        out.sort_by_key(|r| std::cmp::Reverse(r.created_at_ns));
        out
    }
}

/// Whether a key record can still authenticate.
#[must_use]
pub fn is_live(record: &ApiKeyRecord) -> bool {
    !record.revoked && (record.expires_at_ns <= 0 || now_ns() < record.expires_at_ns)
}

fn random_token() -> String {
    b64url_encode(&crate::privacy::random_key())
}

/// JWT claims payload supported by [`JwtVerifier`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtClaims {
    /// Subject (e.g. `"human:alice"` or `"agent:triage"`).
    pub sub: String,
    /// Optional issuer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iss: Option<String>,
    /// Optional principal kind (defaults to `Service`).
    #[serde(default = "default_kind")]
    pub kind: PrincipalKind,
    /// Permitted namespaces.
    #[serde(default = "default_namespaces")]
    pub namespaces: Vec<String>,
    /// RBAC roles.
    #[serde(default)]
    pub roles: Vec<String>,
    /// Expiration time (Unix seconds). Tokens without a future expiration are rejected.
    pub exp: u64,
}

const fn default_kind() -> PrincipalKind {
    PrincipalKind::Service
}

fn default_namespaces() -> Vec<String> {
    vec!["default".to_owned()]
}

/// Pure-Rust HS256 JWT mint & verification engine (RFC 7519).
#[derive(Debug, Clone)]
pub struct JwtVerifier {
    secret: Vec<u8>,
    expected_issuer: Option<String>,
}

impl JwtVerifier {
    /// Creates a verifier with an HS256 signing secret and optional expected `iss`.
    #[must_use]
    pub fn new(secret: Vec<u8>, expected_issuer: Option<String>) -> Self {
        Self {
            secret,
            expected_issuer,
        }
    }

    /// Mints a signed HS256 JWT token for `claims`.
    ///
    /// # Errors
    /// Returns [`AuthError::Json`] if serialization fails.
    pub fn mint(&self, claims: &JwtClaims) -> AuthResult<String> {
        let header_b64 = b64url_encode(br#"{"alg":"HS256","typ":"JWT"}"#);
        let claims_json = serde_json::to_vec(claims)?;
        let payload_b64 = b64url_encode(&claims_json);
        let signing_input = format!("{header_b64}.{payload_b64}");
        let sig = hmac_sha256(&self.secret, signing_input.as_bytes());
        let sig_b64 = b64url_encode(&sig);
        Ok(format!("{signing_input}.{sig_b64}"))
    }

    /// Verifies an HS256 JWT token and extracts the authenticated [`Principal`].
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidCredential`] or [`AuthError::Expired`].
    pub fn verify(&self, token: &str) -> AuthResult<Principal> {
        self.verify_until(token).map(|(principal, _)| principal)
    }

    /// Verifies a token and also returns its expiration (Unix seconds).
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidCredential`] or [`AuthError::Expired`].
    pub fn verify_until(&self, token: &str) -> AuthResult<(Principal, u64)> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err(AuthError::InvalidCredential(
                "JWT must have 3 dot-separated segments".to_owned(),
            ));
        }

        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let expected_sig = hmac_sha256(&self.secret, signing_input.as_bytes());
        let actual_sig = b64url_decode(parts[2]).ok_or_else(|| {
            AuthError::InvalidCredential("invalid JWT signature encoding".to_owned())
        })?;
        if actual_sig.len() != 32 || !constant_time_eq(&actual_sig, &expected_sig) {
            return Err(AuthError::InvalidCredential(
                "JWT signature verification failed".to_owned(),
            ));
        }

        let header: serde_json::Value = b64url_decode(parts[0])
            .and_then(|raw| serde_json::from_slice(&raw).ok())
            .ok_or_else(|| AuthError::InvalidCredential("invalid JWT header".to_owned()))?;
        if header.get("alg").and_then(serde_json::Value::as_str) != Some("HS256") {
            return Err(AuthError::InvalidCredential(
                "JWT algorithm must be HS256".to_owned(),
            ));
        }

        let payload_bytes = b64url_decode(parts[1]).ok_or_else(|| {
            AuthError::InvalidCredential("invalid JWT payload encoding".to_owned())
        })?;
        let claims: JwtClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|e| AuthError::InvalidCredential(format!("invalid JWT claims: {e}")))?;

        let now_secs = u64::try_from(now_ns() / 1_000_000_000).unwrap_or(0);
        if now_secs >= claims.exp {
            return Err(AuthError::Expired(format!(
                "JWT for '{}' expired",
                claims.sub
            )));
        }
        if let Some(expected_iss) = &self.expected_issuer
            && claims.iss.as_deref() != Some(expected_iss.as_str())
        {
            return Err(AuthError::InvalidCredential(format!(
                "JWT issuer mismatch (expected '{expected_iss}')"
            )));
        }

        let principal = Principal {
            subject: claims.sub,
            kind: claims.kind,
            namespaces: claims.namespaces,
            roles: claims.roles,
            auth_method: "jwt".to_owned(),
        };
        Ok((principal, claims.exp))
    }
}

/// Extracts a [`Principal`] from an mTLS client certificate subject or SPIFFE URI SAN.
///
/// Examples:
/// - `spiffe://cluster.local/ns/prod/sa/invoice-agent` -> `subject = spiffe://...`, `namespace = "prod"`, `kind = Agent`
/// - `CN=human:alice,OU=approvers,O=default` -> `subject = "human:alice"`, `kind = Human`, `roles = ["approver"]`
#[must_use]
pub fn principal_from_mtls_subject(raw_subject: &str) -> Option<Principal> {
    let trimmed = raw_subject.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Some(rest) = trimmed.strip_prefix("spiffe://") {
        // Parse `spiffe://<trust-domain>/ns/<namespace>/sa/<service-account>`
        let segments: Vec<&str> = rest.split('/').collect();
        let mut namespace = "default".to_owned();
        if let Some(ns_idx) = segments.iter().position(|&s| s == "ns")
            && let Some(&ns_val) = segments.get(ns_idx + 1)
            && !ns_val.is_empty()
        {
            ns_val.clone_into(&mut namespace);
        }
        return Some(Principal {
            subject: trimmed.to_owned(),
            kind: PrincipalKind::Agent,
            namespaces: vec![namespace],
            roles: vec!["agent".to_owned()],
            auth_method: "mtls".to_owned(),
        });
    }

    let mut cn = None;
    let mut roles = Vec::new();
    let mut namespace = "default".to_owned();
    for part in trimmed.split(',') {
        let kv = part.trim();
        if let Some(val) = kv.strip_prefix("CN=") {
            cn = Some(val.trim().to_owned());
        } else if let Some(val) = kv.strip_prefix("OU=") {
            roles.push(val.trim().to_owned());
        } else if let Some(val) = kv.strip_prefix("O=") {
            val.trim().clone_into(&mut namespace);
        }
    }

    let subject = cn.unwrap_or_else(|| trimmed.to_owned());
    let kind = if subject.starts_with("human:") {
        PrincipalKind::Human
    } else if subject.starts_with("admin:") {
        PrincipalKind::Admin
    } else if subject.starts_with("agent:") {
        PrincipalKind::Agent
    } else {
        PrincipalKind::Service
    };

    Some(Principal {
        subject,
        kind,
        namespaces: vec![namespace],
        roles,
        auth_method: "mtls".to_owned(),
    })
}

/// Secrets are 256-bit random values, so a single salted digest already resists brute force and
/// keeps per-request verification cheap.
fn derive_key_hash(salt: &str, secret: &str) -> [u8; 32] {
    let mut state = Sha256::new();
    state.update(salt.as_bytes());
    state.update(b":");
    state.update(secret.as_bytes());
    state.finalize().into()
}

fn derive_old_hash(salt: &str, secret: &str) -> [u8; 32] {
    let mut digest = derive_key_hash(salt, secret);
    for _ in 1..OLD_KDF_ROUNDS {
        let mut state = Sha256::new();
        state.update(digest);
        state.update(salt.as_bytes());
        digest = state.finalize().into();
    }
    digest
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub(crate) fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k_block = [0u8; BLOCK];
    if key.len() > BLOCK {
        let hashed = Sha256::digest(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut i_pad = [0x36u8; BLOCK];
    let mut o_pad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        i_pad[i] ^= k_block[i];
        o_pad[i] ^= k_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(i_pad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(o_pad);
    outer.update(inner_hash);
    outer.finalize().into()
}

const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn b64url_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(B64_TABLE[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_TABLE[((n >> 6) & 0x3f) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(B64_TABLE[(n & 0x3f) as usize] as char);
        }
    }
    out
}

fn b64url_decode(input: &str) -> Option<Vec<u8>> {
    let mut vals = Vec::with_capacity(input.len());
    for b in input.bytes() {
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            b'=' => continue,
            _ => return None,
        };
        vals.push(v);
    }
    let mut out = Vec::with_capacity(vals.len() * 3 / 4);
    for chunk in vals.chunks(4) {
        if chunk.len() < 2 {
            return None;
        }
        let n0 = chunk[0];
        let n1 = chunk[1];
        out.push((n0 << 2) | (n1 >> 4));
        if chunk.len() > 2 {
            let n2 = chunk[2];
            out.push(((n1 & 0x0f) << 4) | (n2 >> 2));
            if chunk.len() > 3 {
                let n3 = chunk[3];
                out.push(((n2 & 0x03) << 6) | n3);
            }
        }
    }
    Some(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod old_key_tests {
    use super::*;

    #[tokio::test]
    async fn a_key_issued_by_0_9_0_still_works() {
        let keys = ApiKeyStore::new();
        let (token, record) = keys.create_key(Principal::anonymous(), 0).await.unwrap();
        let (_, secret) = token.split_once('.').unwrap();
        let mut old = keys.keys.write().await.remove(&record.key_id).unwrap();
        old.derived_hash = derive_old_hash(&old.salt, secret);
        // The old rounds count only for the short IDs of that version.
        for (id, accepted) in [("0123456789ab", true), (record.key_id.as_str(), false)] {
            keys.keys.write().await.insert(id.to_owned(), old.clone());
            let good = format!("chk_ak_{id}.{secret}");
            assert!(keys.verify_key(&format!("{good}x")).await.is_err());
            assert_eq!(keys.verify_key(&good).await.is_ok(), accepted);
            assert_eq!(keys.verify_key(&good).await.is_ok(), accepted);
        }
        let current = derive_key_hash(&old.salt, secret);
        assert_eq!(keys.keys.read().await["0123456789ab"].derived_hash, current);
        assert!(keys.revoke_key("0123456789ab").await.unwrap());
        let revoked = format!("chk_ak_0123456789ab.{secret}");
        assert!(keys.verify_key(&revoked).await.is_err());
    }
}
