//! PII Field-Level Envelope Encryption (`AES-256-GCM`) & Crypto-Shredding (`#150`).
//!
//! Enables LGPD/GDPR Right to Erasure on immutable append-only event logs:
//! - Discovers `pii: true` (or `x-pii: true`) fields from JSON Schema definitions or explicit headers.
//! - Generates per-subject 256-bit Data Encryption Keys (DEKs), wrapped by a 256-bit Master KEK
//!   using `AES-256-GCM`.
//! - Envelope-encrypts only PII fields in-place so non-PII routing/analytics metadata remains readable.
//! - Supports irreversible **Crypto-Shredding** (`DELETE /v1/privacy/subjects/{id}/keys`),
//!   destroying the subject's wrapped DEK so historical log segments become permanently unreadable.

use std::collections::HashMap;
use std::sync::Arc;

use aes_gcm::aead::rand_core::RngCore as _;
use aes_gcm::aead::{Aead, KeyInit, OsRng, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chaski_core::now_ns;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::store::SecurityStore;

const STORE_KEY_KEK: &str = "privacy.kek_b64";
const STORE_KEY_SUBJECTS: &str = "privacy.subjects";

/// Ciphertext envelope marker key embedded in encrypted non-string JSON fields.
pub const ENVELOPE_MARKER: &str = "$chaski_enc";
/// Compact string prefix for encrypted string PII fields (preserves JSON Schema `"type": "string"`).
pub const STRING_ENVELOPE_PREFIX: &str = "chaski:enc:v1|";
/// Ciphertext envelope format version.
pub const ENVELOPE_ALG: &str = "aes-256-gcm-v1";
/// Placeholder substituted on decrypt when a subject's DEK has been crypto-shredded.
pub const SHREDDED_PLACEHOLDER: &str = "[CRYPTO-SHREDDED]";
/// Optional request/envelope header declaring the PII subject ID (defaults to `partition_key`).
pub const PII_SUBJECT_HEADER: &str = "x-chaski-pii-subject";
/// Optional request/envelope header listing comma-separated PII dot-paths (in addition to schema `pii: true`).
pub const PII_FIELDS_HEADER: &str = "x-chaski-pii-fields";
/// Broker-stamped header indicating PII fields were envelope-encrypted.
pub const PII_ENCRYPTED_HEADER: &str = "x-chaski-pii-encrypted";

/// Public metadata for a per-subject wrapped DEK (never exposes raw key material).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubjectKeyStatus {
    /// Data subject identifier (e.g. customer or user ID).
    pub subject_id: String,
    /// Key wrapping algorithm (`"AES-256-GCM"`).
    pub algorithm: String,
    /// Creation timestamp (ns).
    pub created_at_ns: i64,
    /// Whether this subject's DEK has been permanently destroyed (crypto-shredded).
    pub shredded: bool,
    /// Crypto-shredding timestamp (ns), if shredded.
    pub shredded_at_ns: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSubjectDek {
    status: SubjectKeyStatus,
    wrapped_dek: Vec<u8>,
    wrap_nonce: [u8; 12],
}

/// Result of decrypting PII fields in a JSON payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecryptSummary {
    /// Number of encrypted fields successfully decrypted.
    pub decrypted_fields: usize,
    /// Number of encrypted fields replaced with `[CRYPTO-SHREDDED]` due to erased DEKs.
    pub shredded_fields: usize,
}

/// Errors returned by [`PrivacyEngine`].
#[derive(Debug, thiserror::Error)]
pub enum PrivacyError {
    /// Subject ID was empty.
    #[error("privacy subject_id must not be empty")]
    EmptySubject,
    /// Subject was already crypto-shredded and cannot accept new encrypted PII.
    #[error("subject '{0}' has been crypto-shredded; new PII encryption is blocked")]
    SubjectShredded(String),
    /// Cryptographic failure during `AES-256-GCM` encrypt/decrypt.
    #[error("AES-256-GCM cryptographic error: {0}")]
    Crypto(String),
    /// JSON serialization error.
    #[error("JSON serialization error: {0}")]
    Json(String),
}

/// Per-subject `AES-256-GCM` Envelope Encryption & Crypto-Shredding engine.
#[derive(Debug)]
pub struct PrivacyEngine {
    kek: [u8; 32],
    subjects: Arc<RwLock<HashMap<String, StoredSubjectDek>>>,
    store: Option<Arc<SecurityStore>>,
}

impl Default for PrivacyEngine {
    fn default() -> Self {
        Self::from_env_or_random()
    }
}

impl PrivacyEngine {
    /// Loads a 32-byte base64 Master KEK from `CHASKI_MASTER_KEK_B64` if present,
    /// otherwise generates a fresh cryptographically random KEK via OS entropy.
    #[must_use]
    pub fn from_env_or_random() -> Self {
        if let Ok(raw_b64) = std::env::var("CHASKI_MASTER_KEK_B64")
            && let Ok(bytes) = B64.decode(raw_b64.trim())
            && let Ok(kek) = <[u8; 32]>::try_from(bytes)
        {
            return Self::with_kek(kek);
        }
        let mut kek = [0u8; 32];
        OsRng.fill_bytes(&mut kek);
        Self::with_kek(kek)
    }

    /// Creates a durable [`PrivacyEngine`] backed by `store`, returning an error if
    /// `CHASKI_MASTER_KEK_B64` is explicitly set to an invalid value (never silently ignored).
    ///
    /// # Errors
    /// Returns [`PrivacyError::Crypto`] if `CHASKI_MASTER_KEK_B64` is set but invalid,
    /// or if persisting a freshly generated KEK fails.
    pub fn try_with_store(store: Arc<SecurityStore>) -> Result<Self, PrivacyError> {
        let kek = match std::env::var("CHASKI_MASTER_KEK_B64") {
            Ok(raw_b64) if !raw_b64.trim().is_empty() => {
                let bytes = B64.decode(raw_b64.trim()).map_err(|e| {
                    PrivacyError::Crypto(format!("invalid CHASKI_MASTER_KEK_B64 base64: {e}"))
                })?;
                <[u8; 32]>::try_from(bytes).map_err(|_| {
                    PrivacyError::Crypto(
                        "invalid CHASKI_MASTER_KEK_B64: decoded key must be exactly 32 bytes"
                            .to_owned(),
                    )
                })?
            }
            _ => {
                if let Some(saved_b64) = store.get_json::<String>(STORE_KEY_KEK)
                    && let Ok(bytes) = B64.decode(saved_b64.trim())
                    && let Ok(saved_kek) = <[u8; 32]>::try_from(bytes)
                {
                    saved_kek
                } else {
                    let mut fresh = [0u8; 32];
                    OsRng.fill_bytes(&mut fresh);
                    store
                        .put_json(STORE_KEY_KEK, &B64.encode(fresh))
                        .map_err(|e| {
                            PrivacyError::Crypto(format!("failed to persist master KEK: {e}"))
                        })?;
                    fresh
                }
            }
        };
        let subjects = store
            .get_json::<HashMap<String, StoredSubjectDek>>(STORE_KEY_SUBJECTS)
            .unwrap_or_default();
        Ok(Self {
            kek,
            subjects: Arc::new(RwLock::new(subjects)),
            store: Some(store),
        })
    }

    /// Creates a durable [`PrivacyEngine`] backed by `store`.
    ///
    /// Restores the Master KEK (or persists a newly generated one when `CHASKI_MASTER_KEK_B64`
    /// is not set) and all per-subject wrapped DEKs / crypto-shredded tombstones across restarts.
    #[must_use]
    pub fn with_store(store: Arc<SecurityStore>) -> Self {
        let kek = if let Ok(raw_b64) = std::env::var("CHASKI_MASTER_KEK_B64")
            && let Ok(bytes) = B64.decode(raw_b64.trim())
            && let Ok(env_kek) = <[u8; 32]>::try_from(bytes)
        {
            env_kek
        } else if let Some(saved_b64) = store.get_json::<String>(STORE_KEY_KEK)
            && let Ok(bytes) = B64.decode(saved_b64.trim())
            && let Ok(saved_kek) = <[u8; 32]>::try_from(bytes)
        {
            saved_kek
        } else {
            let mut fresh = [0u8; 32];
            OsRng.fill_bytes(&mut fresh);
            let _ = store.put_json(STORE_KEY_KEK, &B64.encode(fresh));
            fresh
        };

        let subjects = store
            .get_json::<HashMap<String, StoredSubjectDek>>(STORE_KEY_SUBJECTS)
            .unwrap_or_default();

        Self {
            kek,
            subjects: Arc::new(RwLock::new(subjects)),
            store: Some(store),
        }
    }

    /// Creates a [`PrivacyEngine`] with an explicit 256-bit Master KEK (useful for tests/KMS).
    #[must_use]
    pub fn with_kek(kek: [u8; 32]) -> Self {
        Self {
            kek,
            subjects: Arc::new(RwLock::new(HashMap::new())),
            store: None,
        }
    }

    /// Lists all tracked subject key statuses.
    pub async fn list_subjects(&self) -> Vec<SubjectKeyStatus> {
        let mut list: Vec<SubjectKeyStatus> = self
            .subjects
            .read()
            .await
            .values()
            .map(|entry| entry.status.clone())
            .collect();
        list.sort_by(|a, b| a.subject_id.cmp(&b.subject_id));
        list
    }

    /// Permanently destroys the wrapped DEK for `subject_id` (LGPD/GDPR Crypto-Shredding).
    ///
    /// Returns the updated [`SubjectKeyStatus`] (idempotent if already shredded or unknown).
    pub async fn shred_subject_key(&self, subject_id: &str) -> SubjectKeyStatus {
        let now = now_ns();
        let (status, snapshot) = {
            let mut guard = self.subjects.write().await;
            let status = if let Some(entry) = guard.get_mut(subject_id) {
                entry.wrapped_dek.fill(0);
                entry.wrapped_dek.clear();
                entry.wrap_nonce = [0u8; 12];
                entry.status.shredded = true;
                entry.status.shredded_at_ns = Some(now);
                entry.status.clone()
            } else {
                let status = SubjectKeyStatus {
                    subject_id: subject_id.to_owned(),
                    algorithm: "AES-256-GCM".to_owned(),
                    created_at_ns: now,
                    shredded: true,
                    shredded_at_ns: Some(now),
                };
                guard.insert(
                    subject_id.to_owned(),
                    StoredSubjectDek {
                        status: status.clone(),
                        wrapped_dek: Vec::new(),
                        wrap_nonce: [0u8; 12],
                    },
                );
                status
            };
            (status, self.store.is_some().then(|| guard.clone()))
        };
        if let (Some(store), Some(snap)) = (&self.store, snapshot)
            && let Err(e) = store.put_json(STORE_KEY_SUBJECTS, &snap)
        {
            tracing::error!(subject_id, error = %e, "failed to persist LGPD crypto-shredding tombstone");
        }
        status
    }

    /// Durable variant of [`Self::shred_subject_key`] that returns an error if the
    /// crypto-shredding tombstone fails to persist to [`SecurityStore`].
    ///
    /// # Errors
    /// Returns [`PrivacyError::Crypto`] if persisting the erasure tombstone fails.
    pub async fn try_shred_subject_key(
        &self,
        subject_id: &str,
    ) -> Result<SubjectKeyStatus, PrivacyError> {
        let now = now_ns();
        let (status, snapshot) = {
            let mut guard = self.subjects.write().await;
            let status = if let Some(entry) = guard.get_mut(subject_id) {
                entry.wrapped_dek.clear();
                entry.wrap_nonce = [0u8; 12];
                entry.status.shredded = true;
                entry.status.shredded_at_ns = Some(now);
                entry.status.clone()
            } else {
                let status = SubjectKeyStatus {
                    subject_id: subject_id.to_owned(),
                    algorithm: "AES-256-GCM".to_owned(),
                    created_at_ns: now,
                    shredded: true,
                    shredded_at_ns: Some(now),
                };
                guard.insert(
                    subject_id.to_owned(),
                    StoredSubjectDek {
                        status: status.clone(),
                        wrapped_dek: Vec::new(),
                        wrap_nonce: [0u8; 12],
                    },
                );
                status
            };
            (status, self.store.is_some().then(|| guard.clone()))
        };
        if let (Some(store), Some(snap)) = (&self.store, snapshot) {
            store
                .put_json(STORE_KEY_SUBJECTS, &snap)
                .map_err(|e| PrivacyError::Crypto(format!("failed to persist erasure: {e}")))?;
        }
        Ok(status)
    }

    /// Envelope-encrypts the specified dot-separated `pii_fields` in `payload` using
    /// `subject_id`'s per-subject `AES-256-GCM` DEK. Returns the number of encrypted fields.
    ///
    /// # Errors
    /// Returns [`PrivacyError`] if `subject_id` is empty, already shredded, or encryption fails.
    pub async fn encrypt_pii_fields(
        &self,
        subject_id: &str,
        payload: &mut Value,
        pii_fields: &[String],
    ) -> Result<usize, PrivacyError> {
        if subject_id.trim().is_empty() {
            return Err(PrivacyError::EmptySubject);
        }
        if pii_fields.is_empty() {
            return Ok(0);
        }

        let dek = self.get_or_create_dek(subject_id).await?;
        let cipher =
            Aes256Gcm::new_from_slice(&dek).map_err(|e| PrivacyError::Crypto(e.to_string()))?;

        let mut encrypted_count = 0usize;
        for field_path in pii_fields {
            if let Some(slot) = get_json_path_mut(payload, field_path) {
                // Avoid double-encrypting an already encrypted envelope
                if slot.get(ENVELOPE_MARKER).is_some()
                    || slot
                        .as_str()
                        .is_some_and(|s| s.starts_with(STRING_ENVELOPE_PREFIX))
                {
                    continue;
                }
                let was_string = slot.is_string();
                let plain_bytes =
                    serde_json::to_vec(slot).map_err(|e| PrivacyError::Json(e.to_string()))?;
                let mut nonce_bytes = [0u8; 12];
                OsRng.fill_bytes(&mut nonce_bytes);
                let aad = format!("{subject_id}|{field_path}");
                let ct = cipher
                    .encrypt(
                        Nonce::from_slice(&nonce_bytes),
                        Payload {
                            msg: &plain_bytes,
                            aad: aad.as_bytes(),
                        },
                    )
                    .map_err(|e| PrivacyError::Crypto(e.to_string()))?;

                let nonce_b64 = B64.encode(nonce_bytes);
                let ct_b64 = B64.encode(ct);
                if was_string {
                    *slot = Value::String(format!(
                        "{STRING_ENVELOPE_PREFIX}{}|{}|{}|{}",
                        B64.encode(subject_id.as_bytes()),
                        B64.encode(field_path.as_bytes()),
                        nonce_b64,
                        ct_b64
                    ));
                } else {
                    *slot = json!({
                        ENVELOPE_MARKER: ENVELOPE_ALG,
                        "subject": subject_id,
                        "field": field_path,
                        "nonce": nonce_b64,
                        "ct": ct_b64,
                    });
                }
                encrypted_count += 1;
            }
        }
        Ok(encrypted_count)
    }

    /// Recursively decrypts any `$chaski_enc` PII envelopes inside `payload`.
    ///
    /// Fields belonging to crypto-shredded subjects are gracefully replaced with
    /// `[CRYPTO-SHREDDED]`.
    pub async fn decrypt_pii_fields(&self, payload: &mut Value) -> DecryptSummary {
        let mut summary = DecryptSummary {
            decrypted_fields: 0,
            shredded_fields: 0,
        };
        self.decrypt_walk(payload, &mut summary).await;
        summary
    }

    async fn decrypt_walk(&self, val: &mut Value, summary: &mut DecryptSummary) {
        if let Some(s) = val.as_str()
            && let Some(rest) = s.strip_prefix(STRING_ENVELOPE_PREFIX)
        {
            let parts: Vec<&str> = rest.split('|').collect();
            if parts.len() == 4
                && let (Ok(subj_raw), Ok(field_raw)) = (B64.decode(parts[0]), B64.decode(parts[1]))
                && let (Ok(subject), Ok(field)) =
                    (String::from_utf8(subj_raw), String::from_utf8(field_raw))
            {
                if let Some(restored) = self
                    .try_decrypt_field(&subject, &field, parts[2], parts[3])
                    .await
                {
                    *val = restored;
                    summary.decrypted_fields += 1;
                } else {
                    *val = Value::String(SHREDDED_PLACEHOLDER.to_owned());
                    summary.shredded_fields += 1;
                }
                return;
            }
        }

        if let Some(obj) = val.as_object()
            && obj.get(ENVELOPE_MARKER).and_then(Value::as_str) == Some(ENVELOPE_ALG)
        {
            let subject = obj
                .get("subject")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let field = obj.get("field").and_then(Value::as_str).unwrap_or_default();
            let nonce_b64 = obj.get("nonce").and_then(Value::as_str).unwrap_or_default();
            let ct_b64 = obj.get("ct").and_then(Value::as_str).unwrap_or_default();

            if let Some(restored) = self
                .try_decrypt_field(subject, field, nonce_b64, ct_b64)
                .await
            {
                *val = restored;
                summary.decrypted_fields += 1;
            } else {
                *val = Value::String(SHREDDED_PLACEHOLDER.to_owned());
                summary.shredded_fields += 1;
            }
            return;
        }

        match val {
            Value::Object(map) => {
                for v in map.values_mut() {
                    Box::pin(self.decrypt_walk(v, summary)).await;
                }
            }
            Value::Array(arr) => {
                for v in arr.iter_mut() {
                    Box::pin(self.decrypt_walk(v, summary)).await;
                }
            }
            _ => {}
        }
    }

    async fn try_decrypt_field(
        &self,
        subject: &str,
        field: &str,
        nonce_b64: &str,
        ct_b64: &str,
    ) -> Option<Value> {
        let dek = self.unwrap_active_dek(subject).await?;
        let nonce_raw = B64.decode(nonce_b64).ok()?;
        if nonce_raw.len() != 12 {
            return None;
        }
        let ct_raw = B64.decode(ct_b64).ok()?;
        let cipher = Aes256Gcm::new_from_slice(&dek).ok()?;
        let aad = format!("{subject}|{field}");
        let plain = cipher
            .decrypt(
                Nonce::from_slice(&nonce_raw),
                Payload {
                    msg: &ct_raw,
                    aad: aad.as_bytes(),
                },
            )
            .ok()?;
        serde_json::from_slice::<Value>(&plain).ok()
    }

    async fn get_or_create_dek(&self, subject_id: &str) -> Result<[u8; 32], PrivacyError> {
        {
            let guard = self.subjects.read().await;
            if let Some(entry) = guard.get(subject_id) {
                if entry.status.shredded {
                    return Err(PrivacyError::SubjectShredded(subject_id.to_owned()));
                }
                return self.unwrap_dek_bytes(subject_id, entry);
            }
        }

        let mut dek = [0u8; 32];
        OsRng.fill_bytes(&mut dek);
        let mut wrap_nonce = [0u8; 12];
        OsRng.fill_bytes(&mut wrap_nonce);

        let kek_cipher = Aes256Gcm::new_from_slice(&self.kek)
            .map_err(|e| PrivacyError::Crypto(e.to_string()))?;
        let wrapped_dek = kek_cipher
            .encrypt(
                Nonce::from_slice(&wrap_nonce),
                Payload {
                    msg: &dek,
                    aad: subject_id.as_bytes(),
                },
            )
            .map_err(|e| PrivacyError::Crypto(e.to_string()))?;

        let now = now_ns();
        let entry = StoredSubjectDek {
            status: SubjectKeyStatus {
                subject_id: subject_id.to_owned(),
                algorithm: "AES-256-GCM".to_owned(),
                created_at_ns: now,
                shredded: false,
                shredded_at_ns: None,
            },
            wrapped_dek,
            wrap_nonce,
        };

        let snapshot = {
            let mut guard = self.subjects.write().await;
            if let Some(existing) = guard.get(subject_id) {
                if existing.status.shredded {
                    return Err(PrivacyError::SubjectShredded(subject_id.to_owned()));
                }
                return self.unwrap_dek_bytes(subject_id, existing);
            }
            guard.insert(subject_id.to_owned(), entry);
            self.store.is_some().then(|| guard.clone())
        };
        if let (Some(store), Some(snap)) = (&self.store, snapshot) {
            let _ = store.put_json(STORE_KEY_SUBJECTS, &snap);
        }
        Ok(dek)
    }

    async fn unwrap_active_dek(&self, subject_id: &str) -> Option<[u8; 32]> {
        let guard = self.subjects.read().await;
        let entry = guard.get(subject_id)?;
        if entry.status.shredded {
            return None;
        }
        self.unwrap_dek_bytes(subject_id, entry).ok()
    }

    fn unwrap_dek_bytes(
        &self,
        subject_id: &str,
        entry: &StoredSubjectDek,
    ) -> Result<[u8; 32], PrivacyError> {
        let kek_cipher = Aes256Gcm::new_from_slice(&self.kek)
            .map_err(|e| PrivacyError::Crypto(e.to_string()))?;
        let plain = kek_cipher
            .decrypt(
                Nonce::from_slice(&entry.wrap_nonce),
                Payload {
                    msg: &entry.wrapped_dek,
                    aad: subject_id.as_bytes(),
                },
            )
            .map_err(|e| PrivacyError::Crypto(e.to_string()))?;
        <[u8; 32]>::try_from(plain)
            .map_err(|_| PrivacyError::Crypto("unwrapped DEK length mismatch".to_owned()))
    }
}

/// Extracts all dot-separated field paths marked with `"pii": true` or `"x-pii": true`
/// from a JSON Schema string.
#[must_use]
pub fn extract_pii_fields_from_json_schema(schema_str: &str) -> Vec<String> {
    let Ok(schema) = serde_json::from_str::<Value>(schema_str) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    collect_pii_paths(&schema, "", &mut out);
    out
}

fn collect_pii_paths(node: &Value, prefix: &str, out: &mut Vec<String>) {
    let Some(props) = node.get("properties").and_then(Value::as_object) else {
        return;
    };
    for (name, prop_schema) in props {
        let path = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        let is_pii = prop_schema
            .get("pii")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || prop_schema
                .get("x-pii")
                .and_then(Value::as_bool)
                .unwrap_or(false);
        if is_pii {
            out.push(path.clone());
        }
        collect_pii_paths(prop_schema, &path, out);
    }
}

fn get_json_path_mut<'a>(root: &'a mut Value, path: &str) -> Option<&'a mut Value> {
    let mut cur = root;
    for part in path.split('.') {
        cur = cur.get_mut(part)?;
    }
    Some(cur)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn envelope_encrypt_decrypt_and_crypto_shred() {
        let engine = PrivacyEngine::with_kek([7u8; 32]);
        let schema = r#"{
            "type": "object",
            "properties": {
                "order_id": { "type": "string" },
                "email": { "type": "string", "pii": true },
                "customer": {
                    "type": "object",
                    "properties": {
                        "cpf": { "type": "string", "x-pii": true }
                    }
                }
            }
        }"#;
        let pii_fields = extract_pii_fields_from_json_schema(schema);
        assert_eq!(pii_fields.len(), 2);

        let mut payload = json!({
            "order_id": "ord-1",
            "email": "alice@example.com",
            "customer": { "cpf": "123.456.789-00" }
        });

        let count = engine
            .encrypt_pii_fields("cust-42", &mut payload, &pii_fields)
            .await
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(payload["order_id"], "ord-1");
        assert!(
            payload["email"]
                .as_str()
                .unwrap()
                .starts_with(STRING_ENVELOPE_PREFIX)
        );
        assert!(
            payload["customer"]["cpf"]
                .as_str()
                .unwrap()
                .starts_with(STRING_ENVELOPE_PREFIX)
        );

        // Decrypt before shredding -> restores original values
        let mut decrypted = payload.clone();
        let rep = engine.decrypt_pii_fields(&mut decrypted).await;
        assert_eq!(rep.decrypted_fields, 2);
        assert_eq!(rep.shredded_fields, 0);
        assert_eq!(decrypted["email"], "alice@example.com");
        assert_eq!(decrypted["customer"]["cpf"], "123.456.789-00");

        // Crypto-shred subject -> decrypt now yields [CRYPTO-SHREDDED]
        let status = engine.shred_subject_key("cust-42").await;
        assert!(status.shredded);

        let mut after_shred = payload.clone();
        let rep2 = engine.decrypt_pii_fields(&mut after_shred).await;
        assert_eq!(rep2.decrypted_fields, 0);
        assert_eq!(rep2.shredded_fields, 2);
        assert_eq!(after_shred["email"], SHREDDED_PLACEHOLDER);
        assert_eq!(after_shred["customer"]["cpf"], SHREDDED_PLACEHOLDER);

        // New encryption for shredded subject is blocked
        let mut new_payload = json!({ "email": "alice@example.com" });
        assert!(matches!(
            engine
                .encrypt_pii_fields("cust-42", &mut new_payload, &["email".to_owned()])
                .await,
            Err(PrivacyError::SubjectShredded(_))
        ));
    }
}
