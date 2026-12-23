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
/// One map with every subject, as written by earlier builds.
const STORE_KEY_ALL_SUBJECTS: &str = "privacy.subjects";
/// Prefix of the keys that hold one subject each.
const STORE_PREFIX_SUBJECT: &str = "privacy.subject/";
/// Longest subject ID that can get an encryption key, in bytes.
pub const MAX_SUBJECT_ID_BYTES: usize = 256;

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
    /// Subject ID was longer than [`MAX_SUBJECT_ID_BYTES`].
    #[error("privacy subject_id must be at most {MAX_SUBJECT_ID_BYTES} bytes")]
    SubjectTooLong,
    /// Subject was already crypto-shredded and cannot accept new encrypted PII.
    #[error("subject '{0}' has been crypto-shredded; new PII encryption is blocked")]
    SubjectShredded(String),
    /// Cryptographic failure during `AES-256-GCM` encrypt/decrypt.
    #[error("AES-256-GCM cryptographic error: {0}")]
    Crypto(String),
    /// JSON serialization error.
    #[error("JSON serialization error: {0}")]
    Json(String),
    /// Key state could not be read or persisted.
    #[error("privacy key storage error: {0}")]
    Storage(String),
    /// No usable Master KEK is configured.
    #[error("{0}")]
    MasterKey(String),
}

/// Per-subject `AES-256-GCM` Envelope Encryption & Crypto-Shredding engine.
#[derive(Debug)]
pub struct PrivacyEngine {
    /// `None` when a protected broker has no operator-supplied Master KEK.
    kek: Option<[u8; 32]>,
    subjects: Arc<RwLock<HashMap<String, StoredSubjectDek>>>,
    store: Option<Arc<SecurityStore>>,
}

impl Default for PrivacyEngine {
    fn default() -> Self {
        Self::from_env_or_random()
    }
}

impl PrivacyEngine {
    /// Loads a 32-byte base64 Master KEK from `CHASKI_MASTER_KEK_B64` or
    /// `CHASKI_MASTER_KEK_FILE`, otherwise generates an ephemeral one. An invalid configured KEK
    /// disables encryption rather than being replaced by a random key.
    #[must_use]
    pub fn from_env_or_random() -> Self {
        let kek = match configured_kek() {
            Ok(Some(kek)) => Some(kek),
            Ok(None) => Some(random_key()),
            Err(err) => {
                tracing::error!(error = %err, "PII encryption is disabled");
                None
            }
        };
        Self {
            kek,
            subjects: Arc::new(RwLock::new(HashMap::new())),
            store: None,
        }
    }

    /// Creates a durable [`PrivacyEngine`] backed by `store`.
    ///
    /// With an operator-supplied KEK, a KEK that an earlier version saved next to the data is
    /// used once to rewrap every subject key and is then deleted. Without one, `protected`
    /// brokers refuse to encrypt instead of saving a new KEK beside the keys it protects, and
    /// development brokers keep a generated KEK in the owner-only database.
    ///
    /// # Errors
    /// Returns [`PrivacyError`] if the configured KEK is malformed, does not open the stored
    /// subject keys, or the state cannot be read.
    pub fn with_store(store: Arc<SecurityStore>, protected: bool) -> Result<Self, PrivacyError> {
        let saved = store
            .load::<String>(STORE_KEY_KEK)
            .map_err(PrivacyError::Storage)?
            .map(|raw| parse_kek(&raw))
            .transpose()?;
        let earlier: Option<HashMap<String, StoredSubjectDek>> = store
            .load(STORE_KEY_ALL_SUBJECTS)
            .map_err(PrivacyError::Storage)?;
        let migrates = earlier.is_some();
        let mut subjects = earlier.unwrap_or_default();
        subjects.extend(
            store
                .load_prefix::<StoredSubjectDek>(STORE_PREFIX_SUBJECT)
                .map_err(PrivacyError::Storage)?,
        );

        let kek = match (configured_kek()?, saved) {
            (Some(kek), Some(old)) => {
                for (subject, entry) in &mut subjects {
                    if !entry.status.shredded {
                        let dek = unwrap_dek(&kek, subject, entry)
                            .or_else(|_| unwrap_dek(&old, subject, entry))?;
                        (entry.wrapped_dek, entry.wrap_nonce) = wrap_dek(&kek, subject, &dek)?;
                    }
                }
                store
                    .put_prefix_and_remove(
                        STORE_PREFIX_SUBJECT,
                        &subjects,
                        &[STORE_KEY_ALL_SUBJECTS, STORE_KEY_KEK],
                    )
                    .map_err(PrivacyError::Storage)?;
                Some(kek)
            }
            (Some(kek), None) => {
                if let Some((subject, entry)) = subjects.iter().find(|(_, e)| !e.status.shredded) {
                    unwrap_dek(&kek, subject, entry).map_err(|_| {
                        PrivacyError::MasterKey(
                            "the configured Master KEK does not open the stored subject keys"
                                .to_owned(),
                        )
                    })?;
                }
                Some(kek)
            }
            (None, Some(old)) => {
                if protected {
                    tracing::warn!(
                        "PII Master KEK is stored next to the data; set CHASKI_MASTER_KEK_FILE to move it out"
                    );
                }
                Some(old)
            }
            (None, None) if subjects.values().any(|e| !e.status.shredded) => {
                return Err(PrivacyError::MasterKey(
                    "stored subject keys need CHASKI_MASTER_KEK_B64 or CHASKI_MASTER_KEK_FILE"
                        .to_owned(),
                ));
            }
            (None, None) if protected => None,
            (None, None) => {
                let fresh = random_key();
                store
                    .put_json(STORE_KEY_KEK, &B64.encode(fresh))
                    .map_err(PrivacyError::Storage)?;
                Some(fresh)
            }
        };

        // Runs after the KEK check. Does nothing if the rewrap above already moved the map.
        if migrates {
            store
                .put_prefix_and_remove(STORE_PREFIX_SUBJECT, &subjects, &[STORE_KEY_ALL_SUBJECTS])
                .map_err(PrivacyError::Storage)?;
        }

        Ok(Self {
            kek,
            subjects: Arc::new(RwLock::new(subjects)),
            store: Some(store),
        })
    }

    /// Creates a [`PrivacyEngine`] with an explicit 256-bit Master KEK (useful for tests/KMS).
    #[must_use]
    pub fn with_kek(kek: [u8; 32]) -> Self {
        Self {
            kek: Some(kek),
            subjects: Arc::new(RwLock::new(HashMap::new())),
            store: None,
        }
    }

    fn save(&self, subject_id: &str, entry: &StoredSubjectDek) -> Result<(), PrivacyError> {
        self.store.as_ref().map_or(Ok(()), |store| {
            store
                .put_json(&format!("{STORE_PREFIX_SUBJECT}{subject_id}"), entry)
                .map_err(PrivacyError::Storage)
        })
    }

    fn master_key(&self) -> Result<&[u8; 32], PrivacyError> {
        self.kek.as_ref().ok_or_else(|| {
            PrivacyError::MasterKey(
                "PII encryption needs CHASKI_MASTER_KEK_B64 or CHASKI_MASTER_KEK_FILE".to_owned(),
            )
        })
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
    ///
    /// # Errors
    /// Returns [`PrivacyError::Storage`] if the erasure did not reach disk. The key is then kept
    /// so the caller can retry instead of reporting an erasure that a restart would undo.
    pub async fn shred_subject_key(
        &self,
        subject_id: &str,
    ) -> Result<SubjectKeyStatus, PrivacyError> {
        let now = now_ns();
        let mut guard = self.subjects.write().await;
        // Subjects from earlier versions may be longer and must stay erasable.
        if subject_id.len() > MAX_SUBJECT_ID_BYTES && !guard.contains_key(subject_id) {
            return Err(PrivacyError::SubjectTooLong);
        }
        let created_at_ns = guard
            .get(subject_id)
            .map_or(now, |entry| entry.status.created_at_ns);
        let status = SubjectKeyStatus {
            subject_id: subject_id.to_owned(),
            algorithm: "AES-256-GCM".to_owned(),
            created_at_ns,
            shredded: true,
            shredded_at_ns: Some(now),
        };
        let entry = StoredSubjectDek {
            status: status.clone(),
            wrapped_dek: Vec::new(),
            wrap_nonce: [0u8; 12],
        };
        self.save(subject_id, &entry)?;
        guard.insert(subject_id.to_owned(), entry);
        drop(guard);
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

        // Any publisher can name a subject, and each one costs memory and disk.
        if subject_id.len() > MAX_SUBJECT_ID_BYTES {
            return Err(PrivacyError::SubjectTooLong);
        }
        let dek = random_key();
        let (wrapped_dek, wrap_nonce) = wrap_dek(self.master_key()?, subject_id, &dek)?;
        let entry = StoredSubjectDek {
            status: SubjectKeyStatus {
                subject_id: subject_id.to_owned(),
                algorithm: "AES-256-GCM".to_owned(),
                created_at_ns: now_ns(),
                shredded: false,
                shredded_at_ns: None,
            },
            wrapped_dek,
            wrap_nonce,
        };

        let mut guard = self.subjects.write().await;
        if let Some(existing) = guard.get(subject_id) {
            if existing.status.shredded {
                return Err(PrivacyError::SubjectShredded(subject_id.to_owned()));
            }
            return self.unwrap_dek_bytes(subject_id, existing);
        }
        // Persist before use: data encrypted under a key that never reached disk is lost.
        self.save(subject_id, &entry)?;
        guard.insert(subject_id.to_owned(), entry);
        drop(guard);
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
        unwrap_dek(self.master_key()?, subject_id, entry)
    }
}

fn random_key() -> [u8; 32] {
    let mut key = [0u8; 32];
    OsRng.fill_bytes(&mut key);
    key
}

fn parse_kek(raw: &str) -> Result<[u8; 32], PrivacyError> {
    B64.decode(raw.trim())
        .ok()
        .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        .ok_or_else(|| {
            PrivacyError::MasterKey("Master KEK must be 32 bytes encoded as base64".to_owned())
        })
}

/// Reads the operator-supplied KEK. Setting both sources, or a malformed one, is an error.
pub(crate) fn configured_kek() -> Result<Option<[u8; 32]>, PrivacyError> {
    let direct = std::env::var_os("CHASKI_MASTER_KEK_B64");
    let file = std::env::var_os("CHASKI_MASTER_KEK_FILE");
    let raw = match (direct, file) {
        (None, None) => return Ok(None),
        (Some(value), None) => value.to_string_lossy().into_owned(),
        (None, Some(path)) => std::fs::read_to_string(&path).map_err(|err| {
            PrivacyError::MasterKey(format!("cannot read CHASKI_MASTER_KEK_FILE: {err}"))
        })?,
        (Some(_), Some(_)) => {
            return Err(PrivacyError::MasterKey(
                "set only one of CHASKI_MASTER_KEK_B64 and CHASKI_MASTER_KEK_FILE".to_owned(),
            ));
        }
    };
    parse_kek(&raw).map(Some)
}

fn wrap_dek(
    kek: &[u8; 32],
    subject_id: &str,
    dek: &[u8; 32],
) -> Result<(Vec<u8>, [u8; 12]), PrivacyError> {
    let mut nonce = [0u8; 12];
    OsRng.fill_bytes(&mut nonce);
    let wrapped = Aes256Gcm::new_from_slice(kek)
        .map_err(|e| PrivacyError::Crypto(e.to_string()))?
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: dek,
                aad: subject_id.as_bytes(),
            },
        )
        .map_err(|e| PrivacyError::Crypto(e.to_string()))?;
    Ok((wrapped, nonce))
}

fn unwrap_dek(
    kek: &[u8; 32],
    subject_id: &str,
    entry: &StoredSubjectDek,
) -> Result<[u8; 32], PrivacyError> {
    let plain = Aes256Gcm::new_from_slice(kek)
        .map_err(|e| PrivacyError::Crypto(e.to_string()))?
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
    async fn subject_keys_are_stored_one_by_one_and_the_old_map_is_migrated() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(SecurityStore::open(&dir.path().join("security.redb")).unwrap());
        let kek = [7u8; 32];
        let dek = random_key();
        let (wrapped_dek, wrap_nonce) = wrap_dek(&kek, "old", &dek).unwrap();
        let entry = |shredded| StoredSubjectDek {
            status: SubjectKeyStatus {
                subject_id: "old".to_owned(),
                algorithm: "AES-256-GCM".to_owned(),
                created_at_ns: 1,
                shredded,
                shredded_at_ns: None,
            },
            wrapped_dek: wrapped_dek.clone(),
            wrap_nonce,
        };
        let map = HashMap::from([
            ("old".to_owned(), entry(false)),
            ("erased".to_owned(), entry(true)),
        ]);
        store.put_json(STORE_KEY_ALL_SUBJECTS, &map).unwrap();
        store.put_json(STORE_KEY_KEK, &B64.encode(kek)).unwrap();

        let engine = PrivacyEngine::with_store(Arc::clone(&store), false).unwrap();
        assert_eq!(engine.get_or_create_dek("old").await.unwrap(), dek);
        let new = engine.get_or_create_dek("new").await.unwrap();
        engine.shred_subject_key("old").await.unwrap();
        assert!(matches!(
            engine.get_or_create_dek(&"x".repeat(257)).await,
            Err(PrivacyError::SubjectTooLong)
        ));
        drop(engine);

        assert!(
            !store
                .keys()
                .unwrap()
                .contains(&"privacy.subjects".to_owned())
        );
        let engine = PrivacyEngine::with_store(store, false).unwrap();
        assert_eq!(engine.get_or_create_dek("new").await.unwrap(), new);
        for erased in ["old", "erased"] {
            assert!(matches!(
                engine.get_or_create_dek(erased).await,
                Err(PrivacyError::SubjectShredded(_))
            ));
        }
        assert_eq!(engine.list_subjects().await.len(), 3);
    }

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
        let status = engine.shred_subject_key("cust-42").await.unwrap();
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
