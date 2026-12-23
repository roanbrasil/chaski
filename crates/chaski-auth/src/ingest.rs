//! The single admission path for events that enter the broker from outside.
//!
//! HTTP, gRPC, MCP, outbox, webhook ingest and feedback all call
//! [`SecurityManager::admit_event`], so a control added here cannot be avoided by switching
//! protocol.

use chaski_core::normalize_namespace;
use chaski_proto::v1::CloudEventEnvelope;
use serde_json::Value;
use thiserror::Error;

use crate::error::AuthError;
use crate::identity::{Principal, stamp_verified_sender, strip_forged_identity};
use crate::manager::SecurityManager;
use crate::privacy::{PII_ENCRYPTED_HEADER, PII_FIELDS_HEADER, PII_SUBJECT_HEADER, PrivacyError};
use crate::rbac::{Action, AuthzRequest};

/// Header set when the guardrail rewrote a secret out of the payload.
const SECRETS_REDACTED_HEADER: &str = "x-chaski-secrets-redacted";

/// Why an event was not admitted.
#[derive(Debug, Error)]
pub enum IngestError {
    /// The caller may not publish this event type here.
    #[error("{0}")]
    Denied(#[from] AuthError),
    /// A data-plane guardrail blocked the payload.
    #[error("{0}")]
    Guardrail(String),
    /// The signature or delegation chain was rejected.
    #[error("{0}")]
    Provenance(String),
    /// The data subject was erased.
    #[error("{0}")]
    Erased(String),
    /// Declared PII could not be protected, so the event was not stored.
    #[error("{0}")]
    Unprotected(String),
}

impl SecurityManager {
    /// Authorizes `principal`, then applies guardrails, sender stamping, provenance checks and
    /// PII encryption to `env` in place.
    ///
    /// `audit_allowed` also records successful authorizations; denials are always recorded.
    ///
    /// # Errors
    /// Returns [`IngestError`] if any control rejects the event. Nothing may be published then.
    pub async fn admit_event(
        &self,
        principal: &Principal,
        namespace: &str,
        stream: &str,
        env: &mut CloudEventEnvelope,
        audit_allowed: bool,
    ) -> Result<(), IngestError> {
        // The broker stores a blank namespace as "default", so it is evaluated as "default" too.
        let namespace = &normalize_namespace(namespace);
        let req = AuthzRequest {
            action: Action::Publish,
            namespace,
            stream,
            event_type: &env.event_type,
        };
        if audit_allowed {
            self.authorize(principal, &req).await?;
        } else {
            self.authorize_quietly(principal, &req).await?;
        }

        strip_forged_identity(env);
        let scan = self
            .inspect_event_payload(stream, &env.payload)
            .await
            .map_err(|violation| IngestError::Guardrail(violation.to_string()))?;
        if scan.redacted {
            env.payload = scan.payload.into();
            env.headers
                .insert(SECRETS_REDACTED_HEADER.to_owned(), "true".to_owned());
        }

        if principal.auth_method != "anonymous" {
            stamp_verified_sender(env, principal);
        }
        self.verify_event_provenance(namespace, stream, env)
            .await
            .map_err(|err| IngestError::Provenance(err.to_string()))?;
        self.protect_pii(namespace, stream, env).await
    }

    async fn protect_pii(
        &self,
        namespace: &str,
        stream: &str,
        env: &mut CloudEventEnvelope,
    ) -> Result<(), IngestError> {
        let mut fields = self.schema_pii_fields(namespace, stream);
        if let Some(extra) = env.headers.get(PII_FIELDS_HEADER) {
            for field in extra.split(',').map(str::trim).filter(|f| !f.is_empty()) {
                if !fields.iter().any(|known| known == field) {
                    fields.push(field.to_owned());
                }
            }
        }
        if fields.is_empty() {
            return Ok(());
        }
        let Ok(mut payload) = serde_json::from_slice::<Value>(&env.payload) else {
            return Err(IngestError::Unprotected(
                "this stream declares PII fields, which requires a JSON payload".to_owned(),
            ));
        };
        if !fields.iter().any(|f| has_json_path(&payload, f)) {
            return Ok(());
        }
        let subject = env
            .headers
            .get(PII_SUBJECT_HEADER)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&env.partition_key)
            .clone();
        if subject.trim().is_empty() {
            return Err(IngestError::Unprotected(format!(
                "PII fields need a data subject: set '{PII_SUBJECT_HEADER}' or a partition key"
            )));
        }
        let encrypted = self
            .privacy()
            .encrypt_pii_fields(&subject, &mut payload, &fields)
            .await
            .map_err(|err| match err {
                PrivacyError::SubjectShredded(_) => IngestError::Erased(err.to_string()),
                other => IngestError::Unprotected(other.to_string()),
            })?;
        if encrypted > 0 {
            env.payload = serde_json::to_vec(&payload)
                .map_err(|err| IngestError::Unprotected(err.to_string()))?
                .into();
            env.headers
                .insert(PII_ENCRYPTED_HEADER.to_owned(), "true".to_owned());
            env.headers.insert(PII_SUBJECT_HEADER.to_owned(), subject);
        }
        Ok(())
    }
}

fn has_json_path(root: &Value, path: &str) -> bool {
    path.split('.')
        .try_fold(root, |node, key| node.get(key))
        .is_some()
}
