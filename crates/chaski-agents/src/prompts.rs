//! Versioned Agent Prompt Registry with Aliases, SHA-256 Pinning & Template Rendering (`#143`).
//!
//! Stores immutable prompt versions, supports instant alias promotion/rollback
//! (e.g. `production`, `canary`, `staging`), resolves prompts by version number,
//! alias, `latest`, or `sha256:<hex>` digest, renders `{{var}}` templates, and
//! emits audit events to `_sys.prompts`. A version or alias is saved before it is acknowledged.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use chaski_core::{Broker, BrokerResult, Durable, Registry, normalize_namespace, now_ns};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::{AgentError, AgentResult};
use crate::saved;

/// System stream recording prompt version publications and alias promotions.
pub const PROMPTS_STREAM: &str = "_sys.prompts";

/// Request payload to publish a new immutable prompt version.
#[derive(Debug, Clone, Deserialize)]
pub struct RegisterPromptRequest {
    /// Tenant namespace (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Logical prompt identifier (e.g. `"support.triage"`).
    pub name: String,
    /// Template body containing optional `{{variable}}` placeholders.
    pub template: String,
    /// Optional target model hint (e.g. `"gpt-4o-mini"`).
    #[serde(default)]
    pub model_hint: Option<String>,
    /// Optional alias to immediately point to this new version (e.g. `"staging"`).
    #[serde(default)]
    pub alias: Option<String>,
    /// Optional free-form metadata (author, commit, eval score, etc.).
    #[serde(default)]
    pub metadata: Value,
}

/// Immutable version of a registered agent prompt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromptVersion {
    /// Tenant namespace.
    pub namespace: String,
    /// Logical prompt name.
    pub name: String,
    /// Monotonically increasing version number (`1`, `2`, ...).
    pub version: u32,
    /// Prompt template body.
    pub template: String,
    /// Sorted unique `{{variable}}` placeholders discovered in `template`.
    pub variables: Vec<String>,
    /// Hex-encoded SHA-256 digest of `template` for immutable pinning.
    pub sha256: String,
    /// Optional model hint.
    pub model_hint: Option<String>,
    /// Arbitrary metadata attached at registration time.
    pub metadata: Value,
    /// Creation timestamp (nanoseconds since epoch).
    pub created_at_ns: i64,
}

/// Summary view of a prompt family including its aliases and latest version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromptSummary {
    /// Tenant namespace.
    pub namespace: String,
    /// Logical prompt name.
    pub name: String,
    /// Latest published version number.
    pub latest_version: u32,
    /// Total immutable versions stored.
    pub versions_count: usize,
    /// Mutable aliases mapped to immutable version numbers (e.g. `"production" -> 2`).
    pub aliases: HashMap<String, u32>,
}

/// Output of rendering a resolved prompt template.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenderedPrompt {
    /// Tenant namespace.
    pub namespace: String,
    /// Logical prompt name.
    pub name: String,
    /// Resolved version number.
    pub version: u32,
    /// SHA-256 digest of the underlying template.
    pub sha256: String,
    /// Optional model hint from the resolved version.
    pub model_hint: Option<String>,
    /// Fully rendered prompt string.
    pub rendered: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PromptEntry {
    namespace: String,
    name: String,
    versions: Vec<PromptVersion>,
    aliases: HashMap<String, u32>,
}

impl PromptEntry {
    fn summary(&self) -> PromptSummary {
        PromptSummary {
            namespace: self.namespace.clone(),
            name: self.name.clone(),
            latest_version: self.versions.last().map_or(0, |v| v.version),
            versions_count: self.versions.len(),
            aliases: self.aliases.clone(),
        }
    }
}

/// Where a prompt is saved. No two pairs of names share a key.
fn key(namespace: &str, name: &str) -> String {
    json!([namespace, name]).to_string()
}

/// Thread-safe Versioned Agent Prompt Registry.
#[derive(Debug)]
pub struct PromptRegistry {
    broker: Arc<Broker>,
    prompts: Registry<PromptEntry>,
}

impl PromptRegistry {
    /// Creates a new [`PromptRegistry`] backed by the durable [`Broker`].
    #[must_use]
    pub fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            prompts: Registry::default(),
        }
    }

    /// Restores the prompts saved in `durable` and keeps them up to date.
    ///
    /// # Errors
    /// Returns [`chaski_core::BrokerError::ControlPlane`] if saved prompts cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.prompts = Registry::open(durable)?;
        Ok(self)
    }

    /// Publishes a new immutable prompt version, computing its SHA-256 digest and
    /// extracting `{{variable}}` placeholders.
    ///
    /// # Errors
    /// Returns [`AgentError::InvalidArgument`] if `name` or `template` is empty, and
    /// [`AgentError::Broker`] if the version cannot be saved.
    pub async fn register(&self, req: RegisterPromptRequest) -> AgentResult<PromptVersion> {
        let name = req.name.trim().to_owned();
        if name.is_empty() {
            return Err(AgentError::InvalidArgument(
                "prompt name must not be empty".to_owned(),
            ));
        }
        if req.template.is_empty() {
            return Err(AgentError::InvalidArgument(
                "prompt template must not be empty".to_owned(),
            ));
        }

        let ns = normalize_namespace(&req.namespace);
        let variables = extract_template_variables(&req.template);
        let sha256 = sha256_hex(req.template.as_bytes());
        let now = now_ns();

        let record = saved::change(&self.prompts, |prompts| {
            let entry = prompts
                .entry(key(&ns, &name))
                .or_insert_with(|| PromptEntry {
                    namespace: ns.clone(),
                    name: name.clone(),
                    ..PromptEntry::default()
                });
            let next_version = entry
                .versions
                .last()
                .map_or(1, |v| v.version.saturating_add(1));
            let record = PromptVersion {
                namespace: ns.clone(),
                name: name.clone(),
                version: next_version,
                template: req.template,
                variables,
                sha256: sha256.clone(),
                model_hint: req.model_hint,
                metadata: req.metadata,
                created_at_ns: now,
            };
            entry.versions.push(record.clone());
            if let Some(alias) = req
                .alias
                .as_deref()
                .map(str::trim)
                .filter(|a| !a.is_empty())
            {
                entry.aliases.insert(alias.to_owned(), next_version);
            }
            Ok(record)
        })
        .await?;

        self.emit_event(
            &ns,
            &name,
            "prompt.published",
            json!({
                "version": record.version,
                "sha256": record.sha256,
                "alias": req.alias,
            }),
        )
        .await;

        Ok(record)
    }

    /// Lists all prompts in `namespace`, sorted by name.
    #[must_use]
    pub fn list(&self, namespace: &str) -> Vec<PromptSummary> {
        let ns = normalize_namespace(namespace);
        let mut out: Vec<PromptSummary> = self.prompts.read(|prompts| {
            let here = prompts.values().filter(|entry| entry.namespace == ns);
            here.map(PromptEntry::summary).collect()
        });
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// Resolves a prompt by `reference`:
    /// - `""` or `"latest"` -> latest version
    /// - `"sha256:<hex-or-prefix>"` -> version matching SHA-256 digest
    /// - numeric string (`"1"`, `"2"`, ...) -> exact version number
    /// - any other string -> mutable alias (e.g. `"production"`, `"canary"`)
    ///
    /// # Errors
    /// Returns [`AgentError::NotFound`] if the prompt, version, alias, or digest is not found.
    pub fn resolve(
        &self,
        namespace: &str,
        name: &str,
        reference: &str,
    ) -> AgentResult<PromptVersion> {
        let ns = normalize_namespace(namespace);
        let entry = self
            .prompts
            .get(&key(&ns, name))
            .ok_or_else(|| AgentError::NotFound(format!("prompt '{name}'")))?;

        let r = reference.trim();
        if r.is_empty() || r == "latest" {
            return entry
                .versions
                .last()
                .cloned()
                .ok_or_else(|| AgentError::NotFound(format!("prompt '{name}' has no versions")));
        }

        if let Some(digest_prefix) = r.strip_prefix("sha256:") {
            let prefix = digest_prefix.trim().to_ascii_lowercase();
            if prefix.is_empty() {
                return Err(AgentError::InvalidArgument(
                    "empty sha256 digest reference".to_owned(),
                ));
            }
            return entry
                .versions
                .iter()
                .find(|v| v.sha256.starts_with(&prefix))
                .cloned()
                .ok_or_else(|| {
                    AgentError::NotFound(format!("prompt '{name}' digest 'sha256:{prefix}'"))
                });
        }

        if let Ok(ver) = r.parse::<u32>() {
            return entry
                .versions
                .iter()
                .find(|v| v.version == ver)
                .cloned()
                .ok_or_else(|| AgentError::NotFound(format!("prompt '{name}' version {ver}")));
        }

        let target_ver = entry
            .aliases
            .get(r)
            .copied()
            .ok_or_else(|| AgentError::NotFound(format!("prompt '{name}' alias '{r}'")))?;

        entry
            .versions
            .iter()
            .find(|v| v.version == target_ver)
            .cloned()
            .ok_or_else(|| AgentError::NotFound(format!("prompt '{name}' version {target_ver}")))
    }

    /// Points `alias` (e.g. `"production"`) to an existing immutable `version` number.
    ///
    /// # Errors
    /// Returns [`AgentError::NotFound`] or [`AgentError::InvalidArgument`] if invalid, and
    /// [`AgentError::Broker`] if the alias cannot be saved.
    pub async fn set_alias(
        &self,
        namespace: &str,
        name: &str,
        alias: &str,
        version: u32,
    ) -> AgentResult<PromptSummary> {
        let alias = alias.trim();
        if alias.is_empty() || alias == "latest" || alias.starts_with("sha256:") {
            return Err(AgentError::InvalidArgument(format!(
                "invalid alias name '{alias}'"
            )));
        }

        let ns = normalize_namespace(namespace);
        let summary = saved::change(&self.prompts, |prompts| {
            let entry = prompts
                .get_mut(&key(&ns, name))
                .ok_or_else(|| AgentError::NotFound(format!("prompt '{name}'")))?;

            if !entry.versions.iter().any(|v| v.version == version) {
                return Err(AgentError::NotFound(format!(
                    "prompt '{name}' version {version}"
                )));
            }

            entry.aliases.insert(alias.to_owned(), version);
            Ok(entry.summary())
        })
        .await?;

        self.emit_event(
            &ns,
            name,
            "prompt.alias.updated",
            json!({ "alias": alias, "version": version }),
        )
        .await;

        Ok(summary)
    }

    /// Resolves a prompt and renders all `{{variable}}` placeholders.
    ///
    /// When `strict == true`, returns [`AgentError::InvalidArgument`] if any declared
    /// variable is missing from `variables`.
    ///
    /// # Errors
    /// Returns [`AgentError::NotFound`] if the prompt/reference does not exist, or
    /// [`AgentError::InvalidArgument`] if `strict` mode detects missing variables.
    pub fn render(
        &self,
        namespace: &str,
        name: &str,
        reference: &str,
        variables: &HashMap<String, String>,
        strict: bool,
    ) -> AgentResult<RenderedPrompt> {
        let prompt = self.resolve(namespace, name, reference)?;
        let rendered = render_template(&prompt.template, &prompt.variables, variables, strict)?;
        Ok(RenderedPrompt {
            namespace: prompt.namespace,
            name: prompt.name,
            version: prompt.version,
            sha256: prompt.sha256,
            model_hint: prompt.model_hint,
            rendered,
        })
    }

    async fn emit_event(
        &self,
        namespace: &str,
        prompt_name: &str,
        event_type: &str,
        details: Value,
    ) {
        if self
            .broker
            .get_stream(namespace, PROMPTS_STREAM)
            .await
            .is_err()
        {
            let mut cfg = StreamConfig::new(namespace, PROMPTS_STREAM);
            cfg.schemaless = true;
            let _ = self.broker.create_stream(cfg);
        }

        let payload = serde_json::to_vec(&json!({
            "prompt": prompt_name,
            "details": details,
        }))
        .unwrap_or_default();

        let env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://prompt-registry".to_owned(),
            event_type: event_type.to_owned(),
            datacontenttype: "application/json".to_owned(),
            partition_key: prompt_name.to_owned(),
            payload: payload.into(),
            time_ns: now_ns(),
            ..Default::default()
        };

        let _ = self.broker.publish(namespace, PROMPTS_STREAM, env).await;
    }
}

/// Extracts sorted, deduplicated `{{var}}` variable names from a prompt template.
#[must_use]
pub fn extract_template_variables(template: &str) -> Vec<String> {
    let mut vars = Vec::new();
    let mut rest = template;
    while let Some(open) = rest.find("{{") {
        let after_open = &rest[open + 2..];
        let Some(close) = after_open.find("}}") else {
            break;
        };
        let raw_var = after_open[..close].trim();
        if !raw_var.is_empty()
            && raw_var
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        {
            let var_name = raw_var.to_owned();
            if !vars.contains(&var_name) {
                vars.push(var_name);
            }
        }
        rest = &after_open[close + 2..];
    }
    vars.sort();
    vars
}

/// Renders `{{var}}` placeholders in `template` using `values`.
///
/// # Errors
/// Returns [`AgentError::InvalidArgument`] when `strict == true` and any variable is missing.
pub fn render_template<S: std::hash::BuildHasher>(
    template: &str,
    declared_vars: &[String],
    values: &HashMap<String, String, S>,
    strict: bool,
) -> AgentResult<String> {
    if strict {
        let missing: Vec<&str> = declared_vars
            .iter()
            .filter(|v| !values.contains_key(v.as_str()))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            return Err(AgentError::InvalidArgument(format!(
                "missing required prompt variables: {missing:?}"
            )));
        }
    }

    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find("{{") {
        out.push_str(&rest[..open]);
        let after_open = &rest[open + 2..];
        let Some(close) = after_open.find("}}") else {
            out.push_str(&rest[open..]);
            return Ok(out);
        };
        let var_name = after_open[..close].trim();
        if let Some(val) = values.get(var_name) {
            out.push_str(val);
        } else {
            out.push_str("{{");
            out.push_str(&after_open[..close]);
            out.push_str("}}");
        }
        rest = &after_open[close + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn versioned_prompts_aliases_sha256_pinning_and_rendering() {
        let dir = tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
        let broker = Broker::open(dir.path()).unwrap_or_else(|e| panic!("open: {e}"));
        let reg = PromptRegistry::new(broker);

        let v1 = reg
            .register(RegisterPromptRequest {
                namespace: "default".to_owned(),
                name: "support.triage".to_owned(),
                template: "Classify ticket {{ticket_id}} from {{customer}}: {{body}}".to_owned(),
                model_hint: Some("gpt-4o-mini".to_owned()),
                alias: Some("production".to_owned()),
                metadata: json!({ "author": "alice" }),
            })
            .await
            .unwrap_or_else(|e| panic!("register v1: {e}"));
        assert_eq!(v1.version, 1);
        assert_eq!(v1.variables, vec!["body", "customer", "ticket_id"]);
        assert_eq!(v1.sha256.len(), 64);

        let v2 = reg
            .register(RegisterPromptRequest {
                namespace: "default".to_owned(),
                name: "support.triage".to_owned(),
                template: "Strictly triage {{ticket_id}} for {{customer}}.".to_owned(),
                model_hint: Some("gpt-4o".to_owned()),
                alias: Some("canary".to_owned()),
                metadata: Value::Null,
            })
            .await
            .unwrap_or_else(|e| panic!("register v2: {e}"));
        assert_eq!(v2.version, 2);

        // Resolve by alias, version, latest, and sha256 prefix
        let prod = reg
            .resolve("default", "support.triage", "production")
            .unwrap_or_else(|e| panic!("resolve prod: {e}"));
        assert_eq!(prod.version, 1);

        let pinned = reg
            .resolve(
                "default",
                "support.triage",
                &format!("sha256:{}", &v2.sha256[..12]),
            )
            .unwrap_or_else(|e| panic!("resolve sha256: {e}"));
        assert_eq!(pinned.version, 2);

        // Promote production -> v2
        let summary = reg
            .set_alias("default", "support.triage", "production", 2)
            .await
            .unwrap_or_else(|e| panic!("promote: {e}"));
        assert_eq!(summary.aliases.get("production"), Some(&2));

        // Strict render fails on missing variable, succeeds when complete
        let mut vars = HashMap::new();
        vars.insert("ticket_id".to_owned(), "T-42".to_owned());
        assert!(
            reg.render("default", "support.triage", "production", &vars, true)
                .is_err()
        );
        vars.insert("customer".to_owned(), "Acme".to_owned());
        let rendered = reg
            .render("default", "support.triage", "production", &vars, true)
            .unwrap_or_else(|e| panic!("render: {e}"));
        assert_eq!(rendered.rendered, "Strictly triage T-42 for Acme.");
        assert_eq!(rendered.version, 2);
    }
}
