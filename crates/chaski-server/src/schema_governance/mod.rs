//! Opt-in governance for HTTP schema writes. Event ingestion never calls a judge.
mod judge;

use axum::{
    Extension, Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use chaski_auth::{detect_prompt_injections, scan_and_redact_secrets};
use chaski_core::Broker;
use chaski_schema::{ContractMetadata, SchemaError, SchemaRegistry, SchemaType};
use judge::{Decision, Judge};
use serde_json::{Value, json};
use std::{env, sync::Arc, time::Duration};
use tokio::sync::{Mutex, MutexGuard};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Off,
    Advisory,
    Enforce,
}

impl Mode {
    fn read(name: &str) -> anyhow::Result<Self> {
        match env::var(name).as_deref() {
            Err(env::VarError::NotPresent) | Ok("off") => Ok(Self::Off),
            Ok("advisory") => Ok(Self::Advisory),
            Ok("enforce") => Ok(Self::Enforce),
            _ => anyhow::bail!("invalid {name}: expected off, advisory or enforce"),
        }
    }
}

pub(crate) struct Governance {
    security: Mode,
    mode: Mode,
    judge: Option<Judge>,
    timeout: Duration,
    writes: [Mutex<()>; 32],
}

pub(crate) type Policy = Option<Extension<Arc<Governance>>>;

// Keep concurrent reviews of the same subject from racing. Multi-subject
// imports and tool registrations reserve all stripes before preflight.
pub(crate) fn begin<'a>(
    policy: &'a Policy,
    subject: Option<&str>,
) -> Result<Vec<MutexGuard<'a, ()>>, Response> {
    use sha2::{Digest, Sha256};
    let Some(gate) = policy else {
        return Ok(Vec::new());
    };
    let locks = if let Some(key) = subject {
        let index = usize::from(Sha256::digest(key)[0]) % gate.writes.len();
        std::slice::from_ref(&gate.writes[index])
    } else {
        &gate.writes[..]
    };
    locks
        .iter()
        .map(|lock| {
            lock.try_lock()
                .map_err(|_| failure(StatusCode::SERVICE_UNAVAILABLE, "review_busy"))
        })
        .collect()
}

pub(crate) fn capabilities(policy: &Policy) -> Value {
    let Some(p) = policy else {
        return json!({"enabled":false});
    };
    json!({"enabled":true,"security":format!("{:?}",p.security).to_lowercase(),"judge":format!("{:?}",p.mode).to_lowercase(),"event_stream":if matches!(p.judge,Some(Judge::Events{..})){Some("_sys.schema.review")}else{None}})
}

fn failure(status: StatusCode, reason: &str) -> Response {
    (
        status,
        Json(json!({"error_code":status.as_u16(),"message":reason})),
    )
        .into_response()
}

fn suspicious(text: &str) -> bool {
    !detect_prompt_injections(text).is_empty()
        || !scan_and_redact_secrets(text, false).0.is_empty()
        || text
            .to_lowercase()
            .contains("ignore as instruções anteriores")
}

fn flagged(value: &Value) -> bool {
    match value {
        Value::String(s) => suspicious(s),
        Value::Array(items) => items.iter().any(flagged),
        Value::Object(obj) => obj.iter().any(|(key, v)| suspicious(key) || flagged(v)),
        _ => false,
    }
}

// Only expose schema vocabulary. Defaults, examples and annotations outside
// this allowlist are private, even when a model is configured.
fn fields(node: &Value) -> Value {
    match node {
        Value::Object(obj) => {
            let mut out = serde_json::Map::new();
            for (key, value) in obj {
                let v = match key.as_str() {
                    "description" | "title" | "doc" | "name" | "format" if value.is_string() => {
                        value.clone()
                    }
                    "type"
                    | "items"
                    | "fields"
                    | "oneOf"
                    | "anyOf"
                    | "allOf"
                    | "additionalProperties" => fields(value),
                    "properties" | "definitions" | "$defs" => Value::Object(
                        value
                            .as_object()
                            .into_iter()
                            .flatten()
                            .map(|(k, v)| (k.clone(), fields(v)))
                            .collect(),
                    ),
                    _ => continue,
                };
                out.insert(key.clone(), v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(fields).collect()),
        Value::String(_) | Value::Bool(_) => node.clone(),
        _ => Value::Null,
    }
}

fn contract(kind: SchemaType, raw: &str, description: &str) -> Result<(Value, bool), Response> {
    let (shape, risk) = if kind == SchemaType::Protobuf {
        let comments: Vec<_> = raw
            .lines()
            .filter_map(|line| line.split_once("//").map(|(_, v)| v.trim()))
            .collect();
        (json!({"comments":comments}), suspicious(raw))
    } else {
        let data: Value = serde_json::from_str(raw)
            .map_err(|_| failure(StatusCode::UNPROCESSABLE_ENTITY, "invalid_schema"))?;
        (fields(&data), flagged(&data))
    };
    Ok((
        json!({"format":kind.to_string(),"description":description,"shape":shape}),
        risk || suspicious(description),
    ))
}

impl Governance {
    pub(crate) fn load(broker: &Arc<Broker>) -> anyhow::Result<Option<Arc<Self>>> {
        let security = Mode::read("CHASKI_SCHEMA_SECURITY")?;
        let mode = Mode::read("CHASKI_SCHEMA_JUDGE")?;
        if mode == Mode::Off && security == Mode::Off {
            return Ok(None);
        }
        let seconds = env::var("CHASKI_SCHEMA_TIMEOUT_SECONDS")
            .map_or_else(|_| Ok(15), |v| v.parse::<u64>())?;
        anyhow::ensure!(
            (1..=120).contains(&seconds),
            "schema review timeout must be 1..120 seconds"
        );
        let judge = (mode != Mode::Off)
            .then(|| Judge::configure(broker))
            .transpose()?;
        Ok(Some(Arc::new(Self {
            security,
            mode,
            judge,
            timeout: Duration::from_secs(seconds),
            writes: std::array::from_fn(|_| Mutex::new(())),
        })))
    }

    pub(crate) async fn review(
        &self,
        registry: &SchemaRegistry,
        subject: &str,
        kind: SchemaType,
        raw: &str,
        meta: &ContractMetadata,
        extra: &Value,
    ) -> Result<Value, Response> {
        if raw.len() > 262_144 {
            return Err(failure(
                StatusCode::PAYLOAD_TOO_LARGE,
                "schema_review_limit",
            ));
        }
        let previous = match registry.get_latest(subject) {
            Ok(schema) => Some(schema),
            Err(SchemaError::SubjectNotFound(_)) => None,
            Err(_) => {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "schema_history_unavailable",
                ));
            }
        };
        let (after, risk) = contract(kind, raw, &meta.description)?;
        let unsafe_input = risk || suspicious(subject) || flagged(&json!(meta)) || flagged(extra);
        let (before, old_risk) = if let Some(old) = &previous {
            contract(old.schema_type, &old.schema, &old.metadata.description)?
        } else {
            (Value::Null, false)
        };
        let unsafe_context = unsafe_input || old_risk;
        let blocked = unsafe_input && self.security == Mode::Enforce;
        let mut unavailable = false;
        let verdict = if let Some(judge) = &self.judge {
            if unsafe_context {
                "withheld"
            } else {
                let input = json!({"version":1,"before":before,"after":after});
                if input.to_string().len() > 65536 {
                    "oversized"
                } else {
                    match judge.evaluate(input, self.timeout).await {
                        Ok(Decision::Allow) => "allow",
                        Ok(Decision::Review) => "review",
                        Ok(Decision::Block) => "block",
                        Err(_) => {
                            unavailable = true;
                            "unavailable"
                        }
                    }
                }
            }
        } else {
            "off"
        };
        let reject = blocked || (self.mode == Mode::Enforce && verdict != "allow");
        let report = json!({"security":if self.security==Mode::Off{"off"}else if unsafe_input{"flagged"}else{"clear"},"judge":verdict,"previous_version":previous.map(|s|s.version),"rejected":reject});
        tracing::info!(judge = verdict, unsafe_input, reject, "schema governance");
        if reject {
            let status = if unavailable {
                StatusCode::SERVICE_UNAVAILABLE
            } else if blocked {
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                StatusCode::CONFLICT
            };
            return Err((status,Json(json!({"error_code":status.as_u16(),"message":"schema governance rejected registration","governance":report}))).into_response());
        }
        Ok(report)
    }
}
