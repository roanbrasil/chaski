//! Security, AuthN/AuthZ, Live Policy-as-Events, and Tamper-Evident Audit Admin API (`/admin/v1/auth/*`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use chaski_auth::{
    AclRule, Action, AuthError, AuthzRequest, DataPlaneGuardrailPolicy, DelegationLink,
    EgressPolicy, Principal, PrincipalKind, ProvenanceError, SecurityManager,
    ToolEvaluationRequest, ToolSandboxPolicy,
};
use chaski_core::now_ns;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::boundary::{Caller, auth_error_response};

#[derive(Clone)]
struct AuthState {
    security: Arc<SecurityManager>,
}

/// Present on every request that crossed the boundary.
type RequestCaller = Option<Extension<Caller>>;

fn actor(caller: Option<&Extension<Caller>>, claimed: &str) -> String {
    caller.map_or_else(|| claimed.to_owned(), |c| c.actor(claimed))
}

/// The change was not applied because it could not be made durable.
fn storage_failure(err: &impl ToString) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": err.to_string() })),
    )
        .into_response()
}

/// Builds the `/admin/v1/auth/*` Axum router.
pub fn build_auth_router(security: Arc<SecurityManager>) -> Router {
    let state = AuthState { security };

    Router::new()
        .route("/admin/v1/auth/keys", get(list_keys).post(create_key))
        .route("/admin/v1/auth/keys/{id}", delete(revoke_key))
        .route(
            "/admin/v1/auth/policies",
            get(list_policies).post(upsert_policy),
        )
        .route("/admin/v1/auth/policies/{id}", delete(delete_policy))
        .route("/admin/v1/auth/audit", get(read_audit))
        .route("/admin/v1/auth/audit/verify", get(verify_audit))
        .route("/admin/v1/auth/enforce", post(set_enforce))
        .route("/admin/v1/auth/check", post(check_authz))
        .route("/admin/v1/auth/audit/stats", get(get_audit_stats))
        .route(
            "/admin/v1/auth/audit/policy",
            get(get_audit_policy).put(set_audit_policy),
        )
        .route(
            "/admin/v1/auth/egress",
            get(get_egress_policy).put(update_egress_policy),
        )
        .route("/admin/v1/auth/egress/check", post(check_egress_url))
        .route(
            "/admin/v1/auth/guardrails",
            get(get_guardrail_policy).put(update_guardrail_policy),
        )
        .route("/admin/v1/auth/guardrails/scan", post(scan_guardrails))
        .route(
            "/admin/v1/auth/provenance/keys",
            get(list_provenance_keys).post(register_provenance_key),
        )
        .route(
            "/admin/v1/auth/provenance/keys/{agent_id}",
            delete(revoke_provenance_key),
        )
        .route(
            "/admin/v1/auth/provenance/policy",
            get(get_provenance_policy).put(set_provenance_policy),
        )
        .route(
            "/admin/v1/auth/provenance/verify-delegation",
            post(verify_delegation),
        )
        .route("/v1/privacy/subjects", get(list_privacy_subjects))
        .route(
            "/v1/privacy/subjects/{id}/keys",
            delete(shred_privacy_subject),
        )
        .route("/v1/privacy/encrypt", post(encrypt_privacy_payload))
        .route("/v1/privacy/decrypt", post(decrypt_privacy_payload))
        .route(
            "/admin/v1/auth/sandbox/policies",
            get(list_sandbox_policies).post(upsert_sandbox_policy),
        )
        .route(
            "/admin/v1/auth/sandbox/policies/{id}",
            delete(delete_sandbox_policy),
        )
        .route(
            "/admin/v1/auth/sandbox/evaluate",
            post(evaluate_sandbox_tool),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct CreateKeyBody {
    subject: String,
    #[serde(default = "default_kind")]
    kind: PrincipalKind,
    /// Defaults to every namespace for administrators and to `default` for everyone else.
    #[serde(default)]
    namespaces: Option<Vec<String>>,
    #[serde(default)]
    roles: Vec<String>,
    #[serde(default)]
    expires_at_ns: i64,
    #[serde(default = "default_actor")]
    actor: String,
}

const fn default_kind() -> PrincipalKind {
    PrincipalKind::Agent
}

fn default_actor() -> String {
    "admin:cli".to_owned()
}

async fn create_key(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Json(body): Json<CreateKeyBody>,
) -> Result<(StatusCode, Json<Value>), AuthHttpError> {
    let fallback = if body.kind == PrincipalKind::Admin {
        "*"
    } else {
        "default"
    };
    let principal = Principal {
        subject: body.subject,
        kind: body.kind,
        namespaces: body.namespaces.unwrap_or_else(|| vec![fallback.to_owned()]),
        roles: body.roles,
        auth_method: "api_key".to_owned(),
    };
    let (token, record) = state
        .security
        .create_api_key(
            principal,
            body.expires_at_ns,
            &actor(caller.as_ref(), &body.actor),
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "token": token,
            "record": record
        })),
    ))
}

async fn list_keys(State(state): State<AuthState>) -> Json<Value> {
    let keys = state.security.list_api_keys().await;
    Json(json!({ "keys": keys }))
}

async fn revoke_key(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Path(id): Path<String>,
) -> Result<StatusCode, AuthHttpError> {
    let actor = actor(caller.as_ref(), "admin:api");
    Ok(if state.security.revoke_api_key(&id, &actor).await? {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    })
}

async fn list_policies(State(state): State<AuthState>) -> Json<Value> {
    let policies = state.security.list_policies().await;
    Json(json!({ "policies": policies }))
}

#[derive(Debug, Deserialize)]
struct UpsertPolicyBody {
    rule: AclRule,
    #[serde(default = "default_actor")]
    actor: String,
    #[serde(default)]
    reason: String,
}

async fn upsert_policy(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Json(body): Json<UpsertPolicyBody>,
) -> Result<(StatusCode, Json<Value>), AuthHttpError> {
    let ev = state
        .security
        .upsert_policy(
            body.rule,
            &actor(caller.as_ref(), &body.actor),
            &body.reason,
        )
        .await?;
    Ok((
        StatusCode::OK,
        Json(serde_json::to_value(ev).unwrap_or_default()),
    ))
}

async fn delete_policy(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Path(id): Path<String>,
) -> Result<StatusCode, AuthHttpError> {
    let deleted = state
        .security
        .delete_policy(
            &id,
            &actor(caller.as_ref(), "admin:api"),
            "deleted via admin API",
        )
        .await?;
    Ok(if deleted {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    })
}

#[derive(Debug, Deserialize)]
struct AuditQuery {
    #[serde(default = "default_limit")]
    limit: usize,
}

const fn default_limit() -> usize {
    100
}

async fn read_audit(
    State(state): State<AuthState>,
    Query(q): Query<AuditQuery>,
) -> Result<Json<Value>, AuthHttpError> {
    let entries = state.security.read_audit_entries(q.limit).await?;
    Ok(Json(json!({ "entries": entries })))
}

async fn verify_audit(State(state): State<AuthState>) -> Result<Json<Value>, AuthHttpError> {
    let report = state.security.verify_audit_chain().await?;
    Ok(Json(serde_json::to_value(report).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
struct EnforceBody {
    enforce: bool,
}

/// Only a caller that presents a working administrator credential may flip enforcement, in both
/// directions. That also guarantees the broker is never closed without a usable administrator.
async fn set_enforce(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Json(body): Json<EnforceBody>,
) -> Result<Json<Value>, AuthHttpError> {
    let Some(Extension(caller)) =
        caller.filter(|c| c.is_verified() && c.principal().is_global_admin())
    else {
        return Err(AuthHttpError(AuthError::Forbidden(
            "send an administrator credential with this request; create one with POST /admin/v1/auth/keys (kind: admin)"
                .to_owned(),
        )));
    };
    state
        .security
        .set_enforce_mode(body.enforce, &caller.actor(""))
        .await?;
    Ok(Json(
        json!({ "enforce_mode": state.security.is_enforcing() }),
    ))
}

#[derive(Debug, Deserialize)]
struct CheckAuthzBody {
    principal: Principal,
    action: Action,
    namespace: String,
    stream: String,
    #[serde(default)]
    event_type: String,
}

async fn check_authz(
    State(state): State<AuthState>,
    Json(body): Json<CheckAuthzBody>,
) -> Json<Value> {
    let req = AuthzRequest {
        action: body.action,
        namespace: &body.namespace,
        stream: &body.stream,
        event_type: &body.event_type,
    };
    match state.security.authorize(&body.principal, &req).await {
        Ok(()) => Json(json!({ "allowed": true })),
        Err(e) => Json(json!({ "allowed": false, "reason": e.to_string() })),
    }
}

async fn get_egress_policy(State(state): State<AuthState>) -> Json<Value> {
    let policy = state.security.egress_policy().await;
    Json(serde_json::to_value(policy).unwrap_or_default())
}

async fn update_egress_policy(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Json(policy): Json<EgressPolicy>,
) -> Result<Json<Value>, AuthHttpError> {
    state
        .security
        .set_egress_policy(policy, &actor(caller.as_ref(), "admin:api"))
        .await?;
    let current = state.security.egress_policy().await;
    Ok(Json(serde_json::to_value(current).unwrap_or_default()))
}

#[derive(Debug, Deserialize)]
struct CheckEgressBody {
    url: String,
}

async fn check_egress_url(
    State(state): State<AuthState>,
    Json(body): Json<CheckEgressBody>,
) -> Json<Value> {
    match state.security.validate_egress_url(&body.url).await {
        Ok(target) => Json(json!({
            "allowed": true,
            "scheme": target.scheme,
            "host": target.host,
            "port": target.port,
            "resolved_ips": target.resolved_ips.iter().map(ToString::to_string).collect::<Vec<_>>(),
        })),
        Err(err) => Json(json!({
            "allowed": false,
            "reason": err.to_string(),
        })),
    }
}

async fn get_guardrail_policy(State(state): State<AuthState>) -> Json<Value> {
    let policy = state.security.guardrail_policy().await;
    let telemetry = state.security.guardrail_stats();
    Json(json!({
        "policy": policy,
        "stats": telemetry,
    }))
}

async fn update_guardrail_policy(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Json(policy): Json<DataPlaneGuardrailPolicy>,
) -> Result<Json<Value>, AuthHttpError> {
    state
        .security
        .set_guardrail_policy(policy, &actor(caller.as_ref(), "admin:api"))
        .await?;
    let current = state.security.guardrail_policy().await;
    let telemetry = state.security.guardrail_stats();
    Ok(Json(json!({
        "policy": current,
        "stats": telemetry,
    })))
}

#[derive(Debug, Deserialize)]
struct ScanGuardrailsBody {
    text: String,
}

async fn scan_guardrails(
    State(state): State<AuthState>,
    Json(body): Json<ScanGuardrailsBody>,
) -> Json<Value> {
    let (secrets, injections, redacted_text) = state.security.guardrails().dry_run_scan(&body.text);
    Json(json!({
        "secrets_found": secrets,
        "injections_found": injections,
        "redacted_text": redacted_text,
    }))
}

#[derive(Debug, Deserialize)]
struct RegisterProvenanceKeyBody {
    agent_id: String,
    public_key_b64: String,
}

async fn list_provenance_keys(State(state): State<AuthState>) -> Json<Value> {
    let keys = state.security.provenance().list_keys().await;
    Json(json!({ "keys": keys }))
}

async fn register_provenance_key(
    State(state): State<AuthState>,
    Json(body): Json<RegisterProvenanceKeyBody>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .security
        .provenance()
        .register_key(body.agent_id, body.public_key_b64)
        .await
        .map(|rec| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(rec).unwrap_or_default()),
            )
        })
        .map_err(|e| match e {
            ProvenanceError::Storage(_) => storage_failure(&e),
            e => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response(),
        })
}

async fn revoke_provenance_key(
    State(state): State<AuthState>,
    Path(agent_id): Path<String>,
) -> Result<StatusCode, Response> {
    match state.security.provenance().revoke_key(&agent_id).await {
        Ok(true) => Ok(StatusCode::NO_CONTENT),
        Ok(false) => Ok(StatusCode::NOT_FOUND),
        Err(e) => Err(storage_failure(&e)),
    }
}

#[derive(Debug, Deserialize)]
struct ProvenancePolicyBody {
    require_signed: bool,
}

async fn get_provenance_policy(State(state): State<AuthState>) -> Json<Value> {
    Json(json!({
        "require_signed": state.security.provenance().is_require_signed()
    }))
}

async fn set_provenance_policy(
    State(state): State<AuthState>,
    Json(body): Json<ProvenancePolicyBody>,
) -> Result<Json<Value>, Response> {
    state
        .security
        .provenance()
        .set_require_signed(body.require_signed)
        .await
        .map_err(|e| storage_failure(&e))?;
    Ok(Json(json!({
        "require_signed": state.security.provenance().is_require_signed()
    })))
}

#[derive(Debug, Deserialize)]
struct VerifyDelegationBody {
    chain: Vec<DelegationLink>,
    #[serde(default)]
    expected_leaf: Option<String>,
    #[serde(default)]
    required_scope: Option<String>,
}

async fn verify_delegation(
    State(state): State<AuthState>,
    Json(body): Json<VerifyDelegationBody>,
) -> Result<Json<Value>, Response> {
    state
        .security
        .provenance()
        .verify_delegation_chain(
            &body.chain,
            body.expected_leaf.as_deref(),
            body.required_scope.as_deref(),
            now_ns(),
        )
        .await
        .map(|v| Json(serde_json::to_value(v).unwrap_or_default()))
        .map_err(|e| {
            (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": e.to_string(), "verified": false })),
            )
                .into_response()
        })
}

#[derive(Debug, Deserialize)]
struct AuditPolicyBody {
    policy: chaski_auth::AuditPolicy,
}

async fn get_audit_stats(State(state): State<AuthState>) -> Json<Value> {
    Json(serde_json::to_value(state.security.audit_stats()).unwrap_or_default())
}

async fn get_audit_policy(State(state): State<AuthState>) -> Json<Value> {
    Json(json!({ "policy": state.security.audit_policy() }))
}

async fn set_audit_policy(
    Extension(caller): Extension<Caller>,
    State(state): State<AuthState>,
    Json(body): Json<AuditPolicyBody>,
) -> Result<Json<Value>, AuthHttpError> {
    state
        .security
        .set_audit_policy(body.policy, &caller.actor(""))
        .await?;
    Ok(Json(json!({ "policy": state.security.audit_policy() })))
}

async fn list_privacy_subjects(State(state): State<AuthState>) -> Json<Value> {
    let subjects = state.security.privacy().list_subjects().await;
    Json(json!({ "subjects": subjects }))
}

async fn shred_privacy_subject(
    caller: RequestCaller,
    State(state): State<AuthState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Response> {
    state
        .security
        .shred_subject_key(&id, &actor(caller.as_ref(), "admin:privacy"))
        .await
        .map(|status| Json(serde_json::to_value(status).unwrap_or_default()))
        .map_err(|e| storage_failure(&e))
}

#[derive(Debug, Deserialize)]
struct PrivacyEncryptBody {
    subject_id: String,
    pii_fields: Vec<String>,
    payload: Value,
}

async fn encrypt_privacy_payload(
    State(state): State<AuthState>,
    Json(mut body): Json<PrivacyEncryptBody>,
) -> Result<Json<Value>, Response> {
    match state
        .security
        .privacy()
        .encrypt_pii_fields(&body.subject_id, &mut body.payload, &body.pii_fields)
        .await
    {
        Ok(encrypted_fields) => Ok(Json(json!({
            "subject_id": body.subject_id,
            "encrypted_fields": encrypted_fields,
            "payload": body.payload,
        }))),
        Err(err) => Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err.to_string() })),
        )
            .into_response()),
    }
}

#[derive(Debug, Deserialize)]
struct PrivacyDecryptBody {
    payload: Value,
}

async fn decrypt_privacy_payload(
    State(state): State<AuthState>,
    Json(mut body): Json<PrivacyDecryptBody>,
) -> Json<Value> {
    let summary = state
        .security
        .privacy()
        .decrypt_pii_fields(&mut body.payload)
        .await;
    Json(json!({
        "summary": summary,
        "payload": body.payload,
    }))
}

async fn list_sandbox_policies(State(state): State<AuthState>) -> Json<Value> {
    let policies = state.security.sandbox().list_policies().await;
    Json(json!({ "policies": policies }))
}

async fn upsert_sandbox_policy(
    State(state): State<AuthState>,
    Json(policy): Json<ToolSandboxPolicy>,
) -> Result<(StatusCode, Json<Value>), Response> {
    if policy.id.trim().is_empty() || policy.agent_pattern.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "id and agent_pattern must not be empty" })),
        )
            .into_response());
    }
    let saved = state
        .security
        .sandbox()
        .upsert_policy(policy)
        .await
        .map_err(|e| storage_failure(&e))?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(saved).unwrap_or_default()),
    ))
}

async fn delete_sandbox_policy(
    State(state): State<AuthState>,
    Path(id): Path<String>,
) -> Result<StatusCode, Response> {
    match state.security.sandbox().delete_policy(&id).await {
        Ok(true) => Ok(StatusCode::NO_CONTENT),
        Ok(false) => Ok(StatusCode::NOT_FOUND),
        Err(e) => Err(storage_failure(&e)),
    }
}

async fn evaluate_sandbox_tool(
    State(state): State<AuthState>,
    Json(req): Json<ToolEvaluationRequest>,
) -> Json<Value> {
    let decision = state.security.evaluate_tool_call(&req).await;
    Json(serde_json::to_value(decision).unwrap_or_default())
}

struct AuthHttpError(AuthError);

impl From<AuthError> for AuthHttpError {
    fn from(value: AuthError) -> Self {
        Self(value)
    }
}

impl IntoResponse for AuthHttpError {
    fn into_response(self) -> Response {
        auth_error_response(&self.0)
    }
}
