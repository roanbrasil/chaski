//! Agentic Commerce Broker HTTP endpoints (`/v1/commerce/*`).
//!
//! Provides stateless cryptographic verification of Ed25519 [`CommerceMandate`]s,
//! co-signed [`CommerceAgreement`]s, and self-verifying [`EvidenceBundle`]s anchored
//! to Chaski's `_sys.audit.security` hash-chain head.

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use chaski_auth::{
    AuthError, CommerceAgreement, CommerceMandate, EvidenceBundle, GENESIS_HASH, SecurityManager,
    verify_agreement_against_mandate, verify_mandate,
};
use chaski_core::now_ns;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone)]
struct CommerceState {
    security: Arc<SecurityManager>,
}

/// Builds the `/v1/commerce/*` Axum router.
pub fn build_commerce_router(security: Arc<SecurityManager>) -> Router {
    let state = CommerceState { security };
    Router::new()
        .route("/v1/commerce/mandates/verify", post(verify_mandate_handler))
        .route(
            "/v1/commerce/agreements/verify",
            post(verify_agreement_handler),
        )
        .route("/v1/commerce/evidence/build", post(build_evidence_handler))
        .route(
            "/v1/commerce/evidence/verify",
            post(verify_evidence_handler),
        )
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_auth_when_enforcing,
        ))
        .with_state(state)
}

async fn require_auth_when_enforcing(
    State(state): State<CommerceState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if !state.security.is_enforcing() {
        return next.run(req).await;
    }
    let auth_hdr = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok());
    let mtls_hdr = req
        .headers()
        .get("x-client-cert-subject")
        .and_then(|v| v.to_str().ok());
    match state.security.authenticate(auth_hdr, mtls_hdr).await {
        Ok(_) => next.run(req).await,
        Err(err) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": err.to_string(), "code": "unauthorized" })),
        )
            .into_response(),
    }
}

fn map_auth_err(err: &AuthError) -> Response {
    let status = match err {
        AuthError::Forbidden(_) | AuthError::NamespaceViolation { .. } => StatusCode::FORBIDDEN,
        AuthError::Expired(_) | AuthError::InvalidCredential(_) | AuthError::Unauthenticated(_) => {
            StatusCode::UNAUTHORIZED
        }
        _ => StatusCode::BAD_REQUEST,
    };
    (
        status,
        Json(json!({ "verified": false, "error": err.to_string() })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct VerifyMandateBody {
    mandate: CommerceMandate,
}

async fn verify_mandate_handler(Json(body): Json<VerifyMandateBody>) -> Response {
    match verify_mandate(&body.mandate, now_ns()) {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "verified": true,
                "mandate_id": body.mandate.mandate_id,
                "delegate_agent": body.mandate.delegate_agent,
                "max_amount_minor": body.mandate.max_amount_minor,
                "currency": body.mandate.currency,
            })),
        )
            .into_response(),
        Err(err) => map_auth_err(&err),
    }
}

#[derive(Debug, Deserialize)]
struct VerifyAgreementBody {
    mandate: CommerceMandate,
    agreement: CommerceAgreement,
    buyer_public_key_b64: String,
    seller_public_key_b64: String,
}

async fn verify_agreement_handler(Json(body): Json<VerifyAgreementBody>) -> Response {
    match verify_agreement_against_mandate(
        &body.agreement,
        &body.mandate,
        &body.buyer_public_key_b64,
        &body.seller_public_key_b64,
        now_ns(),
    ) {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "verified": true,
                "agreement_id": body.agreement.agreement_id,
                "mandate_id": body.mandate.mandate_id,
                "total_amount_minor": body.agreement.total_amount_minor,
                "currency": body.agreement.currency,
            })),
        )
            .into_response(),
        Err(err) => map_auth_err(&err),
    }
}

#[derive(Debug, Deserialize)]
struct BuildEvidenceBody {
    mandate: CommerceMandate,
    agreement: CommerceAgreement,
    buyer_public_key_b64: String,
    seller_public_key_b64: String,
    rail_receipt: Value,
}

async fn build_evidence_handler(
    State(state): State<CommerceState>,
    _headers: HeaderMap,
    Json(body): Json<BuildEvidenceBody>,
) -> Response {
    if let Err(err) = verify_agreement_against_mandate(
        &body.agreement,
        &body.mandate,
        &body.buyer_public_key_b64,
        &body.seller_public_key_b64,
        now_ns(),
    ) {
        return map_auth_err(&err);
    }

    let audit_head_hash = match state.security.verify_audit_chain().await {
        Ok(report) => report.head_hash,
        Err(_) => GENESIS_HASH.to_owned(),
    };

    match EvidenceBundle::build(
        body.mandate,
        body.agreement,
        body.rail_receipt,
        audit_head_hash,
    ) {
        Ok(bundle) => (StatusCode::CREATED, Json(json!(bundle))).into_response(),
        Err(err) => map_auth_err(&err),
    }
}

#[derive(Debug, Deserialize)]
struct VerifyEvidenceBody {
    bundle: EvidenceBundle,
    buyer_public_key_b64: String,
    seller_public_key_b64: String,
}

async fn verify_evidence_handler(Json(body): Json<VerifyEvidenceBody>) -> Response {
    if let Err(err) = body.bundle.verify_integrity() {
        return map_auth_err(&err);
    }
    if let Err(err) = verify_agreement_against_mandate(
        &body.bundle.agreement,
        &body.bundle.mandate,
        &body.buyer_public_key_b64,
        &body.seller_public_key_b64,
        now_ns(),
    ) {
        return map_auth_err(&err);
    }
    (
        StatusCode::OK,
        Json(json!({
            "verified": true,
            "agreement_id": body.bundle.agreement.agreement_id,
            "bundle_sha256": body.bundle.bundle_sha256,
            "audit_head_hash": body.bundle.audit_head_hash,
        })),
    )
        .into_response()
}
