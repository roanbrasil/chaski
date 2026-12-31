//! The one place that decides who is calling and which routes they may use.
//!
//! HTTP goes through [`enforce`], gRPC through [`Boundary::grpc`] and [`Boundary::grpc_admin`].
//! While [`SecurityManager::is_enforcing`] is true every route needs a credential, and any route
//! without an explicit rule in [`authorize_route`] is reserved for global administrators.

use std::sync::Arc;

use axum::Json;
use axum::RequestExt as _;
use axum::body::{Body, to_bytes};
use axum::extract::{MatchedPath, RawPathParams, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use chaski_auth::{
    Action, AuthError, AuthResult, AuthzRequest, Principal, PrincipalKind, SecurityManager, Session,
};
use chaski_core::normalize_namespace;
use chaski_gateway_ai::AiGateway;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tonic::Status;
use tracing::Instrument as _;

use crate::client_addresses::ClientAddresses;
use crate::stream_access::{Access, Permit};

/// Certificate subject forwarded by a TLS-terminating proxy.
const CERT_SUBJECT_HEADER: &str = "x-client-cert-subject";
/// Proof that the certificate subject was written by the configured proxy.
const PROXY_SECRET_HEADER: &str = "x-chaski-proxy-secret";
/// Largest body inspected to find the namespace of a create request.
const MAX_CREATE_BODY: usize = 2 * 1024 * 1024;

/// Shared authentication state of the HTTP and gRPC listeners.
pub(crate) struct Boundary {
    access: Option<Arc<Access>>,
    security: Arc<SecurityManager>,
    ai: Option<Arc<AiGateway>>,
    proxy_secret: Option<[u8; 32]>,
    pub(crate) addresses: Arc<ClientAddresses>,
}

impl std::fmt::Debug for Boundary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Boundary").finish_non_exhaustive()
    }
}

#[derive(Clone)]
enum Identity {
    /// Enforcement is off and no credential was presented.
    Anonymous,
    /// The operator-configured administrator credential.
    Administrator,
    /// A grant for one stream and role.
    Stream(Box<Permit>),
    /// An API key, JWT or verified client certificate.
    Session(Box<Session>),
    /// An AI Gateway virtual key, valid on `/ai/v1/*` only.
    VirtualKey,
}

/// The caller of the current request, available to handlers as an axum extension.
#[derive(Clone)]
pub(crate) struct Caller {
    identity: Identity,
    security: Arc<SecurityManager>,
}

impl Caller {
    /// Caller of a router used without the boundary (embedding and unit tests). It has no
    /// credential, so it is refused as soon as enforcement is on.
    pub(crate) const fn unverified(security: Arc<SecurityManager>) -> Self {
        Self {
            identity: Identity::Anonymous,
            security,
        }
    }

    pub(crate) fn principal(&self) -> Principal {
        match &self.identity {
            Identity::Anonymous | Identity::VirtualKey => Principal::anonymous(),
            Identity::Administrator => Principal {
                subject: "admin:operator".to_owned(),
                kind: PrincipalKind::Admin,
                namespaces: vec!["*".to_owned()],
                roles: vec!["admin".to_owned()],
                auth_method: "admin_token".to_owned(),
            },
            Identity::Stream(permit) => permit.principal(),
            Identity::Session(session) => session.principal.clone(),
        }
    }

    /// Whether the caller proved an identity, as opposed to using an open development broker.
    pub(crate) const fn is_verified(&self) -> bool {
        !matches!(self.identity, Identity::Anonymous)
    }

    /// Whether the caller may use settings that weaken network protections.
    pub(crate) fn is_operator(&self) -> bool {
        !self.security.is_enforcing() || self.principal().is_global_admin()
    }

    /// Name recorded in the audit log: the proven identity, or `claimed` on an open broker.
    pub(crate) fn actor(&self, claimed: &str) -> String {
        if self.is_verified() {
            self.principal().subject
        } else {
            claimed.to_owned()
        }
    }

    fn require_credential(&self) -> AuthResult<()> {
        if self.security.is_enforcing() && !self.is_verified() {
            return Err(AuthError::Unauthenticated("credential required".to_owned()));
        }
        Ok(())
    }

    /// Checks what [`SecurityManager::admit_event`] cannot: the scope of a stream grant.
    pub(crate) fn check_publish(&self, ns: &str, stream: &str) -> AuthResult<()> {
        self.require_credential()?;
        match &self.identity {
            Identity::Stream(permit) if !permit.producer(ns, stream) => {
                Err(AuthError::Forbidden("producer grant required".to_owned()))
            }
            _ => Ok(()),
        }
    }

    pub(crate) async fn check_history(&self, ns: &str, stream: &str) -> AuthResult<()> {
        self.require_credential()?;
        if let Identity::Stream(permit) = &self.identity {
            return if permit.history(ns, stream) {
                Ok(())
            } else {
                Err(AuthError::Forbidden("consumer grant required".to_owned()))
            };
        }
        self.security
            .authorize_stream_read(&self.principal(), &normalize_namespace(ns), stream)
            .await
    }

    pub(crate) async fn check_consume(
        &self,
        ns: &str,
        stream: &str,
        group: &str,
    ) -> AuthResult<()> {
        if let Identity::Stream(permit) = &self.identity {
            return if permit.consumer(ns, stream, group) {
                Ok(())
            } else {
                Err(AuthError::Forbidden(
                    "consumer group grant required".to_owned(),
                ))
            };
        }
        self.check_history(ns, stream).await
    }

    pub(crate) async fn check(&self, action: Action, ns: &str, resource: &str) -> AuthResult<()> {
        self.require_credential()?;
        self.security
            .authorize_quietly(
                &self.principal(),
                &AuthzRequest {
                    action,
                    namespace: ns,
                    stream: resource,
                    event_type: "",
                },
            )
            .await
    }

    /// Whether the caller may publish events of all these types to `stream`.
    pub(crate) async fn check_event_types(
        &self,
        ns: &str,
        stream: &str,
        event_types: &std::collections::BTreeSet<String>,
    ) -> AuthResult<()> {
        self.check_publish(ns, stream)?;
        for event_type in event_types {
            self.security
                .authorize(
                    &self.principal(),
                    &AuthzRequest {
                        action: Action::Publish,
                        namespace: ns,
                        stream,
                        event_type,
                    },
                )
                .await?;
        }
        Ok(())
    }

    /// Resolving a human approval is evaluated as the `approval.decided` event it stands for.
    pub(crate) async fn check_approval(&self, ns: &str) -> AuthResult<()> {
        self.require_credential()?;
        self.security
            .authorize(
                &self.principal(),
                &AuthzRequest {
                    action: Action::ApproveHitl,
                    namespace: &normalize_namespace(ns),
                    stream: "_sys.approvals",
                    event_type: "approval.decided",
                },
            )
            .await
    }

    /// Whether decrypting PII is allowed: never for a grant, and only for administrators once
    /// enforcement is on.
    pub(crate) fn may_decrypt(&self) -> bool {
        !matches!(self.identity, Identity::Stream(_)) && self.is_operator()
    }

    /// Whether the credential is still valid. Checked on every delivery of an open subscription.
    pub(crate) async fn is_active(&self) -> bool {
        match &self.identity {
            Identity::Anonymous => !self.security.is_enforcing(),
            Identity::Administrator | Identity::VirtualKey => true,
            Identity::Stream(permit) => permit.valid(),
            Identity::Session(session) => self.security.is_session_active(session).await,
        }
    }

    pub(crate) const fn is_stream_grant(&self) -> bool {
        matches!(self.identity, Identity::Stream(_))
    }
}

impl Boundary {
    pub(crate) fn new(
        access: Option<Arc<Access>>,
        security: Arc<SecurityManager>,
        ai: Option<Arc<AiGateway>>,
        addresses: Arc<ClientAddresses>,
    ) -> anyhow::Result<Arc<Self>> {
        let proxy_secret = match std::env::var("CHASKI_MTLS_PROXY_SECRET") {
            Err(std::env::VarError::NotPresent) => None,
            Ok(secret) if secret.len() >= 32 => Some(Sha256::digest(secret).into()),
            _ => anyhow::bail!("CHASKI_MTLS_PROXY_SECRET requires at least 32 characters"),
        };
        Ok(Arc::new(Self {
            access,
            security,
            ai,
            proxy_secret,
            addresses,
        }))
    }

    pub(crate) fn access(&self) -> Option<Arc<Access>> {
        self.access.clone()
    }

    fn caller(&self, identity: Identity) -> Caller {
        Caller {
            identity,
            security: Arc::clone(&self.security),
        }
    }

    /// A certificate subject counts only when the configured proxy vouches for it.
    fn certificate_subject<'a>(&self, header: impl Fn(&str) -> Option<&'a str>) -> Option<&'a str> {
        let expected = self.proxy_secret?;
        let presented = Sha256::digest(header(PROXY_SECRET_HEADER)?);
        if bool::from(expected.ct_eq(presented.as_slice())) {
            header(CERT_SUBJECT_HEADER)
        } else {
            None
        }
    }

    async fn session(&self, token: Option<&str>, subject: Option<&str>) -> AuthResult<Identity> {
        let bearer = token.map(|t| format!("Bearer {t}"));
        self.security
            .open_session(bearer.as_deref(), subject)
            .await
            .map(|session| {
                if session.principal.auth_method == "anonymous" {
                    Identity::Anonymous
                } else {
                    Identity::Session(Box::new(session))
                }
            })
    }

    async fn identify_http(&self, headers: &HeaderMap, path: &str) -> Result<Identity, Response> {
        let enforcing = self.security.is_enforcing();
        let token = match single_bearer(headers) {
            Ok(token) => token,
            Err(()) if enforcing || is_stream_route(path) => {
                return Err(StatusCode::UNAUTHORIZED.into_response());
            }
            Err(()) => None,
        };
        let subject =
            self.certificate_subject(|name| headers.get(name).and_then(|v| v.to_str().ok()));
        let Some(token) = token else {
            return self
                .session(None, subject)
                .await
                .map_err(|err| auth_error_response(&err));
        };

        if token.starts_with("chk_ak_") || token.contains('.') {
            let admin = self.access.as_ref().is_some_and(|a| a.admin(token));
            if !admin {
                return self
                    .session(Some(token), None)
                    .await
                    .map_err(|err| auth_error_response(&err));
            }
        }
        if let Some(access) = &self.access {
            if is_stream_route(path) {
                return access
                    .permit(token)
                    .map(|permit| Identity::Stream(Box::new(permit)))
                    .ok_or_else(|| StatusCode::UNAUTHORIZED.into_response());
            }
            if access.admin(token) {
                return Ok(Identity::Administrator);
            }
        }
        if path.starts_with("/ai/v1/")
            && let Some(ai) = &self.ai
            && ai.is_virtual_key_active(token)
        {
            return Ok(Identity::VirtualKey);
        }
        if self.access.is_some() {
            Err(StatusCode::FORBIDDEN.into_response())
        } else if enforcing || is_stream_route(path) {
            Err(StatusCode::UNAUTHORIZED.into_response())
        } else {
            // An open broker ignores credentials meant for something else, e.g. a virtual key.
            Ok(Identity::Anonymous)
        }
    }

    /// Identifies the caller of a gRPC data-plane method.
    pub(crate) async fn grpc<T>(&self, request: &tonic::Request<T>) -> Result<Caller, Status> {
        let metadata = request.metadata();
        let mut values = metadata.get_all("authorization").iter();
        let first = values.next();
        if values.next().is_some() {
            return Err(Status::unauthenticated("single bearer credential required"));
        }
        let token = first
            .map(|value| {
                value
                    .to_str()
                    .ok()
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .ok_or_else(|| Status::unauthenticated("bearer token required"))
            })
            .transpose()?;
        let is_session = token.is_none_or(|t| t.starts_with("chk_ak_") || t.contains('.'));
        if let (Some(access), Some(token)) = (&self.access, token)
            && (!is_session || access.admin(token))
        {
            return access
                .permit(token)
                .map(|permit| self.caller(Identity::Stream(Box::new(permit))))
                .ok_or_else(|| Status::unauthenticated("invalid stream credential"));
        }
        let subject =
            self.certificate_subject(|name| metadata.get(name).and_then(|v| v.to_str().ok()));
        self.session(token, subject)
            .await
            .map(|identity| self.caller(identity))
            .map_err(|err| auth_error_status(&err))
    }

    /// Authorizes a gRPC administration method on `namespace` (`"*"` for the whole broker).
    pub(crate) async fn grpc_admin<T>(
        &self,
        request: &tonic::Request<T>,
        action: Action,
        namespace: &str,
        resource: &str,
    ) -> Result<(), Status> {
        if !self.security.is_enforcing() {
            return Ok(());
        }
        if let Some(access) = &self.access {
            let token = request
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "));
            if request.metadata().get_all("authorization").iter().count() == 1
                && let Some(token) = token
            {
                if access.admin(token) {
                    return Ok(());
                }
                if access.permit(token).is_some() {
                    return Err(Status::permission_denied("admin required"));
                }
            }
        }
        let caller = self.grpc(request).await?;
        let namespace = if namespace == "*" {
            namespace.to_owned()
        } else {
            normalize_namespace(namespace)
        };
        caller
            .check(action, &namespace, resource)
            .await
            .map_err(|err| auth_error_status(&err))
    }
}

/// Returns the bearer token, `None` without an `Authorization` header, or an error when the
/// header is repeated or malformed.
pub(crate) fn single_bearer(headers: &HeaderMap) -> Result<Option<&str>, ()> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(());
    }
    first
        .to_str()
        .ok()
        .and_then(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
        })
        .map(|token| Some(token.trim()))
        .ok_or(())
}

/// Routes that accept stream grants, and nothing broader from the administrator token.
fn is_stream_route(path: &str) -> bool {
    matches!(
        path,
        "/v1/namespaces/{ns}/streams/{stream}/events"
            | "/v1/namespaces/{ns}/streams/{stream}/subscribe"
            | "/v1/namespaces/{ns}/streams/{stream}/ack"
            | "/v1/namespaces/{ns}/streams/{stream}/nack"
            | "/ws/v1/namespaces/{ns}/streams/{stream}/subscribe"
    )
}

/// Routes that expose no broker data: probes and the static web console shell.
pub(crate) fn is_public(path: &str) -> bool {
    matches!(
        path,
        "/healthz" | "/readyz" | "/writez" | "/" | "/ui" | "/ui/" | "/ui/logo.jpg"
    )
}

/// Routes whose handlers verify a dedicated secret instead of a caller credential: the cluster
/// secret for peer RPCs, and the HMAC signature of the source for inbound webhooks.
pub(crate) fn has_own_secret(path: &str) -> bool {
    matches!(
        path,
        "/internal/raft/v2/vote" | "/internal/raft/v2/append" | "/v1/ingest/webhooks/{source}"
    )
}

/// Routes whose handlers call [`Caller`] themselves because the decision needs the body or the
/// stored object.
fn is_checked_by_handler(method: &Method, path: &str) -> bool {
    is_stream_route(path)
        || path.starts_with("/a2a/v1/")
        || path.starts_with("/admin/v1/actions/{ns}")
        || matches!(
            path,
            "/v1/namespaces/{ns}/streams/{stream}/query"
                | "/v1/namespaces/{ns}/streams/{stream}/outbox/flush"
                | "/admin/v1/streams/{ns}/{name}/forks"
                | "/admin/v1/streams/{ns}/{name}/promote"
                | "/v1/events/guarded-publish"
                | "/mcp"
                | "/a2a"
                | "/admin/v1/cluster/forward/streams/{ns}/{stream}/events"
        )
        || (method == Method::GET && path == "/admin/v1/tasks/{task_id}")
        || (method == Method::POST
            && matches!(
                path,
                "/admin/v1/approvals/{approval_id}/resolve"
                    | "/admin/v1/tasks/{task_id}/transition"
            ))
}

/// Routes that compute an answer from their input alone. Any verified caller may use them.
fn is_calculation(method: &Method, path: &str) -> bool {
    method == Method::POST
        && matches!(
            path,
            "/v1/context/select"
                | "/v1/commerce/mandates/verify"
                | "/v1/commerce/agreements/verify"
                | "/v1/commerce/evidence/build"
                | "/v1/commerce/evidence/verify"
        )
}

pub(crate) async fn enforce(
    State(boundary): State<Arc<Boundary>>,
    mut request: Request,
    next: Next,
) -> Response {
    let path = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(String::new, |p| p.as_str().to_owned());
    if is_public(&path) || has_own_secret(&path) {
        return next.run(request).await;
    }
    let caller = match boundary.identify_http(request.headers(), &path).await {
        Ok(identity) => boundary.caller(identity),
        Err(response) => return response,
    };
    let enforcing = boundary.security.is_enforcing();
    if enforcing {
        request = match authorize_route(&caller, &path, request).await {
            Ok(request) => request,
            Err(response) => return response,
        };
    }
    request.extensions_mut().insert(caller);
    let mut response = next.run(request).await;
    if response.status() == StatusCode::SERVICE_UNAVAILABLE {
        boundary.addresses.name_http(response.headers_mut());
    }
    if enforcing {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}

async fn authorize_route(
    caller: &Caller,
    path: &str,
    mut request: Request,
) -> Result<Request, Response> {
    match caller.identity {
        Identity::Administrator => return Ok(request),
        Identity::VirtualKey if path.starts_with("/ai/v1/") => return Ok(request),
        Identity::Stream(_) if is_stream_route(path) => return Ok(request),
        Identity::Session(_) => {}
        Identity::Anonymous => return Err(StatusCode::UNAUTHORIZED.into_response()),
        Identity::VirtualKey | Identity::Stream(_) => {
            return Err(StatusCode::FORBIDDEN.into_response());
        }
    }
    let method = request.method().clone();
    if is_checked_by_handler(&method, path)
        || is_calculation(&method, path)
        || matches!(path, "/.well-known/agent-card.json" | "/ai/v1/models")
        || (path == "/metrics" && caller.principal().has_role("metrics"))
    {
        return Ok(request);
    }

    let params = request
        .extract_parts::<RawPathParams>()
        .await
        .map_err(IntoResponse::into_response)?;
    let param = |name: &str| {
        params
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.to_owned())
    };
    let ns = param("ns").map(|ns| normalize_namespace(&ns));

    let (action, namespace, resource) = match (method.as_str(), path, ns) {
        ("DELETE", "/admin/v1/streams/{ns}/{name}", Some(ns)) => {
            (Action::DeleteStream, ns, param("name").unwrap_or_default())
        }
        ("GET", "/admin/v1/streams/{ns}/{name}", Some(ns)) => {
            (Action::Subscribe, ns, param("name").unwrap_or_default())
        }
        ("POST", "/admin/v1/streams", _) => {
            let (rest, body) = read_json(request).await?;
            request = rest;
            let name = body["name"].as_str().unwrap_or_default().to_owned();
            (Action::CreateStream, body_namespace(&body), name)
        }
        (
            "POST",
            "/admin/v1/agents"
            | "/v1/ai/cache/entries"
            | "/v1/ai/cache/lookup"
            | "/v1/ai/cache/events"
            | "/v1/events/idempotency/evaluate"
            | "/v1/events/storm/check",
            _,
        ) => {
            let (rest, body) = read_json(request).await?;
            request = rest;
            (
                Action::ManageAgents,
                body_namespace(&body),
                "agents".to_owned(),
            )
        }
        ("GET", "/v1/events/idempotency/records", _) => {
            #[derive(serde::Deserialize)]
            struct Scope {
                #[serde(default)]
                namespace: String,
            }
            let axum::extract::Query(scope) = request
                .extract_parts::<axum::extract::Query<Scope>>()
                .await
                .map_err(IntoResponse::into_response)?;
            (
                Action::ManageAgents,
                normalize_namespace(&scope.namespace),
                "agents".to_owned(),
            )
        }
        (_, _, Some(ns)) if path.starts_with("/admin/v1/agents/{ns}/{agent_id}") => {
            (Action::ManageAgents, ns, "agents".to_owned())
        }
        (_, "/admin/v1/auth/policies" | "/admin/v1/auth/policies/{id}", _) => (
            Action::ManagePolicies,
            "*".to_owned(),
            "policies".to_owned(),
        ),
        _ => (Action::Admin, "*".to_owned(), path.to_owned()),
    };
    caller
        .check(action, &namespace, &resource)
        .await
        .map_err(|err| auth_error_response(&err))?;
    Ok(request)
}

fn body_namespace(body: &serde_json::Value) -> String {
    normalize_namespace(body["namespace"].as_str().unwrap_or_default())
}

async fn read_json(request: Request) -> Result<(Request, serde_json::Value), Response> {
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, MAX_CREATE_BODY)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE.into_response())?;
    let value: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
    Ok((Request::from_parts(parts, Body::from(bytes)), value))
}

pub(crate) fn auth_error_response(err: &AuthError) -> Response {
    let status = match err {
        AuthError::Unauthenticated(_) | AuthError::InvalidCredential(_) | AuthError::Expired(_) => {
            StatusCode::UNAUTHORIZED
        }
        AuthError::Forbidden(_) | AuthError::NamespaceViolation { .. } => StatusCode::FORBIDDEN,
        AuthError::InvalidPolicy(_) => StatusCode::BAD_REQUEST,
        AuthError::AuditTampered { .. } | AuthError::LockedOut(_) => StatusCode::CONFLICT,
        AuthError::AuditCapacity(reason) => return (StatusCode::INSUFFICIENT_STORAGE,[("retry-after","5")],Json(serde_json::json!({"code":"STORAGE_CAPACITY_EXHAUSTED","error":reason,"retry_after_ms":5000}))).into_response(),
        AuthError::Storage(_) | AuthError::AuditUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        AuthError::Broker(_) | AuthError::Json(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(serde_json::json!({ "error": err.to_string() })),
    )
        .into_response()
}

pub(crate) fn auth_error_status(err: &AuthError) -> Status {
    match err {
        AuthError::Unauthenticated(_) | AuthError::InvalidCredential(_) | AuthError::Expired(_) => {
            Status::unauthenticated(err.to_string())
        }
        AuthError::Forbidden(_) | AuthError::NamespaceViolation { .. } => {
            Status::permission_denied(err.to_string())
        }
        AuthError::AuditCapacity(_) => {
            Status::resource_exhausted("audit storage capacity exhausted")
        }
        AuthError::Storage(_) | AuthError::AuditUnavailable(_) => {
            Status::unavailable("authorization storage unavailable")
        }
        _ => Status::internal(err.to_string()),
    }
}

/// Runs a request to its end even if the client disconnects, so that a slot reserved for a task,
/// or a change made of several steps, is never left halfway.
pub(crate) async fn finish_request(request: Request, next: Next) -> Response {
    tokio::spawn(next.run(request).in_current_span())
        .await
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
