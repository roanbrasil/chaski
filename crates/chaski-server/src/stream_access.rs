//! Opt-in, deny-by-default server boundary. Raw bearer tokens never enter the catalog.
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chaski_auth::{Principal, PrincipalKind, SecurityStore};
use chaski_core::{Broker, normalize_namespace, now_ns};
use chaski_schema::{SchemaError, SchemaRegistry};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};
use subtle::ConstantTimeEq;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Role {
    Producer,
    Consumer,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    stream_id: String,
    principal: String,
    role: Role,
    #[serde(default)]
    group: String,
    ttl_seconds: u32,
}

#[derive(Clone, Serialize, Deserialize)]
struct Grant {
    id: String,
    principal: String,
    namespace: String,
    stream: String,
    stream_id: String,
    role: Role,
    group: String,
    expires_at_ns: i64,
    revoked: bool,
}
type Catalog = BTreeMap<String, Grant>;

pub(crate) struct Access {
    admin: [u8; 32],
    broker: Arc<Broker>,
    schemas: Arc<SchemaRegistry>,
    store: SecurityStore,
    grants: RwLock<Catalog>,
}

impl std::fmt::Debug for Access {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StreamAccess")
    }
}

#[derive(Clone)]
pub(crate) struct Permit {
    access: Arc<Access>,
    hash: String,
    grant: Grant,
}
impl Permit {
    pub(crate) fn valid(&self) -> bool {
        self.access.grants.read().is_ok_and(|m| {
            m.get(&self.hash)
                .is_some_and(|g| !g.revoked && g.expires_at_ns > now_ns())
        }) && self
            .access
            .broker
            .stream_metadata(&self.grant.namespace, &self.grant.stream)
            .is_ok_and(|m| m.stream_id == self.grant.stream_id)
    }
    pub(crate) fn principal(&self) -> Principal {
        Principal {
            subject: format!("agent:{}", self.grant.principal),
            kind: PrincipalKind::Service,
            namespaces: vec![self.grant.namespace.clone()],
            roles: vec!["agent".into()],
            auth_method: "stream_grant".into(),
        }
    }
    pub(crate) fn history(&self, ns: &str, name: &str) -> bool {
        self.grant.role == Role::Consumer && self.matches(ns, name)
    }
    pub(crate) fn consumer(&self, ns: &str, name: &str, group: &str) -> bool {
        self.grant.role == Role::Consumer && self.grant.group == group && self.matches(ns, name)
    }
    fn matches(&self, ns: &str, name: &str) -> bool {
        self.grant.namespace == normalize_namespace(ns) && self.grant.stream == name && self.valid()
    }
    pub(crate) fn producer(&self, ns: &str, name: &str) -> bool {
        (self.grant.role == Role::Producer && self.matches(ns, name))
            || (self.grant.role == Role::Consumer
                && self.grant.stream == "_sys.schema.review"
                && self.grant.namespace == "default"
                && normalize_namespace(ns) == "default"
                && name
                    .strip_prefix("_reply.")
                    .is_some_and(|id| Uuid::parse_str(id).is_ok())
                && self.valid())
    }
}

impl Access {
    pub(crate) fn load(
        dir: &std::path::Path,
        broker: &Arc<Broker>,
        schemas: &Arc<SchemaRegistry>,
        credential: Option<String>,
    ) -> anyhow::Result<Option<Arc<Self>>> {
        let path = dir.join("stream-access.redb");
        let Some(token) = credential else {
            anyhow::ensure!(
                !path.try_exists()?,
                "protected deployment requires an administrator credential"
            );
            return Ok(None);
        };
        let existed = path.try_exists()?;
        let store = SecurityStore::open(&path).map_err(anyhow::Error::msg)?;
        let grants = if existed {
            store
                .get_json::<Catalog>("grants")
                .ok_or_else(|| anyhow::anyhow!("cannot load access grants"))?
        } else {
            let empty = Catalog::new();
            store
                .put_json("grants", &empty)
                .map_err(anyhow::Error::msg)?;
            empty
        };
        Ok(Some(Arc::new(Self {
            admin: Sha256::digest(token).into(),
            broker: broker.clone(),
            schemas: schemas.clone(),
            store,
            grants: RwLock::new(grants),
        })))
    }
    pub(crate) fn admin(&self, token: &str) -> bool {
        bool::from(self.admin.ct_eq(Sha256::digest(token).as_slice()))
    }
    pub(crate) fn permit(self: &Arc<Self>, token: &str) -> Option<Permit> {
        let hash = format!("{:x}", Sha256::digest(token));
        let grant = self.grants.read().ok()?.get(&hash)?.clone();
        let permit = Permit {
            grant,
            hash,
            access: self.clone(),
        };
        permit.valid().then_some(permit)
    }
    fn update(
        &self,
        change: impl FnOnce(&mut Catalog) -> Result<(), StatusCode>,
    ) -> Result<(), StatusCode> {
        let mut current = self
            .grants
            .write()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let mut next = current.clone();
        change(&mut next)?;
        self.store
            .put_json("grants", &next)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        *current = next;
        Ok(())
    }
}
/// Administration of stream grants. The boundary keeps these routes administrator-only.
pub(crate) fn router(access: Arc<Access>) -> Router {
    Router::new()
        .route(
            "/admin/v1/streams/{ns}/{name}/access",
            get(catalog).post(issue),
        )
        .route("/admin/v1/streams/{ns}/{name}/access/{id}", delete(revoke))
        .with_state(access)
}

async fn issue(
    State(state): State<Arc<Access>>,
    Path((ns, name)): Path<(String, String)>,
    Json(body): Json<Registration>,
) -> Result<Response, StatusCode> {
    let meta = state
        .broker
        .stream_metadata(&ns, &name)
        .map_err(|_| StatusCode::NOT_FOUND)?;
    if meta.stream_id != body.stream_id {
        return Err(StatusCode::CONFLICT);
    }
    let safe = |s: &str| {
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    };
    if !safe(&body.principal)
        || !(1..=86400).contains(&body.ttl_seconds)
        || match body.role {
            Role::Producer => !body.group.is_empty() || name.starts_with("_sys."),
            Role::Consumer => !safe(&body.group),
        }
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !meta.config.schemaless {
        state
            .schemas
            .stream_contract(&ns, &name)
            .map_err(|_| StatusCode::CONFLICT)?;
    }
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let token = format!("chk_stream_{}", URL_SAFE_NO_PAD.encode(bytes));
    let grant = Grant {
        id: Uuid::now_v7().to_string(),
        principal: body.principal,
        namespace: ns,
        stream: name,
        stream_id: meta.stream_id,
        role: body.role,
        group: body.group,
        expires_at_ns: now_ns() + i64::from(body.ttl_seconds) * 1_000_000_000,
        revoked: false,
    };
    state.update(|m| {
        m.insert(format!("{:x}", Sha256::digest(&token)), grant.clone());
        Ok(())
    })?;
    Ok((
        StatusCode::CREATED,
        [("cache-control", "no-store")],
        Json(json!({"grant":grant,"token":token})),
    )
        .into_response())
}
async fn revoke(
    State(state): State<Arc<Access>>,
    Path((ns, name, id)): Path<(String, String, String)>,
) -> Result<StatusCode, StatusCode> {
    state.update(|m| {
        let grant = m
            .values_mut()
            .find(|g| g.id == id && g.namespace == ns && g.stream == name)
            .ok_or(StatusCode::NOT_FOUND)?;
        grant.revoked = true;
        Ok(())
    })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn catalog(
    State(state): State<Arc<Access>>,
    Path((ns, name)): Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    let meta = state
        .broker
        .stream_metadata(&ns, &name)
        .map_err(|_| StatusCode::NOT_FOUND)?;
    let schema = match state.schemas.stream_contract(&ns, &name) {
        Ok(s) => {
            json!({"subject":s.subject,"version":s.version,"id":s.id,"validated_by_broker":!meta.config.schemaless})
        }
        Err(SchemaError::SubjectNotFound(_)) => Value::Null,
        Err(_) => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };
    let grants = state
        .grants
        .read()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let related: Vec<_> = grants
        .values()
        .filter(|g| g.stream_id == meta.stream_id)
        .collect();
    Ok(Json(
        json!({"stream_id":meta.stream_id,"namespace":ns,"stream":name,"encrypted":meta.config.encrypted,"schema":schema,"grants":related}),
    ))
}
