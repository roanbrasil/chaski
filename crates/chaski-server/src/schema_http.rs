//! Confluent Schema Registry v7-compatible REST API + Chaski contract metadata endpoints.

use crate::schema_governance::{Policy, begin};
use crate::schema_replication::{SchemaWriter, WriteError};
use std::str::FromStr;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chaski_schema::{
    CdcRegistry, CompatibilityMode, ConsumerContract, ContractMetadata, SchemaError,
    SchemaReference, SchemaRegistry, SchemaType, register_tool_schema,
};
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct SchemaState {
    registry: Arc<SchemaRegistry>,
    writer: Arc<SchemaWriter>,
    cdc: Arc<CdcRegistry>,
}

/// Builds the Confluent-compatible Schema Registry router.
///
/// Reads go to the registry; writes go through `writer`, which replicates them in a cluster.
pub fn build_schema_router(writer: Arc<SchemaWriter>) -> Router {
    let state = SchemaState {
        registry: Arc::clone(writer.registry()),
        writer,
        cdc: Arc::new(CdcRegistry::new()),
    };

    Router::new()
        .route("/subjects", get(list_subjects))
        .route("/subjects/{subject}", axum::routing::delete(delete_subject))
        .route(
            "/subjects/{subject}/versions",
            get(list_versions).post(register_schema),
        )
        .route(
            "/subjects/{subject}/versions/{version}",
            get(get_version).delete(delete_version),
        )
        .route(
            "/subjects/{subject}/metadata",
            get(get_metadata).put(put_metadata),
        )
        .route(
            "/subjects/{subject}/consumers",
            get(list_consumers).post(register_consumer),
        )
        .route(
            "/subjects/{subject}/consumers/verify",
            post(verify_consumers),
        )
        .route("/tools/{tool_name}/schemas", post(register_tool))
        .route("/schemas/ids/{id}", get(get_schema_by_id))
        .route("/config", get(get_global_config).put(put_global_config))
        .route(
            "/config/{subject}",
            get(get_subject_config).put(put_subject_config),
        )
        .route(
            "/compatibility/subjects/{subject}/versions/{version}",
            post(check_compatibility),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct DeletedQuery {
    #[serde(default)]
    deleted: bool,
    #[serde(default)]
    permanent: bool,
}

async fn list_subjects(
    State(state): State<SchemaState>,
    Query(q): Query<DeletedQuery>,
) -> Result<Json<Vec<String>>, SchemaHttpError> {
    let subjects = state.registry.list_subjects(q.deleted)?;
    Ok(Json(subjects))
}

async fn list_versions(
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
    Query(q): Query<DeletedQuery>,
) -> Result<Json<Vec<u32>>, SchemaHttpError> {
    let versions = state.registry.list_versions(&subject, q.deleted)?;
    Ok(Json(versions))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RegisterSchemaBody {
    schema: String,
    #[serde(default = "default_avro_or_json")]
    schema_type: String,
    #[serde(default)]
    references: Vec<SchemaReference>,
    #[serde(default)]
    metadata: ContractMetadata,
}

fn default_avro_or_json() -> String {
    // Confluent default when schemaType is omitted is AVRO.
    "AVRO".to_owned()
}

#[derive(Debug, Serialize)]
struct RegisterSchemaResponse {
    id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    governance: Option<serde_json::Value>,
}

async fn register_schema(
    policy: Policy,
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
    Json(body): Json<RegisterSchemaBody>,
) -> Result<Json<RegisterSchemaResponse>, Response> {
    let _guard = begin(&policy, Some(&subject))?;
    let schema_type = SchemaType::from_str(&body.schema_type)
        .map_err(SchemaError::InvalidSchema)
        .map_err(schema_error)?;
    let governance = if let Some(gate) = &policy {
        Some(
            gate.review(
                &state.registry,
                &subject,
                schema_type,
                &body.schema,
                &body.metadata,
                &serde_json::json!(body.references),
            )
            .await?,
        )
    } else {
        None
    };
    let reg = state
        .writer
        .register(
            &subject,
            schema_type,
            &body.schema,
            body.references,
            body.metadata,
        )
        .await
        .map_err(write_error)?;
    Ok(Json(RegisterSchemaResponse {
        id: reg.id,
        governance,
    }))
}

async fn get_version(
    State(state): State<SchemaState>,
    Path((subject, version)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, SchemaHttpError> {
    let schema = if version.eq_ignore_ascii_case("latest") {
        state.registry.get_latest(&subject)?
    } else {
        let v: u32 = version
            .parse()
            .map_err(|_| SchemaError::InvalidSchema(format!("invalid version '{version}'")))?;
        state.registry.get_version(&subject, v)?
    };
    Ok(Json(serde_json::json!({
        "subject": schema.subject,
        "version": schema.version,
        "id": schema.id,
        "schemaType": schema.schema_type.to_string(),
        "schema": schema.schema,
        "references": schema.references,
        "metadata": schema.metadata,
    })))
}

async fn delete_version(
    policy: Policy,
    State(state): State<SchemaState>,
    Path((subject, version)): Path<(String, String)>,
    Query(q): Query<DeletedQuery>,
) -> Result<Json<u32>, Response> {
    let _guard = begin(&policy, Some(&subject))?;
    let v: u32 = if version.eq_ignore_ascii_case("latest") {
        state
            .registry
            .get_latest(&subject)
            .map_err(schema_error)?
            .version
    } else {
        version
            .parse()
            .map_err(|_| SchemaError::InvalidSchema(format!("invalid version '{version}'")))
            .map_err(schema_error)?
    };
    let deleted = state
        .writer
        .delete_version(&subject, v, q.permanent)
        .await
        .map_err(write_error)?;
    Ok(Json(deleted))
}

async fn delete_subject(
    policy: Policy,
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
    Query(q): Query<DeletedQuery>,
) -> Result<Json<Vec<u32>>, Response> {
    let _guard = begin(&policy, Some(&subject))?;
    let deleted = state
        .writer
        .delete_subject(&subject, q.permanent)
        .await
        .map_err(write_error)?;
    Ok(Json(deleted))
}

async fn get_schema_by_id(
    State(state): State<SchemaState>,
    Path(id): Path<u32>,
) -> Result<Json<serde_json::Value>, SchemaHttpError> {
    let schema = state.registry.get_by_id(id)?;
    Ok(Json(serde_json::json!({
        "schemaType": schema.schema_type.to_string(),
        "schema": schema.schema,
        "references": schema.references,
    })))
}

#[derive(Debug, Deserialize, Serialize)]
struct ConfigBody {
    compatibility: CompatibilityMode,
}

async fn get_global_config(
    State(state): State<SchemaState>,
) -> Result<Json<serde_json::Value>, SchemaHttpError> {
    let mode = state.registry.get_global_config()?;
    Ok(Json(serde_json::json!({ "compatibilityLevel": mode })))
}

async fn put_global_config(
    State(state): State<SchemaState>,
    Json(body): Json<ConfigBody>,
) -> Result<Json<ConfigBody>, SchemaHttpError> {
    state.writer.set_global_config(body.compatibility).await?;
    Ok(Json(body))
}

async fn get_subject_config(
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
) -> Result<Json<serde_json::Value>, SchemaHttpError> {
    let mode = state.registry.get_subject_config(&subject)?;
    Ok(Json(serde_json::json!({ "compatibilityLevel": mode })))
}

async fn put_subject_config(
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
    Json(body): Json<ConfigBody>,
) -> Result<Json<ConfigBody>, SchemaHttpError> {
    state
        .writer
        .set_subject_config(&subject, body.compatibility)
        .await?;
    Ok(Json(body))
}

async fn check_compatibility(
    State(state): State<SchemaState>,
    Path((subject, version)): Path<(String, String)>,
    Json(body): Json<RegisterSchemaBody>,
) -> Result<Json<serde_json::Value>, SchemaHttpError> {
    let schema_type =
        SchemaType::from_str(&body.schema_type).map_err(SchemaError::InvalidSchema)?;
    let selector = if version.eq_ignore_ascii_case("latest") {
        None
    } else {
        Some(
            version
                .parse::<u32>()
                .map_err(|_| SchemaError::InvalidSchema(format!("invalid version '{version}'")))?,
        )
    };
    let report = state.registry.check_compatibility(
        &subject,
        selector,
        schema_type,
        &body.schema,
        &body.references,
    )?;
    Ok(Json(serde_json::json!({
        "is_compatible": report.is_compatible,
        "messages": report.messages,
    })))
}

async fn get_metadata(
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
) -> Result<Json<ContractMetadata>, SchemaHttpError> {
    let latest = state.registry.get_latest(&subject)?;
    Ok(Json(latest.metadata))
}

async fn put_metadata(
    policy: Policy,
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
    Json(metadata): Json<ContractMetadata>,
) -> Result<Json<ContractMetadata>, Response> {
    let _guard = begin(&policy, Some(&subject))?;
    if let Some(gate) = &policy {
        let current = state.registry.get_latest(&subject).map_err(schema_error)?;
        gate.review(
            &state.registry,
            &subject,
            current.schema_type,
            &current.schema,
            &metadata,
            &serde_json::json!(current.references),
        )
        .await?;
    }
    let updated = state
        .writer
        .update_metadata(&subject, metadata)
        .await
        .map_err(write_error)?;
    Ok(Json(updated.metadata))
}

enum SchemaHttpError {
    Schema(SchemaError),
    /// A follower or a leader without a majority: retryable, not a fault.
    Unavailable(String),
}

fn schema_error(error: SchemaError) -> Response {
    SchemaHttpError::Schema(error).into_response()
}

fn write_error(error: WriteError) -> Response {
    SchemaHttpError::from(error).into_response()
}

impl From<WriteError> for SchemaHttpError {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Schema(e) => Self::Schema(e),
            WriteError::Cluster(chaski_core::BrokerError::Log(
                e
                @ (chaski_log::LogError::NotLeader { .. } | chaski_log::LogError::NoQuorum { .. }),
            )) => Self::Unavailable(e.to_string()),
            WriteError::Cluster(e) => Self::Schema(SchemaError::Store(e.to_string())),
        }
    }
}

async fn list_consumers(
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
) -> Json<serde_json::Value> {
    let contracts = state.cdc.list_for_subject(&subject);
    Json(serde_json::json!({ "subject": subject, "consumers": contracts }))
}

async fn register_consumer(
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
    Json(mut contract): Json<ConsumerContract>,
) -> (StatusCode, Json<serde_json::Value>) {
    contract.subject = subject;
    let out = serde_json::to_value(&contract).unwrap_or_default();
    state.cdc.register(contract);
    (StatusCode::CREATED, Json(out))
}

#[derive(Debug, Deserialize)]
struct VerifyCdcBody {
    schema: String,
}

async fn verify_consumers(
    State(state): State<SchemaState>,
    Path(subject): Path<String>,
    Json(body): Json<VerifyCdcBody>,
) -> Result<Json<serde_json::Value>, SchemaHttpError> {
    let reports = state
        .cdc
        .verify_candidate_json_schema(&subject, &body.schema)?;
    let all_passed = reports.iter().all(|r| r.passed);
    Ok(Json(serde_json::json!({
        "subject": subject,
        "all_passed": all_passed,
        "consumers": reports,
    })))
}

#[derive(Debug, Deserialize)]
struct RegisterToolBody {
    input_schema: String,
    #[serde(default)]
    output_schema: Option<String>,
    #[serde(default)]
    owner: String,
}

async fn register_tool(
    policy: Policy,
    State(state): State<SchemaState>,
    Path(tool_name): Path<String>,
    Json(body): Json<RegisterToolBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), Response> {
    let _guard = begin(&policy, None)?;
    if let Some(gate) = &policy {
        for (direction, schema) in [
            ("input", Some(body.input_schema.as_str())),
            ("output", body.output_schema.as_deref()),
        ] {
            if let Some(raw) = schema {
                let subject = format!("tool:{tool_name}:{direction}");
                let meta = ContractMetadata {
                    owner: body.owner.clone(),
                    description: format!("Tool schema contract for '{tool_name}'"),
                    ..Default::default()
                };
                gate.review(
                    &state.registry,
                    &subject,
                    SchemaType::Json,
                    raw,
                    &meta,
                    &serde_json::Value::Null,
                )
                .await?;
            }
        }
    }
    let (inp, out) = register_tool_schema(
        &state.registry,
        &tool_name,
        &body.input_schema,
        body.output_schema.as_deref(),
        &body.owner,
    )
    .map_err(schema_error)?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "tool": tool_name,
            "input": inp,
            "output": out,
        })),
    ))
}

impl From<SchemaError> for SchemaHttpError {
    fn from(err: SchemaError) -> Self {
        Self::Schema(err)
    }
}

impl IntoResponse for SchemaHttpError {
    fn into_response(self) -> Response {
        // Confluent-compatible HTTP status codes + error_code numbers.
        let error = match self {
            Self::Schema(error) => error,
            Self::Unavailable(message) => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({ "error_code": 50003, "message": message })),
                )
                    .into_response();
            }
        };
        let (status, error_code) = match error {
            SchemaError::SubjectNotFound(_) => (StatusCode::NOT_FOUND, 40401),
            SchemaError::VersionNotFound { .. } => (StatusCode::NOT_FOUND, 40402),
            SchemaError::SchemaNotFound(_) => (StatusCode::NOT_FOUND, 40403),
            SchemaError::IncompatibleSchema(_) => (StatusCode::CONFLICT, 409),
            SchemaError::InvalidSchema(_)
            | SchemaError::ValidationFailed(_)
            | SchemaError::ReferenceCycle(_) => (StatusCode::UNPROCESSABLE_ENTITY, 42201),
            SchemaError::Store(_) | SchemaError::Io(_) | SchemaError::Serialization(_) => {
                (StatusCode::INTERNAL_SERVER_ERROR, 50001)
            }
        };
        (
            status,
            Json(serde_json::json!({
                "error_code": error_code,
                "message": error.to_string(),
            })),
        )
            .into_response()
    }
}
