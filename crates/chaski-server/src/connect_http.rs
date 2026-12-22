//! **Chaski Connect** (`#171`): Pluggable Stream Connectors for Streaming RAG,
//! Stream-Graph Enrichment, and Apache Iceberg / Lance Lakehouse Micro-Batch Sinks.
//!
//! - `GET /admin/v1/connectors` — List active connectors & live counters
//! - `POST /admin/v1/connectors` — Register a `chaskidb_sink`, `graphrag_enricher`, or `lakehouse_sink`
//! - `DELETE /admin/v1/connectors/{id}` — Remove a connector
//! - `POST /admin/v1/connectors/{id}/flush` — Force-flush buffered micro-batches (for `lakehouse_sink`)

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chaski_core::{Broker, normalize_namespace, now_ns};
use chaski_db::{
    ChaskiDb, DistanceMetric, GraphRagRequest, IngestDocumentRequest, UpsertEdgeRequest,
    UpsertNodeRequest,
};
use chaski_log::StreamConfig;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use uuid::Uuid;

/// Target open lakehouse manifest format for [`ConnectorConfig::LakehouseSink`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LakehouseFormat {
    /// Apache Iceberg v2 compatible table metadata + partitioned NDJSON data files.
    #[default]
    Iceberg,
    /// Lance / `LanceDB` compatible vector-lake manifest + NDJSON data files.
    Lance,
    /// Raw partitioned NDJSON files.
    Ndjson,
}

/// Connector behavior specification.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ConnectorConfig {
    /// Streaming RAG sink: maps incoming stream events directly into `ChaskiDB` nodes,
    /// auto-chunked documents, and optional temporal relationship edges.
    ChaskiDbSink {
        /// Entity kind assigned to created nodes (e.g. `"Ticket"`, `"Customer"`, `"Document"`).
        #[serde(default = "default_entity_kind")]
        entity_kind: String,
        /// Payload field name for node ID (defaults to `event.id`).
        #[serde(default)]
        id_field: Option<String>,
        /// Payload field name for node label.
        #[serde(default)]
        label_field: Option<String>,
        /// Payload field name for textual content (defaults to full JSON payload).
        #[serde(default)]
        content_field: Option<String>,
        /// When `true`, runs overlapping document chunking (`PART_OF` + `NEXT_CHUNK`).
        #[serde(default)]
        auto_chunk: bool,
        /// Optional payload field referencing an existing parent/source node ID to link.
        #[serde(default)]
        edge_from_field: Option<String>,
        /// Relationship type used when `edge_from_field` is present (defaults to `"RELATED_TO"`).
        #[serde(default)]
        edge_relation: Option<String>,
    },
    /// Stream-Graph Join enricher (Kafka Streams style): queries `ChaskiDB` `GraphRAG`
    /// on every matching event and publishes an enriched event to `target_stream`.
    GraphRagEnricher {
        /// Destination stream receiving enriched events.
        target_stream: String,
        /// Payload field extracted as the `GraphRAG` query string.
        query_field: String,
        /// Top-K vector+BM25 anchors (defaults to `2`).
        #[serde(default = "default_enrich_top_k")]
        top_k: usize,
        /// Graph expansion hops (defaults to `2`).
        #[serde(default = "default_enrich_hops")]
        max_hops: usize,
        /// Context token budget (defaults to `800`).
        #[serde(default = "default_enrich_tokens")]
        max_tokens: usize,
    },
    /// Open Lakehouse micro-batch sink writing partitioned data files and Iceberg/Lance
    /// metadata manifests under `<data_dir>/lakehouse/<table_name>/`.
    LakehouseSink {
        /// Target lakehouse table name (sanitized).
        table_name: String,
        /// Target manifest format (`iceberg`, `lance`, or `ndjson`).
        #[serde(default)]
        format: LakehouseFormat,
        /// Auto-flush threshold in events (defaults to `100`, clamped to `1..=10_000`).
        #[serde(default = "default_batch_size")]
        batch_size: usize,
    },
}

fn default_entity_kind() -> String {
    "EventEntity".to_owned()
}
const fn default_enrich_top_k() -> usize {
    2
}
const fn default_enrich_hops() -> usize {
    2
}
const fn default_enrich_tokens() -> usize {
    800
}
const fn default_batch_size() -> usize {
    100
}

/// Request body to create a new Chaski Connect rule.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateConnectorRequest {
    /// Optional connector ID (auto-generated if omitted).
    #[serde(default)]
    pub id: String,
    /// Namespace of the source stream (defaults to `"default"`).
    #[serde(default)]
    pub namespace: String,
    /// Source stream to tap.
    pub source_stream: String,
    /// Optional `event_type` filter (exact or wildcard prefix `"ticket.*"`).
    #[serde(default)]
    pub event_type_filter: Option<String>,
    /// Connector configuration.
    #[serde(flatten)]
    pub config: ConnectorConfig,
}

/// Public snapshot of a registered connector and its runtime telemetry.
#[derive(Debug, Clone, Serialize)]
pub struct ConnectorRecord {
    /// Connector identifier.
    pub id: String,
    /// Tenant namespace.
    pub namespace: String,
    /// Source stream name.
    pub source_stream: String,
    /// Optional `event_type` filter.
    pub event_type_filter: Option<String>,
    /// Connector configuration.
    pub config: ConnectorConfig,
    /// Cumulative events processed.
    pub processed_events: u64,
    /// Cumulative processing errors.
    pub error_count: u64,
    /// Buffered events awaiting flush (for `lakehouse_sink`).
    pub buffered_events: usize,
    /// Cumulative flushed snapshots/files (for `lakehouse_sink`).
    pub flushed_batches: u64,
    /// Path of last written manifest file, if any.
    pub last_manifest_path: Option<String>,
}

/// Result returned when flushing a lakehouse sink connector.
#[derive(Debug, Clone, Serialize)]
pub struct LakehouseFlushResult {
    /// Connector ID.
    pub connector_id: String,
    /// Number of records written in this batch.
    pub records_written: usize,
    /// Snapshot / batch sequence number.
    pub snapshot_id: u64,
    /// Written data file path.
    pub data_file: String,
    /// Written Iceberg/Lance manifest path, if applicable.
    pub manifest_file: Option<String>,
}

#[derive(Debug)]
struct StoredConnector {
    record: ConnectorRecord,
    table_uuid: String,
    buffer: Vec<Value>,
}

/// Engine managing pluggable Chaski Connect stream connectors.
#[derive(Debug)]
pub struct ConnectorEngine {
    broker: Arc<Broker>,
    chaskidb: Arc<ChaskiDb>,
    lakehouse_root: PathBuf,
    connectors: RwLock<HashMap<String, StoredConnector>>,
    seq: AtomicU64,
}

impl ConnectorEngine {
    /// Creates a new [`ConnectorEngine`] rooted at `data_dir/lakehouse`.
    #[must_use]
    pub fn new(broker: Arc<Broker>, chaskidb: Arc<ChaskiDb>, data_dir: &Path) -> Self {
        Self {
            broker,
            chaskidb,
            lakehouse_root: data_dir.join("lakehouse"),
            connectors: RwLock::new(HashMap::new()),
            seq: AtomicU64::new(1),
        }
    }

    /// Registers a new stream connector.
    ///
    /// # Errors
    /// Returns an error string if configuration parameters are invalid.
    pub async fn create(&self, req: CreateConnectorRequest) -> Result<ConnectorRecord, String> {
        if req.source_stream.trim().is_empty() {
            return Err("source_stream must not be empty".to_owned());
        }
        match &req.config {
            ConnectorConfig::GraphRagEnricher {
                target_stream,
                query_field,
                ..
            } => {
                if target_stream.trim().is_empty() || query_field.trim().is_empty() {
                    return Err(
                        "graphrag_enricher requires target_stream and query_field".to_owned()
                    );
                }
                if target_stream == &req.source_stream {
                    return Err(
                        "graphrag_enricher target_stream must differ from source_stream".to_owned(),
                    );
                }
            }
            ConnectorConfig::LakehouseSink { table_name, .. } => {
                if sanitize_table_name(table_name).is_empty() {
                    return Err(
                        "lakehouse_sink requires a valid alphanumeric table_name".to_owned()
                    );
                }
            }
            ConnectorConfig::ChaskiDbSink { .. } => {}
        }

        let id = if req.id.trim().is_empty() {
            let n = self.seq.fetch_add(1, Ordering::Relaxed);
            format!("conn-{n}")
        } else {
            req.id.trim().to_owned()
        };
        let ns = normalize_namespace(&req.namespace);
        let record = ConnectorRecord {
            id: id.clone(),
            namespace: ns,
            source_stream: req.source_stream,
            event_type_filter: req.event_type_filter.filter(|s| !s.trim().is_empty()),
            config: req.config,
            processed_events: 0,
            error_count: 0,
            buffered_events: 0,
            flushed_batches: 0,
            last_manifest_path: None,
        };
        self.connectors.write().await.insert(
            id,
            StoredConnector {
                record: record.clone(),
                table_uuid: Uuid::now_v7().to_string(),
                buffer: Vec::new(),
            },
        );
        Ok(record)
    }

    /// Lists all registered connectors sorted by `id`.
    pub async fn list(&self) -> Vec<ConnectorRecord> {
        let mut out: Vec<ConnectorRecord> = self
            .connectors
            .read()
            .await
            .values()
            .map(|c| c.record.clone())
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Deletes a connector by `id`.
    pub async fn delete(&self, id: &str) -> bool {
        self.connectors.write().await.remove(id).is_some()
    }

    /// Dispatches a newly published event through all matching connectors.
    pub async fn on_event(&self, namespace: &str, stream: &str, env: &CloudEventEnvelope) {
        let ns = normalize_namespace(namespace);
        let matching: Vec<(String, ConnectorConfig)> = {
            let guard = self.connectors.read().await;
            guard
                .values()
                .filter(|c| {
                    c.record.namespace == ns
                        && c.record.source_stream == stream
                        && matches_filter(c.record.event_type_filter.as_deref(), &env.event_type)
                })
                .map(|c| (c.record.id.clone(), c.record.config.clone()))
                .collect()
        };

        if matching.is_empty() {
            return;
        }

        let payload_val = serde_json::from_slice::<Value>(&env.payload)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&env.payload).into_owned()));

        for (conn_id, cfg) in matching {
            match cfg {
                ConnectorConfig::ChaskiDbSink {
                    entity_kind,
                    id_field,
                    label_field,
                    content_field,
                    auto_chunk,
                    edge_from_field,
                    edge_relation,
                } => {
                    let ok = self
                        .handle_chaskidb_sink(
                            &ns,
                            env,
                            &payload_val,
                            &entity_kind,
                            id_field.as_deref(),
                            label_field.as_deref(),
                            content_field.as_deref(),
                            auto_chunk,
                            edge_from_field.as_deref(),
                            edge_relation.as_deref(),
                        )
                        .await;
                    self.record_outcome(&conn_id, ok).await;
                }
                ConnectorConfig::GraphRagEnricher {
                    target_stream,
                    query_field,
                    top_k,
                    max_hops,
                    max_tokens,
                } => {
                    let ok = self
                        .handle_graphrag_enricher(
                            &ns,
                            env,
                            &payload_val,
                            &target_stream,
                            &query_field,
                            top_k,
                            max_hops,
                            max_tokens,
                        )
                        .await;
                    self.record_outcome(&conn_id, ok).await;
                }
                ConnectorConfig::LakehouseSink { batch_size, .. } => {
                    let row = json!({
                        "event_id": env.id,
                        "event_type": env.event_type,
                        "source": env.source,
                        "namespace": ns,
                        "stream": stream,
                        "partition_key": env.partition_key,
                        "correlation_id": env.correlation_id,
                        "time_ns": env.time_ns,
                        "payload": payload_val,
                    });
                    let should_flush = {
                        let mut guard = self.connectors.write().await;
                        if let Some(c) = guard.get_mut(&conn_id) {
                            c.buffer.push(row);
                            c.record.processed_events = c.record.processed_events.saturating_add(1);
                            c.record.buffered_events = c.buffer.len();
                            c.buffer.len() >= batch_size.clamp(1, 10_000)
                        } else {
                            false
                        }
                    };
                    if should_flush {
                        let _ = self.flush(&conn_id).await;
                    }
                }
            }
        }
    }

    /// Force-flushes a `lakehouse_sink` connector's buffered records to disk along with
    /// an Apache Iceberg v2 or Lance-compatible metadata manifest.
    ///
    /// # Errors
    /// Returns an error string if the connector is missing, not a lakehouse sink, or I/O fails.
    #[allow(clippy::too_many_lines)]
    pub async fn flush(&self, connector_id: &str) -> Result<LakehouseFlushResult, String> {
        let (ns, table_name, format, table_uuid, batch_num, rows) = {
            let mut guard = self.connectors.write().await;
            let stored = guard
                .get_mut(connector_id)
                .ok_or_else(|| format!("connector '{connector_id}' not found"))?;
            let ConnectorConfig::LakehouseSink {
                table_name, format, ..
            } = &stored.record.config
            else {
                return Err(format!(
                    "connector '{connector_id}' is not a lakehouse_sink"
                ));
            };
            let rows = std::mem::take(&mut stored.buffer);
            stored.record.buffered_events = 0;
            let next_batch = stored.record.flushed_batches.saturating_add(1);
            (
                stored.record.namespace.clone(),
                sanitize_table_name(table_name),
                *format,
                stored.table_uuid.clone(),
                next_batch,
                rows,
            )
        };

        let safe_ns = sanitize_table_name(&ns);
        let table_dir = self.lakehouse_root.join(&safe_ns).join(&table_name);
        let data_dir = table_dir.join("data");
        let meta_dir = table_dir.join("metadata");
        std::fs::create_dir_all(&data_dir).map_err(|e| e.to_string())?;
        std::fs::create_dir_all(&meta_dir).map_err(|e| e.to_string())?;

        let data_file_path = data_dir.join(format!("part-{batch_num:05}.ndjson"));
        let mut ndjson = String::new();
        for row in &rows {
            if let Ok(line) = serde_json::to_string(row) {
                ndjson.push_str(&line);
                ndjson.push('\n');
            }
        }
        std::fs::write(&data_file_path, ndjson.as_bytes()).map_err(|e| e.to_string())?;

        let ts_ms = now_ns() / 1_000_000;
        let manifest_path = match format {
            LakehouseFormat::Iceberg => {
                let p = meta_dir.join(format!("v{batch_num}.metadata.json"));
                let iceberg_meta = json!({
                    "format-version": 2,
                    "table-uuid": table_uuid,
                    "location": table_dir.display().to_string(),
                    "last-updated-ms": ts_ms,
                    "current-snapshot-id": batch_num,
                    "schemas": [{
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [
                            { "id": 1, "name": "event_id", "required": true, "type": "string" },
                            { "id": 2, "name": "event_type", "required": true, "type": "string" },
                            { "id": 3, "name": "namespace", "required": true, "type": "string" },
                            { "id": 4, "name": "stream", "required": true, "type": "string" },
                            { "id": 5, "name": "time_ns", "required": true, "type": "long" },
                            { "id": 6, "name": "payload", "required": false, "type": "string" }
                        ]
                    }],
                    "snapshots": [{
                        "snapshot-id": batch_num,
                        "timestamp-ms": ts_ms,
                        "summary": {
                            "operation": "append",
                            "added-records": rows.len().to_string(),
                            "added-data-files": "1",
                            "data-file": data_file_path.display().to_string()
                        }
                    }]
                });
                let bytes = serde_json::to_vec_pretty(&iceberg_meta).map_err(|e| e.to_string())?;
                std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                Some(p.display().to_string())
            }
            LakehouseFormat::Lance => {
                let p = meta_dir.join(format!("v{batch_num}.lance-manifest.json"));
                let lance_meta = json!({
                    "format": "lance-interchange-v1",
                    "dataset_uuid": table_uuid,
                    "version": batch_num,
                    "timestamp_ms": ts_ms,
                    "record_count": rows.len(),
                    "data_file": data_file_path.display().to_string(),
                    "vector_ready": true,
                    "schema": ["event_id", "event_type", "namespace", "stream", "time_ns", "payload"]
                });
                let bytes = serde_json::to_vec_pretty(&lance_meta).map_err(|e| e.to_string())?;
                std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                Some(p.display().to_string())
            }
            LakehouseFormat::Ndjson => None,
        };

        {
            let mut guard = self.connectors.write().await;
            if let Some(c) = guard.get_mut(connector_id) {
                c.record.flushed_batches = batch_num;
                c.record.last_manifest_path.clone_from(&manifest_path);
            }
        }

        Ok(LakehouseFlushResult {
            connector_id: connector_id.to_owned(),
            records_written: rows.len(),
            snapshot_id: batch_num,
            data_file: data_file_path.display().to_string(),
            manifest_file: manifest_path,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_chaskidb_sink(
        &self,
        ns: &str,
        env: &CloudEventEnvelope,
        payload: &Value,
        entity_kind: &str,
        id_field: Option<&str>,
        label_field: Option<&str>,
        content_field: Option<&str>,
        auto_chunk: bool,
        edge_from_field: Option<&str>,
        edge_relation: Option<&str>,
    ) -> bool {
        let node_id = id_field
            .and_then(|f| payload.get(f).and_then(Value::as_str))
            .map_or_else(|| env.id.clone(), str::to_owned);
        let label = label_field
            .and_then(|f| payload.get(f).and_then(Value::as_str))
            .map_or_else(|| node_id.clone(), str::to_owned);
        let content = content_field
            .and_then(|f| payload.get(f).and_then(Value::as_str))
            .map_or_else(|| payload.to_string(), str::to_owned);

        let res = if auto_chunk {
            self.chaskidb
                .ingest_document(IngestDocumentRequest {
                    id: node_id.clone(),
                    namespace: ns.to_owned(),
                    title: label,
                    text: content,
                    chunk_size: 600,
                    chunk_overlap: 100,
                    properties: payload.clone(),
                })
                .await
                .is_ok()
        } else {
            self.chaskidb
                .upsert_node(UpsertNodeRequest {
                    id: node_id.clone(),
                    namespace: ns.to_owned(),
                    kind: entity_kind.to_owned(),
                    label,
                    content,
                    embedding: None,
                    properties: payload.clone(),
                    valid_from_ns: None,
                    valid_to_ns: None,
                })
                .await
                .is_ok()
        };

        if res
            && let Some(from_f) = edge_from_field
            && let Some(from_id) = payload.get(from_f).and_then(Value::as_str)
        {
            let rel = edge_relation.unwrap_or("RELATED_TO").to_owned();
            let _ = self
                .chaskidb
                .upsert_edge(UpsertEdgeRequest {
                    id: String::new(),
                    namespace: ns.to_owned(),
                    from_id: from_id.to_owned(),
                    to_id: node_id,
                    relation: rel,
                    weight: 1.0,
                    properties: json!({ "source_event_id": env.id }),
                    valid_from_ns: None,
                    valid_to_ns: None,
                })
                .await;
        }
        res
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_graphrag_enricher(
        &self,
        ns: &str,
        env: &CloudEventEnvelope,
        payload: &Value,
        target_stream: &str,
        query_field: &str,
        top_k: usize,
        max_hops: usize,
        max_tokens: usize,
    ) -> bool {
        let query = payload
            .get(query_field)
            .and_then(Value::as_str)
            .map_or_else(|| payload.to_string(), str::to_owned);

        let rag = self
            .chaskidb
            .graphrag(GraphRagRequest {
                namespace: ns.to_owned(),
                query,
                query_embedding: None,
                metric: DistanceMetric::Cosine,
                filters: Vec::new(),
                top_k,
                max_hops,
                relations: Vec::new(),
                use_ppr: true,
                mmr_lambda: Some(0.7),
                max_tokens,
                at_time_ns: None,
                traceparent: env.traceparent.clone(),
            })
            .await;

        let mut enriched = match payload.clone() {
            Value::Object(map) => map,
            other => {
                let mut m = serde_json::Map::new();
                m.insert("original".to_owned(), other);
                m
            }
        };
        enriched.insert(
            "_chaskidb_context".to_owned(),
            json!({
                "context_text": rag.context_text,
                "estimated_tokens": rag.estimated_tokens,
                "expanded_nodes": rag.trace.expanded_nodes,
                "expanded_edges": rag.trace.expanded_edges,
                "latency_ms": rag.trace.latency_ms,
            }),
        );

        if self.broker.get_stream(ns, target_stream).await.is_err() {
            let mut cfg = StreamConfig::new(ns, target_stream);
            cfg.schemaless = true;
            let _ = self.broker.create_stream(cfg);
        }

        let Ok(bytes) = serde_json::to_vec(&Value::Object(enriched)) else {
            return false;
        };

        let out_env = CloudEventEnvelope {
            id: Uuid::now_v7().to_string(),
            source: "chaski://connect/graphrag-enricher".to_owned(),
            event_type: format!("{}.enriched", env.event_type),
            datacontenttype: "application/json".to_owned(),
            partition_key: env.partition_key.clone(),
            correlation_id: env.correlation_id.clone(),
            causation_id: env.id.clone(),
            traceparent: env.traceparent.clone(),
            payload: bytes.into(),
            time_ns: now_ns(),
            ..Default::default()
        };

        self.broker
            .publish(ns, target_stream, out_env)
            .await
            .is_ok()
    }

    async fn record_outcome(&self, conn_id: &str, ok: bool) {
        let mut guard = self.connectors.write().await;
        if let Some(c) = guard.get_mut(conn_id) {
            if ok {
                c.record.processed_events = c.record.processed_events.saturating_add(1);
            } else {
                c.record.error_count = c.record.error_count.saturating_add(1);
            }
        }
    }
}

fn matches_filter(filter: Option<&str>, event_type: &str) -> bool {
    let Some(pat) = filter else {
        return true;
    };
    if let Some(prefix) = pat.strip_suffix('*') {
        event_type.starts_with(prefix)
    } else {
        event_type == pat
    }
}

fn sanitize_table_name(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .collect();
    let trimmed = cleaned.trim_matches('.');
    if trimmed.is_empty() || trimmed.contains("..") {
        "default".to_owned()
    } else {
        trimmed.to_owned()
    }
}

#[derive(Clone)]
struct ConnectState {
    engine: Arc<ConnectorEngine>,
}

/// Builds the `/admin/v1/connectors/*` Axum router.
pub fn build_connect_router(engine: Arc<ConnectorEngine>) -> Router {
    let state = ConnectState { engine };
    Router::new()
        .route(
            "/admin/v1/connectors",
            get(list_connectors).post(create_connector),
        )
        .route("/admin/v1/connectors/{id}", delete(delete_connector))
        .route("/admin/v1/connectors/{id}/flush", post(flush_connector))
        .with_state(state)
}

async fn list_connectors(State(state): State<ConnectState>) -> Json<Value> {
    let connectors = state.engine.list().await;
    Json(json!({ "connectors": connectors }))
}

async fn create_connector(
    State(state): State<ConnectState>,
    Json(req): Json<CreateConnectorRequest>,
) -> Result<(StatusCode, Json<Value>), Response> {
    state
        .engine
        .create(req)
        .await
        .map(|rec| {
            (
                StatusCode::CREATED,
                Json(serde_json::to_value(rec).unwrap_or_default()),
            )
        })
        .map_err(|msg| (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response())
}

async fn delete_connector(
    State(state): State<ConnectState>,
    AxumPath(id): AxumPath<String>,
) -> impl IntoResponse {
    let deleted = state.engine.delete(&id).await;
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    (status, Json(json!({ "deleted": deleted })))
}

async fn flush_connector(
    State(state): State<ConnectState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, Response> {
    state
        .engine
        .flush(&id)
        .await
        .map(|res| Json(serde_json::to_value(res).unwrap_or_default()))
        .map_err(|msg| (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response())
}
