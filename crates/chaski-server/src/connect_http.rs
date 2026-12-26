//! **Chaski Connect** (`#171`): Pluggable Stream Connectors for Streaming RAG,
//! Stream-Graph Enrichment, and Apache Iceberg / Lance Lakehouse Micro-Batch Sinks.
//!
//! - `GET /admin/v1/connectors` — List active connectors & live counters
//! - `POST /admin/v1/connectors` — Register a `chaskidb_sink`, `graphrag_enricher`, or `lakehouse_sink`
//! - `DELETE /admin/v1/connectors/{id}` — Remove a connector
//! - `POST /admin/v1/connectors/{id}/flush` — Force-flush buffered micro-batches (for `lakehouse_sink`)

use std::collections::HashMap;
use std::fs::File;
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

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
    /// Set after a failed write. Until then, new events do not start another attempt.
    retry_at: Option<Instant>,
}

/// Events that a `lakehouse_sink` keeps in memory while its table cannot be written.
const MAX_BUFFERED: usize = if cfg!(test) { 200 } else { 10_000 };

/// Pause after a failed write. An attempt formats the whole buffer inside a publish request.
const RETRY_PAUSE: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 1000 });

/// Engine managing pluggable Chaski Connect stream connectors.
#[derive(Debug)]
pub struct ConnectorEngine {
    broker: Arc<Broker>,
    chaskidb: Arc<ChaskiDb>,
    lakehouse_root: PathBuf,
    connectors: RwLock<HashMap<String, StoredConnector>>,
    /// Held while a table is written: two connectors can share one.
    writing: Mutex<()>,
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
            writing: Mutex::default(),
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
                retry_at: None,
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
                    self.add_row(&conn_id, row, batch_size).await;
                }
            }
        }
    }

    async fn add_row(&self, conn_id: &str, row: Value, batch_size: usize) {
        self.flush_if_due(conn_id, MAX_BUFFERED).await;
        {
            let mut guard = self.connectors.write().await;
            let Some(c) = guard.get_mut(conn_id) else {
                return;
            };
            if c.buffer.len() >= MAX_BUFFERED {
                c.record.error_count = c.record.error_count.saturating_add(1);
                return;
            }
            c.buffer.push(row);
            c.record.processed_events = c.record.processed_events.saturating_add(1);
            c.record.buffered_events = c.buffer.len();
        }
        self.flush_if_due(conn_id, batch_size.clamp(1, MAX_BUFFERED))
            .await;
    }

    /// Writes the buffer if it has at least `rows` rows and no write failed a moment ago.
    async fn flush_if_due(&self, conn_id: &str, rows: usize) {
        let due = self.connectors.read().await.get(conn_id).is_some_and(|c| {
            c.buffer.len() >= rows && c.retry_at.is_none_or(|at| Instant::now() >= at)
        });
        if due {
            let _ = self.flush(conn_id).await;
        }
    }

    /// Force-flushes a `lakehouse_sink` connector's buffered records to disk along with
    /// an Apache Iceberg v2 or Lance-compatible metadata manifest. If this fails, the records
    /// stay in the buffer for the next flush.
    ///
    /// # Errors
    /// Returns an error string if the connector is missing, not a lakehouse sink, or I/O fails.
    pub async fn flush(&self, connector_id: &str) -> Result<LakehouseFlushResult, String> {
        let (batch, rows) = {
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
            let batch = LakehouseBatch {
                table_dir: self
                    .lakehouse_root
                    .join(sanitize_table_name(&stored.record.namespace))
                    .join(sanitize_table_name(table_name)),
                format: *format,
                table_uuid: stored.table_uuid.clone(),
            };
            stored.record.buffered_events = 0;
            (batch, std::mem::take(&mut stored.buffer))
        };

        let written = {
            let _writing = self.writing.lock().unwrap_or_else(PoisonError::into_inner);
            batch.write(&rows)
        };
        let mut guard = self.connectors.write().await;
        let stored = guard.get_mut(connector_id);
        match written {
            Ok((snapshot_id, data_file, manifest_file)) => {
                if let Some(c) = stored {
                    c.retry_at = None;
                    c.record.flushed_batches = c.record.flushed_batches.saturating_add(1);
                    c.record.last_manifest_path.clone_from(&manifest_file);
                }
                Ok(LakehouseFlushResult {
                    connector_id: connector_id.to_owned(),
                    records_written: rows.len(),
                    snapshot_id,
                    data_file,
                    manifest_file,
                })
            }
            Err(err) => {
                if let Some(c) = stored {
                    c.retry_at = Some(Instant::now() + RETRY_PAUSE);
                    c.buffer.splice(0..0, rows);
                    c.record.buffered_events = c.buffer.len();
                    c.record.error_count = c.record.error_count.saturating_add(1);
                }
                Err(err.to_string())
            }
        }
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

/// Where and how one table of a `lakehouse_sink` is written.
struct LakehouseBatch {
    table_dir: PathBuf,
    format: LakehouseFormat,
    table_uuid: String,
}

impl LakehouseBatch {
    /// Writes `rows` as the next batch of the table. Returns its number, data file and manifest.
    fn write(&self, rows: &[Value]) -> std::io::Result<(u64, String, Option<String>)> {
        let data_dir = self.table_dir.join("data");
        let meta_dir = self.table_dir.join("metadata");
        std::fs::create_dir_all(&data_dir)?;
        std::fs::create_dir_all(&meta_dir)?;
        let mut ndjson = Vec::new();
        for row in rows {
            serde_json::to_writer(&mut ndjson, row)?;
            ndjson.push(b'\n');
        }

        let number = self.next_number(&data_dir, &meta_dir)?;
        let data_file = data_dir.join(format!("part-{number:05}.ndjson"));
        let mut file = File::create_new(&data_file)?;
        let written = file
            .write_all(&ndjson)
            .and_then(|()| self.write_manifest(&meta_dir, number, &data_file, rows.len()));
        match written {
            Ok(manifest) => Ok((number, data_file.display().to_string(), manifest)),
            Err(err) => {
                // The rows go into a later batch, so they must not stay here as well.
                let _ = std::fs::remove_file(&data_file);
                Err(err)
            }
        }
    }

    /// Returns a number that no batch of this table had, even if a loader took the files away.
    fn next_number(&self, data_dir: &Path, meta_dir: &Path) -> std::io::Result<u64> {
        let counter = self.table_dir.join("last-batch");
        let last = match std::fs::read_to_string(&counter) {
            Ok(text) => text.trim().parse().unwrap_or(0),
            Err(err) if err.kind() == ErrorKind::NotFound => 0,
            Err(err) => return Err(err),
        };
        // Tables of earlier versions have no counter.
        let number = last
            .max(highest_number(data_dir, "part-")?)
            .max(highest_number(meta_dir, "v")?)
            + 1;
        let next = self.table_dir.join("last-batch.new");
        std::fs::write(&next, number.to_string())?;
        std::fs::rename(&next, &counter)?;
        Ok(number)
    }

    fn write_manifest(
        &self,
        meta_dir: &Path,
        batch_num: u64,
        data_file: &Path,
        records: usize,
    ) -> std::io::Result<Option<String>> {
        let ts_ms = now_ns() / 1_000_000;
        let (name, manifest) = match self.format {
            LakehouseFormat::Iceberg => (
                format!("v{batch_num}.metadata.json"),
                json!({
                    "format-version": 2,
                    "table-uuid": self.table_uuid,
                    "location": self.table_dir.display().to_string(),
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
                            "added-records": records.to_string(),
                            "added-data-files": "1",
                            "data-file": data_file.display().to_string()
                        }
                    }]
                }),
            ),
            LakehouseFormat::Lance => (
                format!("v{batch_num}.lance-manifest.json"),
                json!({
                    "format": "lance-interchange-v1",
                    "dataset_uuid": self.table_uuid,
                    "version": batch_num,
                    "timestamp_ms": ts_ms,
                    "record_count": records,
                    "data_file": data_file.display().to_string(),
                    "vector_ready": true,
                    "schema": ["event_id", "event_type", "namespace", "stream", "time_ns", "payload"]
                }),
            ),
            LakehouseFormat::Ndjson => return Ok(None),
        };
        let path = meta_dir.join(name);
        let manifest = serde_json::to_vec_pretty(&manifest)?;
        let written = File::create_new(&path).and_then(|mut file| file.write_all(&manifest));
        if let Err(err) = written {
            if err.kind() != ErrorKind::AlreadyExists {
                let _ = std::fs::remove_file(&path);
            }
            return Err(err);
        }
        Ok(Some(path.display().to_string()))
    }
}

/// The highest batch number in the file names of `dir`, such as `part-00007.ndjson`.
fn highest_number(dir: &Path, prefix: &str) -> std::io::Result<u64> {
    let mut highest = 0;
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let number = name
            .to_str()
            .and_then(|n| n.strip_prefix(prefix)?.split_once('.')?.0.parse().ok());
        highest = highest.max(number.unwrap_or(0));
    }
    Ok(highest)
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn engine(dir: &Path) -> ConnectorEngine {
        let broker = Broker::open(dir.join("data")).unwrap();
        let db = Arc::new(ChaskiDb::open(&dir.join("chaskidb.redb"), None).unwrap());
        ConnectorEngine::new(broker, db, dir)
    }

    async fn sink(engine: &ConnectorEngine, id: &str) {
        let request = json!({
            "id": id, "source_stream": "orders", "kind": "lakehouse_sink", "table_name": "orders"
        });
        let request = serde_json::from_value(request).unwrap();
        engine.create(request).await.unwrap();
    }

    async fn send(engine: &ConnectorEngine, id: &str) {
        let event = CloudEventEnvelope {
            id: id.into(),
            payload: b"{}".to_vec().into(),
            ..CloudEventEnvelope::default()
        };
        engine.on_event("default", "orders", &event).await;
    }

    fn stored_ids(dir: &Path) -> Vec<String> {
        let data = dir.join("lakehouse/default/orders/data");
        let mut ids = Vec::new();
        for file in std::fs::read_dir(data).unwrap() {
            for line in std::fs::read_to_string(file.unwrap().path())
                .unwrap()
                .lines()
            {
                let row: Value = serde_json::from_str(line).unwrap();
                ids.push(row["event_id"].as_str().unwrap().to_owned());
            }
        }
        ids.sort();
        ids
    }

    #[tokio::test]
    async fn batches_of_earlier_runs_and_other_connectors_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let first = engine(dir.path());
        sink(&first, "a").await;
        send(&first, "e1").await;
        assert_eq!(first.flush("a").await.unwrap().snapshot_id, 1);
        // A new engine starts without connectors, as after a restart.
        let next = ConnectorEngine::new(
            Arc::clone(&first.broker),
            Arc::clone(&first.chaskidb),
            dir.path(),
        );
        sink(&next, "a").await;
        sink(&next, "b").await;
        send(&next, "e2").await;
        assert_eq!(next.flush("a").await.unwrap().snapshot_id, 2);
        assert_eq!(next.flush("b").await.unwrap().snapshot_id, 3);
        assert_eq!(stored_ids(dir.path()), ["e1", "e2", "e2"]);
    }

    #[tokio::test]
    async fn a_failed_flush_keeps_its_events() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        sink(&engine, "a").await;
        send(&engine, "e1").await;
        // A file where the table directory belongs makes the write fail.
        let blocked = dir.path().join("lakehouse");
        std::fs::write(&blocked, "").unwrap();
        assert!(engine.flush("a").await.is_err());
        assert_eq!(engine.list().await[0].buffered_events, 1);
        std::fs::remove_file(&blocked).unwrap();
        send(&engine, "e2").await;
        assert_eq!(engine.flush("a").await.unwrap().records_written, 2);
        assert_eq!(stored_ids(dir.path()), ["e1", "e2"]);
    }

    #[tokio::test]
    async fn a_full_buffer_is_written_once_the_table_can_be() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        sink(&engine, "a").await;
        let blocked = dir.path().join("lakehouse");
        std::fs::write(&blocked, "").unwrap();
        for n in 0..=MAX_BUFFERED {
            send(&engine, &format!("e{n:03}")).await;
        }
        assert_eq!(engine.list().await[0].buffered_events, MAX_BUFFERED);
        // The last event of the loop found no room.
        let errors = engine.list().await[0].error_count;
        std::fs::remove_file(&blocked).unwrap();
        tokio::time::sleep(RETRY_PAUSE).await;
        send(&engine, "next").await;
        let sink = &engine.list().await[0];
        assert_eq!((sink.buffered_events, sink.error_count), (1, errors));
        assert_eq!(stored_ids(dir.path()).len(), MAX_BUFFERED);
    }

    #[tokio::test]
    async fn a_table_that_cannot_be_written_is_not_tried_for_every_event() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        sink(&engine, "a").await;
        std::fs::write(dir.path().join("lakehouse"), "").unwrap();
        let started = Instant::now();
        for n in 0..MAX_BUFFERED {
            send(&engine, &format!("e{n:03}")).await;
        }
        // Nothing was dropped, so every error is a failed attempt.
        let attempts = u128::from(engine.list().await[0].error_count);
        let pauses = started.elapsed().as_millis() / RETRY_PAUSE.as_millis();
        assert!((1..=pauses + 1).contains(&attempts), "{attempts} attempts");
    }

    /// A loader moves or deletes the files that it has read.
    #[tokio::test]
    async fn numbers_are_not_used_again_when_files_are_taken_away() {
        let dir = tempfile::tempdir().unwrap();
        let first = engine(dir.path());
        let restarted = ConnectorEngine::new(
            Arc::clone(&first.broker),
            Arc::clone(&first.chaskidb),
            dir.path(),
        );
        for (number, engine) in [(1, &first), (2, &first), (3, &restarted)] {
            sink(engine, "a").await;
            send(engine, "e").await;
            let written = engine.flush("a").await.unwrap();
            assert_eq!(written.snapshot_id, number);
            std::fs::remove_file(written.data_file).unwrap();
            std::fs::remove_file(written.manifest_file.unwrap()).unwrap();
        }
    }
}
