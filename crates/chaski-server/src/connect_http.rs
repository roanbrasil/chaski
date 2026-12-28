//! **Chaski Connect** (`#171`): Pluggable Stream Connectors for Streaming RAG,
//! Stream-Graph Enrichment, and Apache Iceberg / Lance Lakehouse Micro-Batch Sinks.
//!
//! - `GET /admin/v1/connectors` — List active connectors & live counters
//! - `POST /admin/v1/connectors` — Register a `chaskidb_sink`, `graphrag_enricher`, or `lakehouse_sink`
//! - `DELETE /admin/v1/connectors/{id}` — Remove a connector
//! - `POST /admin/v1/connectors/{id}/flush` — Write the waiting events now (for `lakehouse_sink`)
//!
//! A connector reads the log of its source stream, so it sees every event, whoever published it.
//! The consumer group `connect:<id>` keeps its position.

use std::collections::HashMap;
use std::fs::File;
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::{Mutex, OnceLock, PoisonError};

use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chaski_core::runner::{self, Failure, Pass, Source, Worker};
use chaski_core::{
    Broker, BrokerError, BrokerResult, Durable, Registry, normalize_namespace, now_ns,
};
use chaski_db::{
    CHASKIDB_AUDIT_STREAM, ChaskiDb, DbError, DistanceMetric, GraphRagRequest,
    IngestDocumentRequest, UpsertEdgeRequest, UpsertNodeRequest,
};
use chaski_log::StreamId;
use chaski_proto::v1::CloudEventEnvelope;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, OwnedMutexGuard};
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
        /// A file is written once this many events wait (defaults to `100`, clamped to `1..=10_000`).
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
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// Events stored after the position of the connector. Its filter can still skip some.
    pub buffered_events: u64,
    /// Events that can never be worked on. They are in the dead letters of the source stream.
    #[serde(default)]
    pub rejected_count: u64,
    /// Events that retention removed before the connector read them, or that it cannot read.
    #[serde(default)]
    pub missed_count: u64,
    /// Why the connector is waiting to try an event again.
    #[serde(default)]
    pub last_error: Option<String>,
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
    /// Number of records written in this batch. With `0` there is no new file.
    pub records_written: usize,
    /// Snapshot / batch sequence number.
    pub snapshot_id: u64,
    /// Written data file path.
    pub data_file: String,
    /// Written Iceberg/Lance manifest path, if applicable.
    pub manifest_file: Option<String>,
}

/// A connector as it is saved.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredConnector {
    record: ConnectorRecord,
    table_uuid: String,
}

impl StoredConnector {
    fn source(&self) -> Source {
        Source {
            stream: StreamId::new(&self.record.namespace, &self.record.source_stream),
            group: format!("connect:{}", self.record.id),
        }
    }
}

/// Events that went through this many pipes and enrichers are not enriched again.
const MAX_HOPS: u32 = 8;

/// Engine managing pluggable Chaski Connect stream connectors.
#[derive(Debug)]
pub struct ConnectorEngine {
    broker: Arc<Broker>,
    chaskidb: Arc<ChaskiDb>,
    lakehouse_root: PathBuf,
    connectors: Registry<StoredConnector>,
    created: Arc<Notify>,
    /// One lock for each connector: a flush must not read the same events as the running pass.
    turns: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Held while a table is written: two connectors can share one.
    writing: Mutex<()>,
}

impl ConnectorEngine {
    /// Creates a new [`ConnectorEngine`] rooted at `data_dir/lakehouse`.
    #[must_use]
    pub fn new(broker: Arc<Broker>, chaskidb: Arc<ChaskiDb>, data_dir: &Path) -> Self {
        Self {
            broker,
            chaskidb,
            lakehouse_root: data_dir.join("lakehouse"),
            connectors: Registry::default(),
            created: Arc::default(),
            turns: Mutex::default(),
            writing: Mutex::default(),
        }
    }

    /// Restores the connectors saved in `durable` and keeps it up to date.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if saved connectors cannot be read.
    pub fn with_durable(mut self, durable: Durable) -> BrokerResult<Self> {
        self.connectors = Registry::open(durable)?;
        Ok(self)
    }

    /// Starts to work on events, until the engine is dropped. Call it once.
    pub fn start(self: &Arc<Self>) {
        runner::supervise(
            self,
            Arc::clone(&self.created),
            |engine| engine.connectors.read(|all| all.keys().cloned().collect()),
            Running::new,
        );
    }

    /// Registers a new stream connector. It works on the events stored from now on.
    ///
    /// # Errors
    /// Returns an error string if configuration parameters are invalid or cannot be saved.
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
        if req.source_stream == CHASKIDB_AUDIT_STREAM
            && !matches!(req.config, ConnectorConfig::LakehouseSink { .. })
        {
            // Its own work would give it new events for ever.
            return Err(format!(
                "only a lakehouse_sink can read '{CHASKIDB_AUDIT_STREAM}'"
            ));
        }

        let id = if req.id.trim().is_empty() {
            format!("conn-{}", Uuid::now_v7())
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
            rejected_count: 0,
            missed_count: 0,
            last_error: None,
            flushed_batches: 0,
            last_manifest_path: None,
        };
        let stored = StoredConnector {
            record: record.clone(),
            table_uuid: Uuid::now_v7().to_string(),
        };
        // A connector that replaces one of the same source goes on where that one stopped.
        let source = stored.source();
        let old = self.connectors.get(&id);
        if old.is_none_or(|old| old.source().stream != source.stream) {
            self.broker
                .start_at_end(&source)
                .await
                .map_err(|e| e.to_string())?;
        }
        self.connectors
            .change(|all| Ok(all.insert(id, stored)))
            .await
            .map_err(|e| e.to_string())?;
        self.created.notify_one();
        Ok(record)
    }

    /// Lists all registered connectors sorted by `id`.
    pub async fn list(&self) -> Vec<ConnectorRecord> {
        let mut all: Vec<StoredConnector> = self.connectors.read(|c| c.values().cloned().collect());
        all.sort_by(|a, b| a.record.id.cmp(&b.record.id));
        let mut out = Vec::with_capacity(all.len());
        for connector in all {
            let waiting = self.broker.waiting(&connector.source()).await;
            out.push(ConnectorRecord {
                buffered_events: waiting.unwrap_or(0),
                ..connector.record
            });
        }
        out
    }

    /// Deletes a connector by `id`.
    ///
    /// # Errors
    /// Returns [`BrokerError::ControlPlane`] if the deletion cannot be saved.
    pub async fn delete(&self, id: &str) -> BrokerResult<bool> {
        let deleted = self
            .connectors
            .change(|all| Ok(all.remove(id).is_some()))
            .await?;
        // A lock in use stays: a new connector with this ID has to wait for the same one.
        self.turns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|other, turn| other != id || Arc::strong_count(turn) > 1);
        Ok(deleted)
    }

    /// Writes the events that wait for a `lakehouse_sink` now, along with an Apache Iceberg v2 or
    /// Lance-compatible metadata manifest. If this fails, they are read again later.
    ///
    /// # Errors
    /// Returns an error string if the connector is missing, not a lakehouse sink, or I/O fails.
    pub async fn flush(self: &Arc<Self>, id: &str) -> Result<LakehouseFlushResult, String> {
        let stored = self
            .connectors
            .get(id)
            .ok_or_else(|| format!("connector '{id}' not found"))?;
        if !matches!(stored.record.config, ConnectorConfig::LakehouseSink { .. }) {
            return Err(format!("connector '{id}' is not a lakehouse_sink"));
        }
        let running = Running::new(Arc::clone(self), id.to_owned());
        let pass = runner::pass_now(&running)
            .await
            .map_err(|e| e.to_string())?;
        let written = running.held().written.take();
        match (written, pass.failed) {
            (Some(written), _) => Ok(written),
            (None, Some(err)) => Err(err),
            (None, None) => Ok(LakehouseFlushResult {
                connector_id: id.to_owned(),
                records_written: 0,
                snapshot_id: 0,
                data_file: String::new(),
                manifest_file: None,
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_chaskidb_sink(
        &self,
        connector_id: &str,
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
    ) -> Result<(), Failure> {
        let node_id = id_field
            .and_then(|f| payload.get(f).and_then(Value::as_str))
            .map_or_else(|| env.id.clone(), str::to_owned);
        let label = label_field
            .and_then(|f| payload.get(f).and_then(Value::as_str))
            .map_or_else(|| node_id.clone(), str::to_owned);
        let content = content_field
            .and_then(|f| payload.get(f).and_then(Value::as_str))
            .map_or_else(|| payload.to_string(), str::to_owned);

        if auto_chunk {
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
                .map_err(db_failure)?;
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
                .map_err(db_failure)?;
        }

        if let Some(from_f) = edge_from_field
            && let Some(from_id) = payload.get(from_f).and_then(Value::as_str)
        {
            let rel = edge_relation.unwrap_or("RELATED_TO").to_owned();
            let linked = self
                .chaskidb
                .upsert_edge(UpsertEdgeRequest {
                    // The same event has the same edge each time.
                    id: format!("connect:{connector_id}:{}", env.id),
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
            match linked {
                // The other node can be missing. The node of this event counts even so.
                Ok(_) | Err(DbError::NotFound(_)) => {}
                Err(err) => return Err(db_failure(err)),
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_graphrag_enricher(
        &self,
        connector_id: &str,
        ns: &str,
        env: &CloudEventEnvelope,
        payload: &Value,
        target_stream: &str,
        query_field: &str,
        top_k: usize,
        max_hops: usize,
        max_tokens: usize,
    ) -> Result<(), Failure> {
        if env.hop_count >= MAX_HOPS {
            return Ok(());
        }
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

        self.broker.ensure_stream(ns, target_stream).await?;

        let out_env = CloudEventEnvelope {
            // The same event has the same ID each time, so the broker recognizes a repetition.
            id: format!("connect:{connector_id}:{}", env.id),
            source: "chaski://connect/graphrag-enricher".to_owned(),
            event_type: format!("{}.enriched", env.event_type),
            datacontenttype: "application/json".to_owned(),
            partition_key: env.partition_key.clone(),
            correlation_id: env.correlation_id.clone(),
            causation_id: env.id.clone(),
            hop_count: env.hop_count.saturating_add(1),
            traceparent: env.traceparent.clone(),
            payload: Value::Object(enriched).to_string().into(),
            time_ns: now_ns(),
            ..Default::default()
        };

        match self.broker.publish(ns, target_stream, out_env).await {
            // The context can differ the second time. The first one counts.
            Ok(_) | Err(BrokerError::IdempotencyConflict { .. }) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

#[allow(clippy::needless_pass_by_value)] // for map_err
fn db_failure(err: DbError) -> Failure {
    match err {
        DbError::Storage(why) => Failure::Later(BrokerError::ControlPlane(why)),
        err => Failure::Never(BrokerError::InvalidArgument(err.to_string())),
    }
}

/// What a connector did in one pass.
#[derive(Debug, Default)]
struct Held {
    rows: Vec<Value>,
    worked: u64,
    written: Option<LakehouseFlushResult>,
}

/// One pass of a connector.
struct Running {
    engine: Arc<ConnectorEngine>,
    id: String,
    /// The connector of this pass. One that replaces it counts from the next pass.
    connector: OnceLock<StoredConnector>,
    held: Mutex<Held>,
}

impl Running {
    fn new(engine: Arc<ConnectorEngine>, id: String) -> Self {
        Self {
            engine,
            id,
            connector: OnceLock::new(),
            held: Mutex::default(),
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn work_on(&self, env: &CloudEventEnvelope) -> Result<(), Failure> {
        let Some(StoredConnector { record, .. }) = self.connector.get() else {
            return Ok(());
        };
        if !matches_filter(record.event_type_filter.as_deref(), &env.event_type) {
            return Ok(());
        }
        let ns = &record.namespace;
        let payload = serde_json::from_slice::<Value>(&env.payload)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&env.payload).into_owned()));
        match &record.config {
            ConnectorConfig::ChaskiDbSink {
                entity_kind,
                id_field,
                label_field,
                content_field,
                auto_chunk,
                edge_from_field,
                edge_relation,
            } => {
                self.engine
                    .handle_chaskidb_sink(
                        &self.id,
                        ns,
                        env,
                        &payload,
                        entity_kind,
                        id_field.as_deref(),
                        label_field.as_deref(),
                        content_field.as_deref(),
                        *auto_chunk,
                        edge_from_field.as_deref(),
                        edge_relation.as_deref(),
                    )
                    .await?;
            }
            ConnectorConfig::GraphRagEnricher {
                target_stream,
                query_field,
                top_k,
                max_hops,
                max_tokens,
            } => {
                self.engine
                    .handle_graphrag_enricher(
                        &self.id,
                        ns,
                        env,
                        &payload,
                        target_stream,
                        query_field,
                        *top_k,
                        *max_hops,
                        *max_tokens,
                    )
                    .await?;
            }
            ConnectorConfig::LakehouseSink { .. } => {
                let row = json!({
                    "event_id": env.id,
                    "event_type": env.event_type,
                    "source": env.source,
                    "namespace": ns,
                    "stream": record.source_stream,
                    "partition_key": env.partition_key,
                    "correlation_id": env.correlation_id,
                    "time_ns": env.time_ns,
                    "payload": payload,
                });
                self.held().rows.push(row);
            }
        }
        self.held().worked += 1;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Worker for Running {
    fn broker(&self) -> &Arc<Broker> {
        &self.engine.broker
    }

    async fn source(&self) -> BrokerResult<Option<Source>> {
        let connector = self.engine.connectors.get(&self.id);
        Ok(connector.map(|c| self.connector.get_or_init(|| c).source()))
    }

    fn batch(&self) -> usize {
        match self.connector.get() {
            Some(StoredConnector {
                record:
                    ConnectorRecord {
                        config: ConnectorConfig::LakehouseSink { batch_size, .. },
                        ..
                    },
                ..
            }) => (*batch_size).clamp(1, 10_000),
            _ => 1,
        }
    }

    fn holds(&self) -> bool {
        let connector = self.connector.get();
        connector.is_some_and(|c| matches!(c.record.config, ConnectorConfig::LakehouseSink { .. }))
    }

    async fn turn(&self) -> Option<OwnedMutexGuard<()>> {
        let turn = {
            let mut turns = self
                .engine
                .turns
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            Arc::clone(turns.entry(self.id.clone()).or_default())
        };
        Some(turn.lock_owned().await)
    }

    fn chunk(&self) -> usize {
        // Searches and indexing are slow. The events since the last saved position are repeated
        // after a crash.
        if self.holds() { 256 } else { 16 }
    }

    async fn work(
        &self,
        _partition: u32,
        events: Vec<(u64, CloudEventEnvelope)>,
    ) -> Result<(), (usize, Failure)> {
        for (at, (_, event)) in events.iter().enumerate() {
            self.work_on(event).await.map_err(|failure| (at, failure))?;
        }
        Ok(())
    }

    async fn store(&self) -> BrokerResult<()> {
        let rows = std::mem::take(&mut self.held().rows);
        let Some(StoredConnector { record, table_uuid }) = self.connector.get() else {
            return Ok(());
        };
        let ConnectorConfig::LakehouseSink {
            table_name, format, ..
        } = &record.config
        else {
            return Ok(());
        };
        if rows.is_empty() {
            return Ok(());
        }
        let batch = LakehouseBatch {
            table_dir: self
                .engine
                .lakehouse_root
                .join(sanitize_table_name(&record.namespace))
                .join(sanitize_table_name(table_name)),
            format: *format,
            table_uuid: table_uuid.clone(),
        };
        let records_written = rows.len();
        let engine = Arc::clone(&self.engine);
        let written = tokio::task::spawn_blocking(move || {
            let _writing = engine
                .writing
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            batch.write(&rows)
        });
        let (snapshot_id, data_file, manifest_file) = written
            .await
            .map_err(std::io::Error::other)
            .flatten()
            .map_err(|err| BrokerError::Log(err.into()))?;
        self.held().written = Some(LakehouseFlushResult {
            connector_id: self.id.clone(),
            records_written,
            snapshot_id,
            data_file,
            manifest_file,
        });
        Ok(())
    }

    fn finished(&self, pass: Result<&Pass, &BrokerError>) {
        let held = self.held();
        let Some(worked) = self.connector.get() else {
            return;
        };
        self.engine.connectors.note(&self.id, |stored| {
            if stored.table_uuid != worked.table_uuid {
                return; // It was replaced during the pass.
            }
            let record = &mut stored.record;
            if let Some(written) = &held.written {
                record.flushed_batches = record.flushed_batches.saturating_add(1);
                record.last_manifest_path.clone_from(&written.manifest_file);
            }
            let (rejected, failed) = match pass {
                Ok(pass) => {
                    record.processed_events = record.processed_events.saturating_add(held.worked);
                    record.missed_count = record.missed_count.saturating_add(pass.missed);
                    (pass.rejected, pass.failed.clone())
                }
                Err(err) => (0, Some(err.to_string())),
            };
            let new_failure = failed.is_some() && failed != record.last_error;
            record.rejected_count = record.rejected_count.saturating_add(rejected);
            record.error_count = record
                .error_count
                .saturating_add(rejected + u64::from(new_failure));
            record.last_error = failed;
        });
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
        let mut manifest = None;
        // The position of the connector is saved after this. The files have to be on disk before.
        let written = file
            .write_all(&ndjson)
            .and_then(|()| file.sync_all())
            .and_then(|()| {
                manifest = self.write_manifest(&meta_dir, number, &data_file, rows.len())?;
                // The directories above the table can be new as well, up to the data directory.
                let above = self.table_dir.ancestors().take(4);
                for dir in [data_dir.as_path(), &meta_dir].into_iter().chain(above) {
                    File::open(dir)?.sync_all()?;
                }
                Ok(())
            });
        if let Err(err) = written {
            // The rows go into a later batch, so they must not stay here as well.
            if let Some(manifest) = manifest {
                let _ = std::fs::remove_file(manifest);
            }
            let _ = std::fs::remove_file(&data_file);
            return Err(err);
        }
        Ok((number, data_file.display().to_string(), manifest))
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
        let mut file = File::create(&next)?;
        file.write_all(number.to_string().as_bytes())?;
        file.sync_all()?;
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
        let written = File::create_new(&path).and_then(|mut file| {
            file.write_all(&manifest)?;
            file.sync_all()
        });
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
) -> Response {
    let deleted = match state.engine.delete(&id).await {
        Ok(deleted) => deleted,
        Err(err) => return crate::http::HttpError(err).into_response(),
    };
    let status = if deleted {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    (status, Json(json!({ "deleted": deleted }))).into_response()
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
    use std::time::Duration;

    use chaski_core::RegistryStore;

    use super::*;

    #[derive(Debug, Default)]
    struct Memory(Mutex<HashMap<String, Vec<u8>>>);

    impl RegistryStore for Memory {
        fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
            Ok(self.0.lock().unwrap().get(key).cloned())
        }
        fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
            self.0.lock().unwrap().insert(key.into(), value.into());
            Ok(())
        }
    }

    /// An engine on the files and definitions of an earlier one, which must be dropped.
    async fn open(dir: &Path, store: &Arc<Memory>) -> Arc<ConnectorEngine> {
        let mut broker = Broker::open(dir.join("data"));
        for _ in 0..200 {
            if broker.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            broker = Broker::open(dir.join("data"));
        }
        let broker = broker.unwrap();
        for name in ["orders", "other"] {
            broker.ensure_stream("default", name).await.unwrap();
        }
        let db = Arc::new(ChaskiDb::open(&dir.join("chaskidb.redb"), None).unwrap());
        let engine = ConnectorEngine::new(broker, db, dir)
            .with_durable(Durable::new(store.clone(), "connectors"))
            .unwrap();
        Arc::new(engine)
    }

    async fn create(engine: &ConnectorEngine, request: Value) -> Result<ConnectorRecord, String> {
        engine
            .create(serde_json::from_value(request).unwrap())
            .await
    }

    async fn sink(engine: &ConnectorEngine, id: &str, batch: usize) {
        let request = json!({
            "id": id, "source_stream": "orders", "kind": "lakehouse_sink",
            "table_name": "orders", "batch_size": batch,
        });
        create(engine, request).await.unwrap();
    }

    async fn send(engine: &ConnectorEngine, id: &str, payload: Value) {
        let event = CloudEventEnvelope {
            id: id.into(),
            payload: payload.to_string().into(),
            ..CloudEventEnvelope::default()
        };
        let sent = engine.broker.publish("default", "orders", event);
        sent.await.unwrap();
    }

    fn stored_ids(dir: &Path) -> Vec<String> {
        let data = dir.join("lakehouse/default/orders/data");
        let mut ids = Vec::new();
        for file in std::fs::read_dir(data).into_iter().flatten() {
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

    async fn until(what: &str, done: impl AsyncFn() -> bool) {
        for _ in 0..500 {
            if done().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("never happened: {what}");
    }

    #[tokio::test]
    async fn a_sink_goes_on_after_a_restart_with_the_events_that_waited() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::default();
        {
            let engine = open(dir.path(), &store).await;
            engine.start();
            send(&engine, "before", json!({})).await;
            sink(&engine, "a", 3).await;
            send(&engine, "e1", json!({})).await;
            send(&engine, "e2", json!({})).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(engine.list().await[0].buffered_events, 2);
            assert_eq!(stored_ids(dir.path()).len(), 0);
        }
        let engine = open(dir.path(), &store).await;
        engine.start();
        assert_eq!(engine.list().await[0].buffered_events, 2);
        send(&engine, "e3", json!({})).await;
        until("a file with three events", async || {
            engine.list().await[0].processed_events == 3
        })
        .await;
        assert_eq!(stored_ids(dir.path()), ["e1", "e2", "e3"]);
        let sink = &engine.list().await[0];
        assert_eq!((sink.buffered_events, sink.flushed_batches), (0, 1));
    }

    #[tokio::test]
    async fn batches_of_earlier_runs_and_other_connectors_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::default();
        {
            let engine = open(dir.path(), &store).await;
            sink(&engine, "a", 100).await;
            send(&engine, "e1", json!({})).await;
            assert_eq!(engine.flush("a").await.unwrap().snapshot_id, 1);
        }
        let engine = open(dir.path(), &store).await;
        sink(&engine, "b", 100).await;
        send(&engine, "e2", json!({})).await;
        assert_eq!(engine.flush("a").await.unwrap().snapshot_id, 2);
        assert_eq!(engine.flush("b").await.unwrap().snapshot_id, 3);
        assert_eq!(engine.flush("b").await.unwrap().records_written, 0);
        assert_eq!(stored_ids(dir.path()), ["e1", "e2", "e2"]);
    }

    #[tokio::test]
    async fn a_table_that_cannot_be_written_loses_nothing_and_is_not_tried_all_the_time() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &Arc::default()).await;
        sink(&engine, "a", 1).await;
        // A file in place of the directory makes every write fail.
        let blocked = dir.path().join("lakehouse");
        std::fs::write(&blocked, "").unwrap();
        engine.start();
        for n in 0..100 {
            send(&engine, &format!("e{n:03}"), json!({})).await;
        }
        assert!(engine.flush("a").await.is_err());
        until("a failure", async || {
            engine.list().await[0].last_error.is_some()
        })
        .await;
        let sink = &engine.list().await[0];
        assert_eq!((sink.buffered_events, sink.error_count), (100, 1));
        std::fs::remove_file(&blocked).unwrap();
        until("everything stored", async || {
            engine.list().await[0].processed_events == 100
        })
        .await;
        assert_eq!(stored_ids(dir.path()).len(), 100);
        assert_eq!(engine.list().await[0].last_error, None);
    }

    #[tokio::test]
    async fn a_connector_that_is_replaced_during_a_pass_stores_what_it_read() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &Arc::default()).await;
        sink(&engine, "a", 100).await;
        let pass = Running::new(Arc::clone(&engine), "a".to_owned());
        let turn = pass.turn().await;
        assert!(pass.source().await.unwrap().is_some());
        let event = CloudEventEnvelope {
            id: "e1".to_owned(),
            ..CloudEventEnvelope::default()
        };
        pass.work_on(&event).await.unwrap();

        let other = json!({ "id": "a", "source_stream": "orders", "kind": "chaski_db_sink" });
        create(&engine, other).await.unwrap();
        pass.store().await.unwrap();
        pass.finished(Ok(&Pass::default()));
        assert_eq!(stored_ids(dir.path()), ["e1"]);
        assert_eq!(engine.list().await[0].processed_events, 0);

        // The same after a deletion. A new one has to wait for the pass.
        assert!(engine.delete("a").await.unwrap());
        sink(&engine, "a", 100).await;
        let short = Duration::from_millis(100);
        let early = tokio::time::timeout(short, engine.flush("a")).await;
        assert!(early.is_err());
        drop(turn);
        engine.flush("a").await.unwrap();
    }

    /// A loader moves or deletes the files that it has read.
    #[tokio::test]
    async fn numbers_are_not_used_again_when_files_are_taken_away() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::default();
        for number in 1..=3 {
            let engine = open(dir.path(), &store).await;
            sink(&engine, "a", 100).await;
            send(&engine, &format!("e{number}"), json!({})).await;
            let written = engine.flush("a").await.unwrap();
            assert_eq!(written.snapshot_id, number);
            std::fs::remove_file(written.data_file).unwrap();
            std::fs::remove_file(written.manifest_file.unwrap()).unwrap();
        }
    }

    /// The position was lost after the results were stored, as in a crash between the two.
    #[tokio::test]
    async fn events_that_are_read_again_have_one_result() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &Arc::default()).await;
        for request in [
            json!({ "id": "db", "kind": "chaski_db_sink", "edge_from_field": "parent" }),
            json!({ "id": "docs", "kind": "chaski_db_sink", "id_field": "doc", "auto_chunk": true }),
            json!({ "id": "rag", "kind": "graph_rag_enricher", "target_stream": "rich",
                    "query_field": "text" }),
        ] {
            let mut request = request;
            request["source_stream"] = json!("orders");
            create(&engine, request).await.unwrap();
        }
        let long = "words that fill several chunks ".repeat(60);
        send(&engine, "e1", json!({ "text": long, "doc": "d1" })).await;
        send(
            &engine,
            "e2",
            json!({ "text": "b", "doc": "d2", "parent": "e1" }),
        )
        .await;
        let mut edges = Vec::new();
        for _ in 0..2 {
            for id in ["db", "docs", "rag"] {
                let connector = Running::new(Arc::clone(&engine), id.to_owned());
                let pass = runner::pass_now(&connector).await.unwrap();
                assert_eq!((pass.rejected, pass.failed), (0, None), "{id}");
                let group = format!("connect:{id}");
                let reset = engine
                    .broker
                    .reset_cursor("default", "orders", &group, 0, 0);
                reset.await.unwrap();
            }
            edges.push(engine.chaskidb.stats().await.total_edges);
        }
        assert!(edges[0] > 1);
        assert_eq!(edges[0], edges[1]);
        let rich = engine.broker.read_events("default", "rich", 1, 10).await;
        assert_eq!(rich.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn an_event_without_text_goes_to_the_dead_letters() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &Arc::default()).await;
        engine.start();
        let request = json!({ "id": "docs", "source_stream": "orders", "kind": "chaski_db_sink",
                              "content_field": "text", "auto_chunk": true });
        create(&engine, request).await.unwrap();
        send(&engine, "empty", json!({ "text": "" })).await;
        send(&engine, "full", json!({ "text": "words" })).await;
        until("the second event", async || {
            engine.list().await[0].processed_events == 1
        })
        .await;
        assert_eq!(engine.list().await[0].rejected_count, 1);
        let dead = engine.broker.read_events("default", "orders.dlq", 1, 10);
        assert_eq!(dead.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_connector_cannot_feed_itself() {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &Arc::default()).await;
        let own = json!({ "source_stream": CHASKIDB_AUDIT_STREAM, "kind": "chaski_db_sink" });
        assert!(create(&engine, own).await.is_err());
        // Two enrichers that feed each other stop.
        engine.start();
        for (id, from, to) in [("a", "orders", "other"), ("b", "other", "orders")] {
            let request = json!({ "id": id, "source_stream": from, "kind": "graph_rag_enricher",
                                  "target_stream": to, "query_field": "q" });
            create(&engine, request).await.unwrap();
        }
        send(&engine, "e", json!({ "q": "x" })).await;
        let count = async || {
            let mut events = 0;
            for name in ["orders", "other"] {
                let read = engine.broker.read_events("default", name, 1, 500);
                events += read.await.unwrap().len();
            }
            events
        };
        until("the last hop", async || count().await == 9).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(count().await, 9);
    }
}
