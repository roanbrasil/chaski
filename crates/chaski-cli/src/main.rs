//! `chaski` CLI for running, inspecting, and operating a Chaski broker.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::Context;
use bytes::Bytes;
use chaski_client::{ChaskiClient, ClientError, ConnectOptions};
use chaski_proto::v1::StartPosition;
use chaski_schema::{
    AvroSchemaFormat, JsonSchemaFormat, ProtobufSchemaFormat, SchemaFormat, SchemaType,
};
use chaski_server::{ServerConfig, prepare_split_storage, run_version};
use clap::{Parser, Subcommand};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use reqwest::{Certificate, RequestBuilder, StatusCode};
use tokio_stream::StreamExt;
use tonic::Code;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "chaski", version, about = "Event broker built for AI agents")]
struct Cli {
    /// gRPC endpoint of the Chaski broker.
    #[arg(
        long,
        env = "CHASKI_ENDPOINT",
        default_value = "http://127.0.0.1:50051",
        global = true
    )]
    endpoint: String,

    /// HTTP / Schema Registry endpoint of the Chaski broker.
    #[arg(
        long,
        env = "CHASKI_HTTP_ENDPOINT",
        default_value = "http://127.0.0.1:8080",
        global = true
    )]
    http_endpoint: String,

    /// Target namespace.
    #[arg(
        short,
        long,
        env = "CHASKI_NAMESPACE",
        default_value = "default",
        global = true
    )]
    namespace: String,

    /// File with the API key or token for the broker. `CHASKI_TOKEN` can have the value itself.
    #[arg(long, env = "CHASKI_TOKEN_FILE", global = true)]
    token_file: Option<PathBuf>,

    /// File with the certificate authorities (PEM) to trust for `https` addresses, instead of those
    /// of the system.
    #[arg(long, env = "CHASKI_CA_FILE", global = true)]
    ca_file: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the single-binary Chaski server.
    Server {
        /// Optional TOML configuration file.
        #[arg(short, long, env = "CHASKI_CONFIG")]
        config: Option<PathBuf>,
        /// Data directory override.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// gRPC listen address override.
        #[arg(long)]
        grpc_addr: Option<SocketAddr>,
        /// HTTP/SSE/WS listen address override.
        #[arg(long)]
        http_addr: Option<SocketAddr>,
        /// Prepare empty data and metadata (`CHASKI_METADATA_DIR`) directories, then exit.
        #[arg(long, conflicts_with = "migrate_split_storage")]
        init_split_storage: bool,
        /// Copy a stopped single-directory installation into them, then exit.
        #[arg(long, value_name = "OLD_DATA_DIR")]
        migrate_split_storage: Option<PathBuf>,
    },
    /// Manage streams.
    Streams {
        #[command(subcommand)]
        action: StreamAction,
    },
    /// Inspect and manage consumer groups.
    Consumers {
        #[command(subcommand)]
        action: ConsumerAction,
    },
    /// Tail live events from a stream.
    Tail {
        /// Stream name.
        stream: String,
        /// Start from earliest recorded event instead of latest.
        #[arg(long)]
        from_beginning: bool,
    },
    /// Manage schemas and run CI compatibility/lint checks.
    Schema {
        #[command(subcommand)]
        action: SchemaAction,
    },
    /// Verify tamper-evident security audit logs.
    Audit {
        #[command(subcommand)]
        action: AuditAction,
    },
    /// Replay streams and compute regression diffs.
    Replay {
        #[command(subcommand)]
        action: ReplayAction,
    },
    /// Inspect and redrive Dead-Letter Queues (DLQ).
    Dlq {
        #[command(subcommand)]
        action: DlqAction,
    },
    /// Manage recurring event schedules and workflow timers.
    Schedule {
        #[command(subcommand)]
        action: ScheduleAction,
    },
    /// Query and filter events in a stream with JSON payload predicates and `group_by`.
    Query {
        /// Stream name.
        stream: String,
        /// Filter by `event_type`.
        #[arg(long)]
        event_type: Option<String>,
        /// Filter by sender.
        #[arg(long)]
        sender: Option<String>,
        /// Optional `group_by` field (e.g. `event_type`, `payload.category`).
        #[arg(long)]
        group_by: Option<String>,
        /// Maximum events to return.
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Manage event coalescing & debounce micro-batching windows.
    Window {
        #[command(subcommand)]
        action: WindowAction,
    },
    /// Manage scatter-gather / fan-in barriers.
    Gather {
        #[command(subcommand)]
        action: GatherAction,
    },
    /// Manage schema-guided self-correction / reflection policies.
    Reflection {
        #[command(subcommand)]
        action: ReflectionAction,
    },
    /// Run baseline-vs-candidate regression evaluations & CI release gates.
    Eval {
        #[command(subcommand)]
        action: EvalAction,
    },
    /// Manage outbound HTTP push webhook subscriptions.
    Webhook {
        #[command(subcommand)]
        action: WebhookAction,
    },
    /// Export and restore portable NDJSON stream snapshots.
    Snapshot {
        #[command(subcommand)]
        action: SnapshotAction,
    },
    /// Check a snapshot of a quorum cluster, or start a member from it.
    ClusterSnapshot {
        #[command(subcommand)]
        action: ClusterSnapshotAction,
    },
    /// Manage weighted canary / A/B version traffic-splitting policies.
    Canary {
        #[command(subcommand)]
        action: CanaryAction,
    },
}

#[derive(Debug, Subcommand)]
enum WebhookAction {
    /// List outbound webhook subscriptions.
    List,
    /// Create an outbound webhook push subscription.
    Create {
        source_stream: String,
        target_url: String,
        #[arg(long)]
        event_type: Option<String>,
        #[arg(long, default_value = "")]
        secret: String,
        #[arg(long, default_value_t = 3)]
        max_retries: u32,
    },
    /// Delete an outbound webhook subscription.
    Delete { id: String },
}

#[derive(Debug, Subcommand)]
enum SnapshotAction {
    /// Export stream events as portable NDJSON (stdout or `--out` file).
    Export {
        stream: String,
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Restore an NDJSON snapshot file into a stream.
    Restore {
        stream: String,
        #[arg(long)]
        file: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum ClusterSnapshotAction {
    /// Copy a snapshot from another member, or continue a copy that was interrupted.
    ///
    /// Reads the credential of an administrator from `CHASKI_ADMIN_TOKEN`.
    Fetch {
        /// HTTP address of the member, such as `https://member-2:8080`.
        #[arg(long)]
        from: String,
        /// Directory that receives the package.
        #[arg(long)]
        out: PathBuf,
        /// A snapshot that exists on the member. Without it, the member writes a new one.
        #[arg(long)]
        name: Option<String>,
    },
    /// Read the whole package and compare it with its manifest.
    Verify { package: PathBuf },
    /// Create the data of the member in `CHASKI_CLUSTER_NODE_ID` and `CHASKI_CLUSTER_PEERS`.
    ///
    /// Restore every member of a stopped cluster from the same package, or a single member only
    /// while all the others are running.
    Restore {
        package: PathBuf,
        /// Data directory without data of a quorum member.
        #[arg(long)]
        data_dir: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum CanaryAction {
    /// List canary traffic-splitting policies.
    List,
    /// Set weighted canary traffic split (JSON map of version -> weight).
    Set {
        capability: String,
        /// JSON object mapping agent versions to integer weights (e.g. `'{"1.0.0":80,"2.0.0":20}'`).
        #[arg(long)]
        weights: String,
    },
    /// Delete a canary policy for a capability.
    Delete { capability: String },
}

#[derive(Debug, Subcommand)]
enum WindowAction {
    /// List active coalescing windows.
    List,
    /// Create a coalescing window rule.
    Create {
        source_stream: String,
        target_stream: String,
        #[arg(long, default_value_t = 10)]
        max_events: usize,
        #[arg(long, default_value_t = 5000)]
        max_wait_ms: u64,
        #[arg(long, default_value_t = 0)]
        debounce_ms: u64,
        #[arg(long)]
        event_type: Option<String>,
    },
    /// Delete a coalescing window rule.
    Delete { id: String },
}

#[derive(Debug, Subcommand)]
enum GatherAction {
    /// List scatter-gather barriers.
    List,
    /// Open a new scatter-gather barrier.
    Create {
        target_stream: String,
        /// Comma-separated expected contributor IDs.
        #[arg(long)]
        contributors: String,
        #[arg(long, default_value_t = 30000)]
        timeout_ms: u64,
    },
    /// Inspect a scatter-gather barrier.
    Get { id: String },
}

#[derive(Debug, Subcommand)]
enum ReflectionAction {
    /// List schema reflection policies.
    List,
    /// Register a schema reflection policy for a stream.
    Create {
        source_stream: String,
        repair_stream: String,
        #[arg(long, default_value_t = 3)]
        max_repair_attempts: u32,
        #[arg(long)]
        dlq_stream: Option<String>,
    },
    /// Delete a schema reflection policy.
    Delete { source_stream: String },
}

#[derive(Debug, Subcommand)]
enum EvalAction {
    /// Compare a baseline stream against a candidate stream (exits non-zero if CI gate fails).
    Compare {
        #[arg(long)]
        baseline: String,
        #[arg(long)]
        candidate: String,
        #[arg(long, default_value = "")]
        name: String,
        #[arg(long)]
        event_type: Option<String>,
        #[arg(long = "ignore-field")]
        ignore_fields: Vec<String>,
        #[arg(long, default_value_t = 1.0)]
        min_pass_rate: f64,
    },
    /// List historical evaluation reports from `_sys.evals`.
    History {
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
}

#[derive(Debug, Subcommand)]
enum ScheduleAction {
    /// List recurring schedules.
    List,
    /// Create a recurring schedule.
    Create {
        /// Target stream.
        stream: String,
        /// Emitted event type.
        event_type: String,
        /// Cron or `@every` expression (e.g. `@every 30s`, `*/5 * * * *`).
        #[arg(long)]
        cron: Option<String>,
        /// Fixed interval in milliseconds.
        #[arg(long, default_value_t = 0)]
        interval_ms: u64,
        /// Optional JSON payload string.
        #[arg(long, default_value = "{}")]
        payload: String,
        /// Optional max firing count.
        #[arg(long)]
        max_runs: Option<u64>,
    },
    /// Pause a schedule.
    Pause { id: String },
    /// Resume a paused schedule.
    Resume { id: String },
    /// Trigger an immediate firing of a schedule.
    Trigger { id: String },
    /// Delete a schedule.
    Delete { id: String },
}

#[derive(Debug, Subcommand)]
enum AuditAction {
    /// Cryptographically verify the `_sys.audit.security` hash chain.
    Verify,
}

#[derive(Debug, Subcommand)]
enum ReplayAction {
    /// Compare a baseline stream against a replayed candidate stream.
    Diff {
        baseline_stream: String,
        candidate_stream: String,
    },
}

#[derive(Debug, Subcommand)]
enum DlqAction {
    /// Redrive dead-lettered events from `<stream>.dlq` back into `<stream>`.
    Redrive {
        stream: String,
        /// Optional consumer group filter.
        #[arg(long)]
        group: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum SchemaAction {
    /// Register a schema file under a subject.
    Register {
        subject: String,
        file: PathBuf,
        #[arg(short = 't', long, default_value = "JSON")]
        schema_type: String,
        #[arg(long, default_value = "")]
        owner: String,
    },
    /// List registered subjects.
    List,
    /// Fetch a schema version (default: latest).
    Get {
        subject: String,
        #[arg(default_value = "latest")]
        version: String,
    },
    /// Check compatibility of a candidate schema file against a subject.
    CheckCompat {
        subject: String,
        file: PathBuf,
        #[arg(short = 't', long, default_value = "JSON")]
        schema_type: String,
    },
    /// Diff two local schema files.
    Diff {
        old_file: PathBuf,
        new_file: PathBuf,
        #[arg(short = 't', long, default_value = "JSON")]
        schema_type: String,
    },
    /// Lint a local schema file for contract hygiene.
    Lint {
        file: PathBuf,
        #[arg(short = 't', long, default_value = "JSON")]
        schema_type: String,
    },
}

#[derive(Debug, Subcommand)]
enum StreamAction {
    /// Create a new stream.
    Create {
        name: String,
        #[arg(short, long, default_value_t = 1)]
        partitions: u32,
        #[arg(long, default_value_t = true)]
        schemaless: bool,
    },
    /// List streams in the namespace.
    List,
    /// Show details for a stream.
    Get { name: String },
    /// Delete a stream.
    Delete { name: String },
    /// Compact a stream by partition key.
    Compact { name: String },
    /// Publish a single message to a stream.
    Publish {
        stream: String,
        payload: String,
        #[arg(short = 't', long, default_value = "chaski.cli.message")]
        event_type: String,
        #[arg(short = 'k', long, default_value = "")]
        key: String,
    },
}

#[derive(Debug, Subcommand)]
enum ConsumerAction {
    /// List consumer groups on a stream.
    List { stream: String },
    /// Get details for a consumer group.
    Get { stream: String, group: String },
    /// Reset a consumer group's partition cursor.
    Reset {
        stream: String,
        group: String,
        #[arg(long, default_value_t = 0)]
        partition: u32,
        #[arg(long, default_value_t = 0)]
        sequence: u64,
    },
}

/// The HTTP address of the broker, with the credential for every request.
struct Http {
    base: String,
    client: reqwest::Client,
}

impl Http {
    fn new(endpoint: &str, options: &ConnectOptions) -> anyhow::Result<Self> {
        let mut headers = HeaderMap::new();
        if let Some(token) = &options.token {
            let mut value = HeaderValue::try_from(format!("Bearer {token}"))
                .context("the token has characters that a header cannot carry")?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        let mut client = reqwest::Client::builder().default_headers(headers);
        if let Some(pem) = &options.ca_certificates {
            client = client.tls_certs_only(Certificate::from_pem_bundle(pem)?);
        }
        Ok(Self {
            base: endpoint.trim_end_matches('/').to_owned(),
            client: client.build()?,
        })
    }

    fn get(&self, path: impl AsRef<str>) -> RequestBuilder {
        self.client.get(self.url(path))
    }

    fn post(&self, path: impl AsRef<str>) -> RequestBuilder {
        self.client.post(self.url(path))
    }

    fn delete(&self, path: impl AsRef<str>) -> RequestBuilder {
        self.client.delete(self.url(path))
    }

    fn url(&self, path: impl AsRef<str>) -> String {
        format!("{}{}", self.base, path.as_ref())
    }
}

const NO_ACCESS: &str = "the broker asks for a valid credential: \
    set CHASKI_TOKEN_FILE (or --token-file) to a file with it, or CHASKI_TOKEN to its value";

const NO_RIGHT: &str = "the credential is not valid, or it does not allow this command";

/// Sends `request`. An answer with an error status becomes an error, so that scripts notice it.
async fn accepted(request: RequestBuilder) -> anyhow::Result<reqwest::Response> {
    let response = request.send().await?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.text().await.unwrap_or_default();
    let error = anyhow::anyhow!("the broker answered {status}: {}", body.trim());
    Err(match status {
        StatusCode::UNAUTHORIZED => error.context(NO_ACCESS),
        StatusCode::FORBIDDEN => error.context(NO_RIGHT),
        _ => error,
    })
}

async fn answer(request: RequestBuilder) -> anyhow::Result<serde_json::Value> {
    Ok(accepted(request).await?.json().await?)
}

/// Reads the credential from `file` or `CHASKI_TOKEN`. It is not an argument, because other users
/// of the machine can see arguments.
fn read_token(file: Option<&Path>) -> anyhow::Result<Option<String>> {
    let token = match (file, std::env::var("CHASKI_TOKEN")) {
        (Some(_), Ok(_)) => anyhow::bail!("set CHASKI_TOKEN or a token file, not both"),
        (Some(path), Err(_)) => std::fs::read_to_string(path)
            .with_context(|| format!("cannot read the token file {}", path.display()))?,
        (None, Ok(token)) => token,
        (None, Err(std::env::VarError::NotPresent)) => return Ok(None),
        (None, Err(_)) => anyhow::bail!("CHASKI_TOKEN is not valid text"),
    };
    let token = token.trim();
    anyhow::ensure!(!token.is_empty(), "the token is empty");
    Ok(Some(token.to_owned()))
}

fn read_authorities(file: &Path) -> anyhow::Result<Vec<u8>> {
    let pem = std::fs::read(file)
        .with_context(|| format!("cannot read the certificate file {}", file.display()))?;
    let found = Certificate::from_pem_bundle(&pem).is_ok_and(|found| !found.is_empty());
    anyhow::ensure!(found, "{} has no PEM certificate", file.display());
    Ok(pem)
}

/// Connects over gRPC. The certificate authorities can be meant for the HTTP address only.
async fn connect(endpoint: &str, options: &ConnectOptions) -> anyhow::Result<ChaskiClient> {
    let mut options = options.clone();
    if !endpoint.starts_with("https:") {
        options.ca_certificates = None;
    }
    Ok(ChaskiClient::connect_with(endpoint, options).await?)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    run(Cli::parse()).await.map_err(|err| {
        let code = match err.downcast_ref::<ClientError>() {
            Some(ClientError::Rpc { code, .. }) => *code,
            _ => return err,
        };
        match code {
            Code::Unauthenticated => err.context(NO_ACCESS),
            Code::PermissionDenied => err.context(NO_RIGHT),
            _ => err,
        }
    })
}

#[allow(clippy::too_many_lines)]
async fn run(cli: Cli) -> anyhow::Result<()> {
    // The server does not use the credential of the client commands.
    let options = match cli.command {
        Commands::Server { .. } => ConnectOptions::default(),
        _ => ConnectOptions {
            token: read_token(cli.token_file.as_deref())?,
            ca_certificates: cli.ca_file.as_deref().map(read_authorities).transpose()?,
        },
    };
    let http = Http::new(&cli.http_endpoint, &options)?;

    match cli.command {
        Commands::Server {
            config,
            data_dir,
            grpc_addr,
            http_addr,
            init_split_storage,
            migrate_split_storage,
        } => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
                )
                .init();

            let (mut cfg, version) = ServerConfig::load_with_version(config.as_deref())?;
            if let Some(d) = data_dir {
                cfg.data_dir = d;
            }
            if init_split_storage || migrate_split_storage.is_some() {
                return prepare_split_storage(&cfg.data_dir, migrate_split_storage.as_deref());
            }
            if let Some(a) = grpc_addr {
                cfg.grpc_addr = a;
            }
            if let Some(a) = http_addr {
                cfg.http_addr = a;
            }
            run_version(cfg, version, chaski_server::shutdown_signal()).await?;
        }

        Commands::Streams { action } => {
            let mut client = connect(&cli.endpoint, &options).await?;
            match action {
                StreamAction::Create {
                    name,
                    partitions,
                    schemaless,
                } => {
                    let info = client
                        .create_stream(&cli.namespace, &name, partitions, schemaless)
                        .await?;
                    println!(
                        "Created stream {}/{} (partitions={})",
                        cli.namespace,
                        name,
                        info.config.map_or(partitions, |c| c.partitions)
                    );
                }
                StreamAction::List => {
                    let streams = client.list_streams(&cli.namespace).await?;
                    if streams.is_empty() {
                        println!("No streams in namespace '{}'.", cli.namespace);
                    } else {
                        for s in streams {
                            if let Some(cfg) = s.config {
                                println!(
                                    "{}/{}\tpartitions={}\tmessages={}\tbytes={}",
                                    cfg.namespace,
                                    cfg.name,
                                    cfg.partitions,
                                    s.total_messages,
                                    s.total_bytes
                                );
                            }
                        }
                    }
                }
                StreamAction::Get { name } => {
                    let s = client.get_stream(&cli.namespace, &name).await?;
                    println!("{s:#?}");
                }
                StreamAction::Delete { name } => {
                    let deleted = client.delete_stream(&cli.namespace, &name).await?;
                    println!("deleted={deleted}");
                }
                StreamAction::Compact { name } => {
                    let stats = client.compact_stream(&cli.namespace, &name).await?;
                    println!(
                        "compacted: records_removed={} bytes_reclaimed={}",
                        stats.records_removed, stats.bytes_reclaimed
                    );
                }
                StreamAction::Publish {
                    stream,
                    payload,
                    event_type,
                    key,
                } => {
                    let resp = client
                        .publish_payload(
                            &cli.namespace,
                            &stream,
                            event_type,
                            key,
                            Bytes::from(payload),
                        )
                        .await?;
                    println!(
                        "published id={} partition={} seq={} deduplicated={}",
                        resp.message_id, resp.partition, resp.sequence, resp.deduplicated
                    );
                }
            }
        }

        Commands::Consumers { action } => {
            let mut client = connect(&cli.endpoint, &options).await?;
            match action {
                ConsumerAction::List { stream } => {
                    let groups = client.list_consumer_groups(&cli.namespace, &stream).await?;
                    for g in groups {
                        println!(
                            "group={}\tin_flight={}\toffsets={:?}",
                            g.group, g.in_flight_count, g.committed_offsets
                        );
                    }
                }
                ConsumerAction::Get { stream, group } => {
                    let g = client
                        .get_consumer_group(&cli.namespace, &stream, &group)
                        .await?;
                    println!("{g:#?}");
                }
                ConsumerAction::Reset {
                    stream,
                    group,
                    partition,
                    sequence,
                } => {
                    let ok = client
                        .reset_cursor(&cli.namespace, &stream, &group, partition, sequence)
                        .await?;
                    println!("reset={ok}");
                }
            }
        }

        Commands::Tail {
            stream,
            from_beginning,
        } => {
            let mut client = connect(&cli.endpoint, &options).await?;
            let pos = if from_beginning {
                StartPosition::Earliest
            } else {
                StartPosition::Latest
            };
            let mut sub = client.subscribe(&cli.namespace, &stream, "", pos).await?;
            while let Some(item) = sub.next().await {
                let d = item?;
                if let Some(ev) = d.event {
                    let body = String::from_utf8_lossy(&ev.payload);
                    println!(
                        "[p{}:seq={}] id={} type={} key={} payload={}",
                        d.partition, d.sequence, ev.id, ev.event_type, ev.partition_key, body
                    );
                }
            }
        }

        Commands::Schema { action } => {
            handle_schema_action(&http, action).await?;
        }

        Commands::Audit { action } => match action {
            AuditAction::Verify => {
                let body = answer(http.get("/admin/v1/auth/audit/verify")).await?;
                println!("{}", serde_json::to_string_pretty(&body)?);
            }
        },

        Commands::Replay { action } => match action {
            ReplayAction::Diff {
                baseline_stream,
                candidate_stream,
            } => {
                let resp: serde_json::Value =
                    answer(http.post("/admin/v1/replay/diff").json(&serde_json::json!({
                        "namespace": cli.namespace,
                        "baseline_stream": baseline_stream,
                        "candidate_stream": candidate_stream,
                    })))
                    .await?;
                println!("{}", serde_json::to_string_pretty(&resp)?);
            }
        },

        Commands::Dlq { action } => match action {
            DlqAction::Redrive { stream, group } => {
                let resp: serde_json::Value = answer(
                    http.post(format!("/admin/v1/dlq/{}/{stream}/redrive", cli.namespace))
                        .json(&serde_json::json!({ "group": group })),
                )
                .await?;
                println!("{}", serde_json::to_string_pretty(&resp)?);
            }
        },

        Commands::Schedule { action } => {
            handle_schedule_action(&http, &cli.namespace, action).await?;
        }

        Commands::Query {
            stream,
            event_type,
            sender,
            group_by,
            limit,
        } => {
            let resp: serde_json::Value = answer(
                http.post(format!(
                    "/v1/namespaces/{}/streams/{stream}/query",
                    cli.namespace
                ))
                .json(&serde_json::json!({
                    "event_type": event_type,
                    "sender": sender,
                    "group_by": group_by,
                    "limit": limit,
                })),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }

        Commands::Window { action } => {
            handle_window_action(&http, &cli.namespace, action).await?;
        }

        Commands::Gather { action } => {
            handle_gather_action(&http, &cli.namespace, action).await?;
        }

        Commands::Reflection { action } => {
            handle_reflection_action(&http, &cli.namespace, action).await?;
        }

        Commands::Eval { action } => {
            handle_eval_action(&http, &cli.namespace, action).await?;
        }

        Commands::Webhook { action } => {
            handle_webhook_action(&http, &cli.namespace, action).await?;
        }

        Commands::Snapshot { action } => {
            handle_snapshot_action(&http, &cli.namespace, action).await?;
        }

        Commands::ClusterSnapshot { action } => {
            let (done, manifest) = match action {
                ClusterSnapshotAction::Fetch { from, out, name } => {
                    let source = chaski_server::SnapshotSource {
                        url: from,
                        token: std::env::var("CHASKI_ADMIN_TOKEN").unwrap_or_default(),
                    };
                    let (path, manifest) =
                        chaski_server::fetch_cluster_snapshot(&source, &out, name.as_deref())
                            .await?;
                    println!("{}", path.display());
                    ("Fetched", manifest)
                }
                ClusterSnapshotAction::Verify { package } => {
                    ("Intact", chaski_server::verify_cluster_snapshot(&package)?)
                }
                ClusterSnapshotAction::Restore { package, data_dir } => {
                    let cluster = chaski_server::ClusterConfig::from_env()?;
                    let restored =
                        chaski_server::restore_cluster_snapshot(&package, &data_dir, &cluster)?;
                    ("Restored", restored)
                }
            };
            println!(
                "{done}: log index {} (term {}) of node {}, members {:?}, {} files, {} bytes",
                manifest.index,
                manifest.term,
                manifest.node_id,
                manifest.members,
                manifest.files.len(),
                manifest.total_bytes()
            );
        }

        Commands::Canary { action } => {
            handle_canary_action(&http, &cli.namespace, action).await?;
        }
    }

    Ok(())
}

async fn handle_webhook_action(
    http: &Http,
    namespace: &str,
    action: WebhookAction,
) -> anyhow::Result<()> {
    let body: serde_json::Value = match action {
        WebhookAction::List => answer(http.get("/admin/v1/webhooks")).await?,
        WebhookAction::Create {
            source_stream,
            target_url,
            event_type,
            secret,
            max_retries,
        } => {
            answer(http.post("/admin/v1/webhooks").json(&serde_json::json!({
                "namespace": namespace,
                "source_stream": source_stream,
                "target_url": target_url,
                "event_type_filter": event_type,
                "signing_secret": secret,
                "max_retries": max_retries,
            })))
            .await?
        }
        WebhookAction::Delete { id } => {
            answer(http.delete(format!("/admin/v1/webhooks/{id}"))).await?
        }
    };
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

async fn handle_snapshot_action(
    http: &Http,
    namespace: &str,
    action: SnapshotAction,
) -> anyhow::Result<()> {
    match action {
        SnapshotAction::Export { stream, out } => {
            let ndjson =
                accepted(http.get(format!("/admin/v1/streams/{namespace}/{stream}/snapshot")))
                    .await?
                    .text()
                    .await?;
            if let Some(path) = out {
                std::fs::write(&path, &ndjson)?;
                println!(
                    "Exported {} lines to {}",
                    ndjson.lines().count(),
                    path.display()
                );
            } else {
                print!("{ndjson}");
            }
        }
        SnapshotAction::Restore { stream, file } => {
            let ndjson = std::fs::read_to_string(&file)?;
            let resp: serde_json::Value = answer(
                http.post(format!("/admin/v1/streams/{namespace}/{stream}/restore"))
                    .header("content-type", "application/x-ndjson")
                    .body(ndjson),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
            let failed = resp["failed"].as_u64().unwrap_or(0);
            anyhow::ensure!(failed == 0, "{failed} events were not restored");
        }
    }
    Ok(())
}

async fn handle_canary_action(
    http: &Http,
    namespace: &str,
    action: CanaryAction,
) -> anyhow::Result<()> {
    let body: serde_json::Value = match action {
        CanaryAction::List => answer(http.get("/admin/v1/agents/canary")).await?,
        CanaryAction::Set {
            capability,
            weights,
        } => {
            let parsed: serde_json::Value = serde_json::from_str(&weights)?;
            answer(
                http.post("/admin/v1/agents/canary")
                    .json(&serde_json::json!({
                        "namespace": namespace,
                        "capability": capability,
                        "version_weights": parsed,
                    })),
            )
            .await?
        }
        CanaryAction::Delete { capability } => {
            answer(http.delete(format!("/admin/v1/agents/canary/{namespace}/{capability}"))).await?
        }
    };
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

async fn handle_window_action(
    http: &Http,
    namespace: &str,
    action: WindowAction,
) -> anyhow::Result<()> {
    let body: serde_json::Value = match action {
        WindowAction::List => answer(http.get("/admin/v1/windows")).await?,
        WindowAction::Create {
            source_stream,
            target_stream,
            max_events,
            max_wait_ms,
            debounce_ms,
            event_type,
        } => {
            answer(http.post("/admin/v1/windows").json(&serde_json::json!({
                "namespace": namespace,
                "source_stream": source_stream,
                "target_stream": target_stream,
                "max_events": max_events,
                "max_wait_ms": max_wait_ms,
                "debounce_ms": debounce_ms,
                "event_type_filter": event_type,
            })))
            .await?
        }
        WindowAction::Delete { id } => {
            answer(http.delete(format!("/admin/v1/windows/{id}"))).await?
        }
    };
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

async fn handle_gather_action(
    http: &Http,
    namespace: &str,
    action: GatherAction,
) -> anyhow::Result<()> {
    let body: serde_json::Value = match action {
        GatherAction::List => answer(http.get("/admin/v1/gathers")).await?,
        GatherAction::Create {
            target_stream,
            contributors,
            timeout_ms,
        } => {
            let expected: Vec<String> = contributors
                .split(',')
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect();
            answer(http.post("/admin/v1/gathers").json(&serde_json::json!({
                "namespace": namespace,
                "target_stream": target_stream,
                "expected_contributors": expected,
                "timeout_ms": timeout_ms,
            })))
            .await?
        }
        GatherAction::Get { id } => answer(http.get(format!("/admin/v1/gathers/{id}"))).await?,
    };
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

async fn handle_reflection_action(
    http: &Http,
    namespace: &str,
    action: ReflectionAction,
) -> anyhow::Result<()> {
    let body: serde_json::Value = match action {
        ReflectionAction::List => answer(http.get("/admin/v1/reflection/policies")).await?,
        ReflectionAction::Create {
            source_stream,
            repair_stream,
            max_repair_attempts,
            dlq_stream,
        } => {
            answer(
                http.post("/admin/v1/reflection/policies")
                    .json(&serde_json::json!({
                        "namespace": namespace,
                        "source_stream": source_stream,
                        "repair_stream": repair_stream,
                        "max_repair_attempts": max_repair_attempts,
                        "dlq_stream": dlq_stream.unwrap_or_default(),
                    })),
            )
            .await?
        }
        ReflectionAction::Delete { source_stream } => {
            answer(http.delete(format!(
                "/admin/v1/reflection/policies/{namespace}/{source_stream}"
            )))
            .await?
        }
    };
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

async fn handle_eval_action(
    http: &Http,
    namespace: &str,
    action: EvalAction,
) -> anyhow::Result<()> {
    match action {
        EvalAction::Compare {
            baseline,
            candidate,
            name,
            event_type,
            ignore_fields,
            min_pass_rate,
        } => {
            let body: serde_json::Value = answer(http.post("/admin/v1/evals/compare").json(
                &serde_json::json!({
                    "namespace": namespace,
                    "name": name,
                    "baseline_stream": baseline,
                    "candidate_stream": candidate,
                    "event_type": event_type,
                    "ignore_fields": ignore_fields,
                    "min_pass_rate": min_pass_rate,
                }),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
            if body.get("gate_passed").and_then(serde_json::Value::as_bool) != Some(true) {
                anyhow::bail!("evaluation CI gate failed (gate_passed != true)");
            }
        }
        EvalAction::History { limit } => {
            let body: serde_json::Value = answer(http.get(format!(
                "/admin/v1/evals/history?namespace={namespace}&limit={limit}"
            )))
            .await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
        }
    }
    Ok(())
}

async fn handle_schedule_action(
    http: &Http,
    namespace: &str,
    action: ScheduleAction,
) -> anyhow::Result<()> {
    let body: serde_json::Value = match action {
        ScheduleAction::List => {
            answer(http.get(format!("/admin/v1/schedules?namespace={namespace}"))).await?
        }
        ScheduleAction::Create {
            stream,
            event_type,
            cron,
            interval_ms,
            payload,
            max_runs,
        } => {
            let parsed: serde_json::Value = serde_json::from_str(&payload)?;
            answer(http.post("/admin/v1/schedules").json(&serde_json::json!({
                "namespace": namespace,
                "stream": stream,
                "event_type": event_type,
                "cron": cron,
                "interval_ms": interval_ms,
                "payload": parsed,
                "max_runs": max_runs,
            })))
            .await?
        }
        ScheduleAction::Pause { id } => {
            answer(http.post(format!("/admin/v1/schedules/{id}/pause"))).await?
        }
        ScheduleAction::Resume { id } => {
            answer(http.post(format!("/admin/v1/schedules/{id}/resume"))).await?
        }
        ScheduleAction::Trigger { id } => {
            answer(http.post(format!("/admin/v1/schedules/{id}/trigger"))).await?
        }
        ScheduleAction::Delete { id } => {
            answer(http.delete(format!("/admin/v1/schedules/{id}"))).await?
        }
    };
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

async fn handle_schema_action(http: &Http, action: SchemaAction) -> anyhow::Result<()> {
    match action {
        SchemaAction::Register {
            subject,
            file,
            schema_type,
            owner,
        } => {
            let raw = std::fs::read_to_string(&file)?;
            let body = answer(http.post(format!("/subjects/{subject}/versions")).json(
                &serde_json::json!({
                    "schema": raw,
                    "schemaType": schema_type.to_uppercase(),
                    "metadata": { "owner": owner }
                }),
            ))
            .await?;
            println!("Registered subject='{subject}' id={}", body["id"]);
        }
        SchemaAction::List => {
            let body: serde_json::Value = answer(http.get("/subjects")).await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
        }
        SchemaAction::Get { subject, version } => {
            let body: serde_json::Value =
                answer(http.get(format!("/subjects/{subject}/versions/{version}"))).await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
        }
        SchemaAction::CheckCompat {
            subject,
            file,
            schema_type,
        } => {
            let raw = std::fs::read_to_string(&file)?;
            let body = answer(
                http.post(format!("/compatibility/subjects/{subject}/versions/latest"))
                    .json(&serde_json::json!({
                        "schema": raw,
                        "schemaType": schema_type.to_uppercase()
                    })),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&body)?);
            if body["is_compatible"] != serde_json::Value::Bool(true) {
                anyhow::bail!("schema is NOT compatible with subject '{subject}'");
            }
        }
        SchemaAction::Diff {
            old_file,
            new_file,
            schema_type,
        } => {
            let old_raw = std::fs::read_to_string(&old_file)?;
            let new_raw = std::fs::read_to_string(&new_file)?;
            let st = SchemaType::from_str(&schema_type).map_err(|e| anyhow::anyhow!(e))?;
            let diff = match st {
                SchemaType::Json => JsonSchemaFormat.diff(&old_raw, &new_raw)?,
                SchemaType::Avro => AvroSchemaFormat.diff(&old_raw, &new_raw)?,
                SchemaType::Protobuf => ProtobufSchemaFormat.diff(&old_raw, &new_raw)?,
            };
            println!("{}", serde_json::to_string_pretty(&diff)?);
        }
        SchemaAction::Lint { file, schema_type } => {
            let raw = std::fs::read_to_string(&file)?;
            let st = SchemaType::from_str(&schema_type).map_err(|e| anyhow::anyhow!(e))?;
            let warnings = match st {
                SchemaType::Json => JsonSchemaFormat.lint(&raw)?,
                SchemaType::Avro => AvroSchemaFormat.lint(&raw)?,
                SchemaType::Protobuf => ProtobufSchemaFormat.lint(&raw)?,
            };
            if warnings.is_empty() {
                println!("No lint warnings.");
            } else {
                for w in &warnings {
                    println!("[{}] {}", w.code, w.message);
                }
            }
        }
    }
    Ok(())
}
