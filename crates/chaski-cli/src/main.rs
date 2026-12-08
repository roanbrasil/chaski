//! `chaski` CLI for running, inspecting, and operating a Chaski broker.

use std::net::SocketAddr;
use std::path::PathBuf;

use bytes::Bytes;
use chaski_client::ChaskiClient;
use chaski_proto::v1::StartPosition;
use chaski_server::{ServerConfig, run_server};
use clap::{Parser, Subcommand};
use tokio_stream::StreamExt;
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

    /// Target namespace.
    #[arg(
        short,
        long,
        env = "CHASKI_NAMESPACE",
        default_value = "default",
        global = true
    )]
    namespace: String,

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

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Server {
            config,
            data_dir,
            grpc_addr,
            http_addr,
        } => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
                )
                .init();

            let mut cfg = ServerConfig::load(config.as_deref())?;
            if let Some(d) = data_dir {
                cfg.data_dir = d;
            }
            if let Some(a) = grpc_addr {
                cfg.grpc_addr = a;
            }
            if let Some(a) = http_addr {
                cfg.http_addr = a;
            }
            run_server(cfg, async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await?;
        }

        Commands::Streams { action } => {
            let mut client = ChaskiClient::connect(&cli.endpoint).await?;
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
            let mut client = ChaskiClient::connect(&cli.endpoint).await?;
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
            let mut client = ChaskiClient::connect(&cli.endpoint).await?;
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
    }

    Ok(())
}
