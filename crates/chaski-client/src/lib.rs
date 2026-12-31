//! Official ergonomic async Rust client SDK for Chaski.

use bytes::Bytes;
use chaski_proto::v1::admin_service_client::AdminServiceClient;
use chaski_proto::v1::broker_service_client::BrokerServiceClient;
use chaski_proto::v1::{
    AckRequest, CloudEventEnvelope, CompactStreamRequest, CompactStreamResponse, ConsumerGroupInfo,
    CreateStreamRequest, DeleteStreamRequest, Delivery, FsyncPolicy, GetConsumerGroupRequest,
    GetStreamRequest, ListConsumerGroupsRequest, ListStreamsRequest, NackRequest, NackResponse,
    PublishRequest, PublishResponse, RequestMessage, ResetCursorRequest, ResponseMessage,
    StartPosition, StreamConfig, StreamInfo, SubscribeRequest,
};
use thiserror::Error;
use tonic::Streaming;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

/// Result alias for [`ChaskiClient`] operations.
pub type ClientResult<T> = Result<T, ClientError>;

/// Errors returned by [`ChaskiClient`].
#[derive(Debug, Error)]
pub enum ClientError {
    /// Failed to establish gRPC transport connection.
    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    /// gRPC server returned an error status.
    #[error("RPC error ({code}): {message}")]
    Rpc {
        /// gRPC status code.
        code: tonic::Code,
        /// Error message from broker.
        message: String,
    },

    /// Missing expected field in server response.
    #[error("invalid server response: {0}")]
    InvalidResponse(String),
}

impl From<tonic::Status> for ClientError {
    fn from(status: tonic::Status) -> Self {
        Self::Rpc {
            code: status.code(),
            message: status.message().to_owned(),
        }
    }
}

#[derive(Debug, Clone)]
struct Bearer(Option<tonic::metadata::AsciiMetadataValue>);
impl tonic::service::Interceptor for Bearer {
    fn call(&mut self, mut req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(value) = &self.0 {
            req.metadata_mut().insert("authorization", value.clone());
        }
        Ok(req)
    }
}
type AuthChannel = tonic::service::interceptor::InterceptedService<Channel, Bearer>;

/// How [`ChaskiClient::connect_with`] reaches the broker.
#[derive(Clone, Default)]
pub struct ConnectOptions {
    /// A single stream grant, an API key or an administrative bearer.
    pub token: Option<String>,
    /// Certificate authorities in PEM format that replace those of the system, for a broker with
    /// a private certificate. It needs an `https` address.
    pub ca_certificates: Option<Vec<u8>>,
}

impl std::fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("token", &self.token.as_ref().map(|_| "***"))
            .field("ca_certificates", &self.ca_certificates.is_some())
            .finish()
    }
}

/// Async gRPC client for Chaski's `BrokerService` and `AdminService`.
#[derive(Debug, Clone)]
pub struct ChaskiClient {
    broker: BrokerServiceClient<AuthChannel>,
    admin: AdminServiceClient<AuthChannel>,
}

impl ChaskiClient {
    /// Connects to a Chaski broker gRPC endpoint (e.g. `"http://127.0.0.1:50051"`).
    /// An `https` address uses TLS and checks the certificate against the system's authorities.
    ///
    /// # Errors
    /// Returns [`ClientError::Transport`] if the endpoint is unreachable or invalid.
    pub async fn connect(endpoint: impl Into<String>) -> ClientResult<Self> {
        Self::connect_with(endpoint, ConnectOptions::default()).await
    }

    /// Connect using a single stream grant or an administrative bearer.
    ///
    /// # Errors
    /// Returns a transport error or an invalid credential error.
    pub async fn connect_with_token(
        endpoint: impl Into<String>,
        token: &str,
    ) -> ClientResult<Self> {
        let options = ConnectOptions {
            token: Some(token.to_owned()),
            ..Default::default()
        };
        Self::connect_with(endpoint, options).await
    }

    /// Connects with a credential, a private certificate authority, or both.
    ///
    /// # Errors
    /// Returns a transport error, or an error for an invalid credential or for certificate
    /// authorities without an `https` address.
    pub async fn connect_with(
        endpoint: impl Into<String>,
        options: ConnectOptions,
    ) -> ClientResult<Self> {
        let auth = match options.token {
            Some(token) => {
                let mut value: tonic::metadata::AsciiMetadataValue = format!("Bearer {token}")
                    .parse()
                    .map_err(|_| tonic::Status::invalid_argument("invalid credential"))?;
                value.set_sensitive(true);
                Bearer(Some(value))
            }
            None => Bearer(None),
        };
        let mut endpoint = Endpoint::from_shared(endpoint.into())?;
        let tls = endpoint.uri().scheme_str() == Some("https");
        endpoint = match options.ca_certificates {
            Some(_) if !tls => {
                let message = "certificate authorities need an https address";
                return Err(tonic::Status::invalid_argument(message).into());
            }
            Some(pem) => {
                let trusted = Certificate::from_pem(pem);
                endpoint.tls_config(ClientTlsConfig::new().ca_certificate(trusted))?
            }
            None if tls => endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?,
            None => endpoint,
        };
        let channel = endpoint.connect().await?;
        Ok(Self {
            broker: BrokerServiceClient::with_interceptor(channel.clone(), auth.clone()),
            admin: AdminServiceClient::with_interceptor(channel, auth),
        })
    }

    // --- Admin ---

    /// Creates a new stream.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn create_stream(
        &mut self,
        namespace: impl Into<String>,
        name: impl Into<String>,
        partitions: u32,
        schemaless: bool,
    ) -> ClientResult<StreamInfo> {
        let cfg = StreamConfig {
            namespace: namespace.into(),
            name: name.into(),
            partitions,
            fsync_policy: FsyncPolicy::Interval as i32,
            fsync_interval_ms: 10,
            retention_max_age_ms: 0,
            retention_max_bytes: 0,
            schemaless,
            compaction_enabled: false,
            encrypted: false,
            max_deliveries: 5,
            visibility_timeout_ms: 30_000,
        };
        let resp = self
            .admin
            .create_stream(CreateStreamRequest { config: Some(cfg) })
            .await?;
        Ok(resp.into_inner())
    }

    /// Fetches stream info.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] if the stream does not exist.
    pub async fn get_stream(
        &mut self,
        namespace: impl Into<String>,
        name: impl Into<String>,
    ) -> ClientResult<StreamInfo> {
        let resp = self
            .admin
            .get_stream(GetStreamRequest {
                namespace: namespace.into(),
                name: name.into(),
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Lists streams in `namespace` (empty string for all namespaces).
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn list_streams(
        &mut self,
        namespace: impl Into<String>,
    ) -> ClientResult<Vec<StreamInfo>> {
        let resp = self
            .admin
            .list_streams(ListStreamsRequest {
                namespace: namespace.into(),
            })
            .await?;
        Ok(resp.into_inner().streams)
    }

    /// Deletes a stream.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn delete_stream(
        &mut self,
        namespace: impl Into<String>,
        name: impl Into<String>,
    ) -> ClientResult<bool> {
        let resp = self
            .admin
            .delete_stream(DeleteStreamRequest {
                namespace: namespace.into(),
                name: name.into(),
            })
            .await?;
        Ok(resp.into_inner().deleted)
    }

    /// Compacts a stream by partition key.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn compact_stream(
        &mut self,
        namespace: impl Into<String>,
        name: impl Into<String>,
    ) -> ClientResult<CompactStreamResponse> {
        let resp = self
            .admin
            .compact_stream(CompactStreamRequest {
                namespace: namespace.into(),
                name: name.into(),
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Gets consumer group state.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn get_consumer_group(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        group: impl Into<String>,
    ) -> ClientResult<ConsumerGroupInfo> {
        let resp = self
            .admin
            .get_consumer_group(GetConsumerGroupRequest {
                namespace: namespace.into(),
                stream: stream.into(),
                group: group.into(),
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Lists consumer groups on a stream.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn list_consumer_groups(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
    ) -> ClientResult<Vec<ConsumerGroupInfo>> {
        let resp = self
            .admin
            .list_consumer_groups(ListConsumerGroupsRequest {
                namespace: namespace.into(),
                stream: stream.into(),
            })
            .await?;
        Ok(resp.into_inner().groups)
    }

    /// Resets a consumer group's cursor for a partition.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn reset_cursor(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        group: impl Into<String>,
        partition: u32,
        sequence: u64,
    ) -> ClientResult<bool> {
        let resp = self
            .admin
            .reset_cursor(ResetCursorRequest {
                namespace: namespace.into(),
                stream: stream.into(),
                group: group.into(),
                partition,
                sequence,
            })
            .await?;
        Ok(resp.into_inner().reset)
    }

    // --- Broker Pub/Sub & Request-Reply ---

    /// Publishes a [`CloudEventEnvelope`] to `(namespace, stream)`.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn publish(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        event: CloudEventEnvelope,
    ) -> ClientResult<PublishResponse> {
        let resp = self
            .broker
            .publish(PublishRequest {
                namespace: namespace.into(),
                stream: stream.into(),
                event: Some(event),
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Convenience helper to publish a raw payload with event type and optional partition key.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn publish_payload(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        event_type: impl Into<String>,
        partition_key: impl Into<String>,
        payload: impl Into<Bytes>,
    ) -> ClientResult<PublishResponse> {
        let event = CloudEventEnvelope {
            event_type: event_type.into(),
            partition_key: partition_key.into(),
            payload: payload.into(),
            ..Default::default()
        };
        self.publish(namespace, stream, event).await
    }

    /// Subscribes to a stream (ephemeral if `consumer_group` is empty, durable otherwise).
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn subscribe(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        consumer_group: impl Into<String>,
        start_position: StartPosition,
    ) -> ClientResult<Streaming<Delivery>> {
        let resp = self
            .broker
            .subscribe(SubscribeRequest {
                namespace: namespace.into(),
                stream: stream.into(),
                consumer_group: consumer_group.into(),
                consumer_id: String::new(),
                start_position: start_position as i32,
                start_sequence: 1,
                start_timestamp_ns: 0,
                max_in_flight: 64,
                visibility_timeout_ms: 0,
                max_deliveries: 0,
                report_failed_answers: false,
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Acknowledges a delivery for a consumer group.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn ack(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        consumer_group: impl Into<String>,
        delivery_id: impl Into<String>,
    ) -> ClientResult<bool> {
        let resp = self
            .broker
            .ack(AckRequest {
                namespace: namespace.into(),
                stream: stream.into(),
                consumer_group: consumer_group.into(),
                delivery_id: delivery_id.into(),
            })
            .await?;
        Ok(resp.into_inner().acknowledged)
    }

    /// Negatively acknowledges a delivery for redelivery or dead-lettering.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn nack(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        consumer_group: impl Into<String>,
        delivery_id: impl Into<String>,
        reason: impl Into<String>,
        retry_delay_ms: u64,
    ) -> ClientResult<NackResponse> {
        let resp = self
            .broker
            .nack(NackRequest {
                namespace: namespace.into(),
                stream: stream.into(),
                consumer_group: consumer_group.into(),
                delivery_id: delivery_id.into(),
                reason: reason.into(),
                retry_delay_ms,
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Executes a synchronous request-reply call over the broker.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] or [`ClientError::InvalidResponse`].
    pub async fn request(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        event: CloudEventEnvelope,
        timeout_ms: u64,
    ) -> ClientResult<CloudEventEnvelope> {
        let resp = self
            .broker
            .request(RequestMessage {
                namespace: namespace.into(),
                stream: stream.into(),
                event: Some(event),
                timeout_ms,
            })
            .await?;
        resp.into_inner()
            .event
            .ok_or_else(|| ClientError::InvalidResponse("missing reply envelope".to_owned()))
    }

    /// Executes a streaming request-reply call over the broker.
    ///
    /// # Errors
    /// Returns [`ClientError::Rpc`] on broker error.
    pub async fn request_stream(
        &mut self,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        event: CloudEventEnvelope,
        timeout_ms: u64,
    ) -> ClientResult<Streaming<ResponseMessage>> {
        let resp = self
            .broker
            .request_stream(RequestMessage {
                namespace: namespace.into(),
                stream: stream.into(),
                event: Some(event),
                timeout_ms,
            })
            .await?;
        Ok(resp.into_inner())
    }
}
