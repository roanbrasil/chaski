//! Native gRPC (`tonic`) implementations of `BrokerService` and `AdminService`.

use std::pin::Pin;
use std::sync::Arc;

use crate::stream_access::{Access, Permit};
use bytes::Bytes;
use chaski_auth::{
    Action, AuthzRequest, PII_ENCRYPTED_HEADER, PII_FIELDS_HEADER, PII_SUBJECT_HEADER,
    SecurityManager, stamp_verified_sender,
};
use chaski_core::{Broker, BrokerError, StreamSummary, SubscriptionOptions};
use chaski_log::{FsyncPolicy, StreamConfig};
use chaski_proto::v1::admin_service_server::AdminService;
use chaski_proto::v1::broker_service_server::BrokerService;
use chaski_proto::v1::{
    self, AckRequest, AckResponse, ClientControl, CompactStreamRequest, CompactStreamResponse,
    ConsumerGroupInfo, CreateStreamRequest, DeleteStreamRequest, DeleteStreamResponse, Delivery,
    GetConsumerGroupRequest, GetStreamRequest, ListConsumerGroupsRequest,
    ListConsumerGroupsResponse, ListStreamsRequest, ListStreamsResponse, NackRequest, NackResponse,
    PublishRequest, PublishResponse, RequestMessage, ResetCursorRequest, ResetCursorResponse,
    ResponseMessage, StartPosition, StreamInfo, SubscribeRequest,
};
use chaski_schema::SchemaRegistry;
use futures::Stream;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

/// gRPC implementation of `chaski.v1.BrokerService`.
#[derive(Debug, Clone)]
pub struct GrpcBrokerService {
    pub(crate) access: Option<Arc<Access>>,
    pub(crate) security: Option<Arc<SecurityManager>>,
    pub(crate) schema_registry: Option<Arc<SchemaRegistry>>,
    broker: Arc<Broker>,
}

impl GrpcBrokerService {
    /// Creates a new [`GrpcBrokerService`].
    #[must_use]
    pub const fn new(broker: Arc<Broker>) -> Self {
        Self {
            broker,
            access: None,
            security: None,
            schema_registry: None,
        }
    }
    fn permit<T>(&self, req: &Request<T>) -> Result<Option<Permit>, Status> {
        self.access.as_ref().map(|a| a.grpc(req)).transpose()
    }

    async fn enforce_subscribe_security(
        &self,
        permit: Option<&Permit>,
        metadata: &tonic::metadata::MetadataMap,
        ns: &str,
        stream: &str,
    ) -> Result<(), Status> {
        let Some(security) = self.security.as_ref() else {
            return Ok(());
        };
        if !security.is_enforcing() {
            return Ok(());
        }
        let principal = if let Some(p) = permit {
            p.principal()
        } else {
            let auth_header = metadata.get("authorization").and_then(|v| v.to_str().ok());
            let mtls_subject = metadata
                .get("x-client-cert-subject")
                .and_then(|v| v.to_str().ok());
            security
                .authenticate(auth_header, mtls_subject)
                .await
                .map_err(|e| Status::unauthenticated(e.to_string()))?
        };
        security
            .authorize(
                &principal,
                &AuthzRequest {
                    action: Action::Subscribe,
                    namespace: ns,
                    stream,
                    event_type: "*",
                },
            )
            .await
            .map_err(|e| Status::permission_denied(e.to_string()))?;
        Ok(())
    }
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
async fn enforce_publish_security(
    security: Option<&Arc<SecurityManager>>,
    schema_registry: Option<&Arc<SchemaRegistry>>,
    permit: Option<&Permit>,
    auth_header: Option<&str>,
    mtls_subject: Option<&str>,
    ns: &str,
    stream: &str,
    event: &mut v1::CloudEventEnvelope,
) -> Result<(), Status> {
    let Some(security) = security else {
        return Ok(());
    };
    let eff_ns = if ns.trim().is_empty() { "default" } else { ns };

    // 1. Enforce AuthN/AuthZ + verified sender stamping (aligned with HTTP `publish_event`)
    let principal = if let Some(p) = permit {
        p.principal()
    } else {
        security
            .authenticate(auth_header, mtls_subject)
            .await
            .map_err(|e| Status::unauthenticated(e.to_string()))?
    };
    security
        .authorize_publish(&principal, eff_ns, stream, &event.event_type)
        .await
        .map_err(|e| Status::permission_denied(e.to_string()))?;
    if principal.auth_method != "anonymous" {
        stamp_verified_sender(event, &principal);
    }

    // 2. Data-Plane Guardrails (secrets + prompt injection)
    let scan = security
        .inspect_event_payload(stream, &event.payload)
        .await
        .map_err(|v| Status::invalid_argument(v.to_string()))?;
    if scan.redacted {
        event.payload = Bytes::from(scan.payload);
        event
            .headers
            .insert("x-chaski-secrets-redacted".to_owned(), "true".to_owned());
    }

    // 3. Ed25519 Event Provenance & Delegation verification
    security
        .verify_event_provenance(eff_ns, stream, event)
        .await
        .map_err(|e| Status::permission_denied(e.to_string()))?;

    // 4. Automatic PII field-level AES-256-GCM envelope encryption (LGPD/GDPR)
    let mut pii_fields = schema_registry.map_or_else(Vec::new, |reg| {
        crate::http::resolve_schema_pii_fields(reg, eff_ns, stream)
    });
    if let Some(extra) = event.headers.get(PII_FIELDS_HEADER) {
        for f in extra.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if !pii_fields.iter().any(|existing| existing == f) {
                pii_fields.push(f.to_owned());
            }
        }
    }
    if !pii_fields.is_empty() {
        let subject = event
            .headers
            .get(PII_SUBJECT_HEADER)
            .cloned()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| event.partition_key.clone());
        if !subject.trim().is_empty()
            && let Ok(mut json_val) = serde_json::from_slice::<serde_json::Value>(&event.payload)
        {
            let count = security
                .privacy()
                .encrypt_pii_fields(&subject, &mut json_val, &pii_fields)
                .await
                .map_err(|e| Status::failed_precondition(e.to_string()))?;
            if count > 0
                && let Ok(enc_bytes) = serde_json::to_vec(&json_val)
            {
                event.payload = Bytes::from(enc_bytes);
                event
                    .headers
                    .insert(PII_ENCRYPTED_HEADER.to_owned(), "true".to_owned());
                event.headers.insert(PII_SUBJECT_HEADER.to_owned(), subject);
            }
        }
    }

    Ok(())
}

fn check_publish(
    permit: Option<&Permit>,
    ns: &str,
    name: &str,
    event: &mut v1::CloudEventEnvelope,
) -> Result<(), Status> {
    if let Some(p) = permit {
        if !p.producer(ns, name)
            || matches!(event.event_type.as_str(), "approval.decided")
            || event.event_type.starts_with("hitl.decision.")
        {
            return Err(Status::permission_denied("producer grant required"));
        }
        chaski_auth::stamp_verified_sender(event, &p.principal());
    }
    Ok(())
}

fn check_consume(permit: Option<&Permit>, ns: &str, name: &str, group: &str) -> Result<(), Status> {
    if permit.is_some_and(|p| !p.consumer(ns, name, group)) {
        return Err(Status::permission_denied("consumer group grant required"));
    }
    Ok(())
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl BrokerService for GrpcBrokerService {
    type PublishStreamStream = BoxStream<PublishResponse>;
    type SubscribeStream = BoxStream<Delivery>;
    type SubscribeBidiStream = BoxStream<Delivery>;
    type RequestStreamStream = BoxStream<ResponseMessage>;

    async fn publish(
        &self,
        request: Request<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        let permit = self.permit(&request)?;
        let auth_hdr = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let mtls_hdr = request
            .metadata()
            .get("x-client-cert-subject")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let req = request.into_inner();
        let mut event = req
            .event
            .ok_or_else(|| Status::invalid_argument("missing event envelope"))?;
        check_publish(permit.as_ref(), &req.namespace, &req.stream, &mut event)?;
        enforce_publish_security(
            self.security.as_ref(),
            self.schema_registry.as_ref(),
            permit.as_ref(),
            auth_hdr.as_deref(),
            mtls_hdr.as_deref(),
            &req.namespace,
            &req.stream,
            &mut event,
        )
        .await?;
        let _slot = self
            .broker
            .admit_publish()
            .await
            .map_err(|_| Status::resource_exhausted("publish capacity reached"))?;
        let out = self
            .broker
            .publish(&req.namespace, &req.stream, event)
            .await
            .map_err(map_broker_err)?;

        Ok(Response::new(PublishResponse {
            message_id: out.message_id,
            partition: out.partition,
            sequence: out.sequence,
            timestamp_ns: out.timestamp_ns,
            deduplicated: out.deduplicated,
        }))
    }

    async fn publish_stream(
        &self,
        request: Request<Streaming<PublishRequest>>,
    ) -> Result<Response<Self::PublishStreamStream>, Status> {
        let permit = self.permit(&request)?;
        let auth_hdr = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let mtls_hdr = request
            .metadata()
            .get("x-client-cert-subject")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let mut inbound = request.into_inner();
        let broker = Arc::clone(&self.broker);
        let security = self.security.clone();
        let schema_registry = self.schema_registry.clone();
        let (tx, rx) = mpsc::channel(128);

        tokio::spawn(async move {
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(req) => {
                        let Some(mut event) = req.event else {
                            let _ = tx
                                .send(Err(Status::invalid_argument("missing event envelope")))
                                .await;
                            break;
                        };
                        if let Err(err) =
                            check_publish(permit.as_ref(), &req.namespace, &req.stream, &mut event)
                        {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        if let Err(err) = enforce_publish_security(
                            security.as_ref(),
                            schema_registry.as_ref(),
                            permit.as_ref(),
                            auth_hdr.as_deref(),
                            mtls_hdr.as_deref(),
                            &req.namespace,
                            &req.stream,
                            &mut event,
                        )
                        .await
                        {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        let Ok(slot) = broker.admit_publish().await else {
                            let _ = tx
                                .send(Err(Status::resource_exhausted("publish capacity reached")))
                                .await;
                            break;
                        };
                        let result = broker.publish(&req.namespace, &req.stream, event).await;
                        drop(slot);
                        match result {
                            Ok(out) => {
                                let resp = PublishResponse {
                                    message_id: out.message_id,
                                    partition: out.partition,
                                    sequence: out.sequence,
                                    timestamp_ns: out.timestamp_ns,
                                    deduplicated: out.deduplicated,
                                };
                                if tx.send(Ok(resp)).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                let _ = tx.send(Err(map_broker_err(err))).await;
                                break;
                            }
                        }
                    }
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let permit = self.permit(&request)?;
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        check_consume(
            permit.as_ref(),
            &req.namespace,
            &req.stream,
            &req.consumer_group,
        )?;
        self.enforce_subscribe_security(permit.as_ref(), &metadata, &req.namespace, &req.stream)
            .await?;
        let opts = sub_req_to_opts(req);
        let mut rx = self.broker.subscribe(opts).await.map_err(map_broker_err)?;
        let (tx, out_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            while let Some(delivery) =
                tokio::select! { () = tx.closed() => None, delivery=rx.recv()=>delivery }
            {
                if permit.as_ref().is_some_and(|p| !p.valid()) {
                    let _ = tx
                        .send(Err(Status::permission_denied("grant expired or revoked")))
                        .await;
                    break;
                }
                if tx.send(Ok(delivery)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(out_rx))))
    }

    async fn subscribe_bidi(
        &self,
        request: Request<Streaming<ClientControl>>,
    ) -> Result<Response<Self::SubscribeBidiStream>, Status> {
        let permit = self.permit(&request)?;
        let mut inbound = request.into_inner();
        let broker = Arc::clone(&self.broker);
        let (tx, out_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            let mut forward_task: Option<tokio::task::JoinHandle<()>> = None;
            while let Some(item) = inbound.next().await {
                let Ok(ctrl) = item else { break };
                match ctrl.control {
                    Some(v1::client_control::Control::Subscribe(sub_req)) => {
                        if let Err(err) = check_consume(
                            permit.as_ref(),
                            &sub_req.namespace,
                            &sub_req.stream,
                            &sub_req.consumer_group,
                        ) {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        if let Some(prev) = forward_task.take() {
                            prev.abort();
                        }
                        match broker.subscribe(sub_req_to_opts(sub_req)).await {
                            Ok(mut rx) => {
                                let tx_clone = tx.clone();
                                let permit = permit.clone();
                                forward_task = Some(tokio::spawn(async move {
                                    while let Some(delivery) = tokio::select! { () = tx_clone.closed() => None, delivery=rx.recv()=>delivery }
                                    {
                                        if permit.as_ref().is_some_and(|p| !p.valid()) {
                                            let _ = tx_clone
                                                .send(Err(Status::permission_denied(
                                                    "grant expired or revoked",
                                                )))
                                                .await;
                                            break;
                                        }
                                        if tx_clone.send(Ok(delivery)).await.is_err() {
                                            break;
                                        }
                                    }
                                }));
                            }
                            Err(err) => {
                                let _ = tx.send(Err(map_broker_err(err))).await;
                                break;
                            }
                        }
                    }
                    Some(v1::client_control::Control::Ack(ack)) => {
                        if let Err(err) = check_consume(
                            permit.as_ref(),
                            &ack.namespace,
                            &ack.stream,
                            &ack.consumer_group,
                        ) {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        let _ = broker
                            .ack_async(
                                &ack.namespace,
                                &ack.stream,
                                &ack.consumer_group,
                                &ack.delivery_id,
                            )
                            .await;
                    }
                    Some(v1::client_control::Control::Nack(nack)) => {
                        if let Err(err) = check_consume(
                            permit.as_ref(),
                            &nack.namespace,
                            &nack.stream,
                            &nack.consumer_group,
                        ) {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        let _ = broker
                            .nack(
                                &nack.namespace,
                                &nack.stream,
                                &nack.consumer_group,
                                &nack.delivery_id,
                                &nack.reason,
                                nack.retry_delay_ms,
                            )
                            .await;
                    }
                    None => {}
                }
            }
            if let Some(task) = forward_task {
                task.abort();
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(out_rx))))
    }

    async fn ack(&self, request: Request<AckRequest>) -> Result<Response<AckResponse>, Status> {
        let permit = self.permit(&request)?;
        let req = request.into_inner();
        check_consume(
            permit.as_ref(),
            &req.namespace,
            &req.stream,
            &req.consumer_group,
        )?;
        let acknowledged = self
            .broker
            .ack_async(
                &req.namespace,
                &req.stream,
                &req.consumer_group,
                &req.delivery_id,
            )
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(AckResponse { acknowledged }))
    }

    async fn nack(&self, request: Request<NackRequest>) -> Result<Response<NackResponse>, Status> {
        let permit = self.permit(&request)?;
        let req = request.into_inner();
        check_consume(
            permit.as_ref(),
            &req.namespace,
            &req.stream,
            &req.consumer_group,
        )?;
        let out = self
            .broker
            .nack(
                &req.namespace,
                &req.stream,
                &req.consumer_group,
                &req.delivery_id,
                &req.reason,
                req.retry_delay_ms,
            )
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(NackResponse {
            requeued: out.requeued,
            dead_lettered: out.dead_lettered,
        }))
    }

    async fn request(
        &self,
        request: Request<RequestMessage>,
    ) -> Result<Response<ResponseMessage>, Status> {
        let permit = self.permit(&request)?;
        if permit.is_some() {
            return Err(Status::permission_denied(
                "dynamic reply streams require separate authorization",
            ));
        }
        let req = request.into_inner();
        let event = req
            .event
            .ok_or_else(|| Status::invalid_argument("missing event envelope"))?;
        let reply = self
            .broker
            .request(&req.namespace, &req.stream, event, req.timeout_ms)
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(ResponseMessage {
            event: Some(reply),
            is_final: true,
        }))
    }

    async fn request_stream(
        &self,
        request: Request<RequestMessage>,
    ) -> Result<Response<Self::RequestStreamStream>, Status> {
        let permit = self.permit(&request)?;
        if permit.is_some() {
            return Err(Status::permission_denied(
                "dynamic reply streams require separate authorization",
            ));
        }
        let req = request.into_inner();
        let event = req
            .event
            .ok_or_else(|| Status::invalid_argument("missing event envelope"))?;
        let mut rx = self
            .broker
            .request_stream(&req.namespace, &req.stream, event, req.timeout_ms)
            .await
            .map_err(map_broker_err)?;

        let (tx, out_rx) = mpsc::channel(64);
        tokio::spawn(async move {
            while let Some((env, is_final)) = rx.recv().await {
                if tx
                    .send(Ok(ResponseMessage {
                        event: Some(env),
                        is_final,
                    }))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(out_rx))))
    }
}

/// gRPC implementation of `chaski.v1.AdminService`.
#[derive(Debug, Clone)]
pub struct GrpcAdminService {
    broker: Arc<Broker>,
}

impl GrpcAdminService {
    /// Creates a new [`GrpcAdminService`].
    #[must_use]
    pub const fn new(broker: Arc<Broker>) -> Self {
        Self { broker }
    }
}

#[tonic::async_trait]
impl AdminService for GrpcAdminService {
    async fn create_stream(
        &self,
        request: Request<CreateStreamRequest>,
    ) -> Result<Response<StreamInfo>, Status> {
        let proto_cfg = request
            .into_inner()
            .config
            .ok_or_else(|| Status::invalid_argument("missing stream config"))?;
        let cfg = proto_to_stream_config(proto_cfg);
        let summary = self
            .broker
            .create_stream_replicated(cfg)
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(summary_to_proto(summary)))
    }

    async fn get_stream(
        &self,
        request: Request<GetStreamRequest>,
    ) -> Result<Response<StreamInfo>, Status> {
        let req = request.into_inner();
        let summary = self
            .broker
            .get_stream(&req.namespace, &req.name)
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(summary_to_proto(summary)))
    }

    async fn list_streams(
        &self,
        request: Request<ListStreamsRequest>,
    ) -> Result<Response<ListStreamsResponse>, Status> {
        let req = request.into_inner();
        let summaries = self
            .broker
            .list_streams(&req.namespace)
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(ListStreamsResponse {
            streams: summaries.into_iter().map(summary_to_proto).collect(),
        }))
    }

    async fn delete_stream(
        &self,
        request: Request<DeleteStreamRequest>,
    ) -> Result<Response<DeleteStreamResponse>, Status> {
        let req = request.into_inner();
        let deleted = self
            .broker
            .delete_stream(&req.namespace, &req.name)
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(DeleteStreamResponse { deleted }))
    }

    async fn compact_stream(
        &self,
        request: Request<CompactStreamRequest>,
    ) -> Result<Response<CompactStreamResponse>, Status> {
        let req = request.into_inner();
        let stats = self
            .broker
            .compact_stream(&req.namespace, &req.name)
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(CompactStreamResponse {
            records_removed: stats.records_removed,
            bytes_reclaimed: stats.bytes_reclaimed,
        }))
    }

    async fn get_consumer_group(
        &self,
        request: Request<GetConsumerGroupRequest>,
    ) -> Result<Response<ConsumerGroupInfo>, Status> {
        let req = request.into_inner();
        let summary = self
            .broker
            .get_consumer_group(&req.namespace, &req.stream, &req.group)
            .map_err(map_broker_err)?;
        Ok(Response::new(ConsumerGroupInfo {
            namespace: summary.namespace,
            stream: summary.stream,
            group: summary.group,
            committed_offsets: summary.committed_offsets.into_iter().collect(),
            in_flight_count: summary.in_flight_count,
        }))
    }

    async fn list_consumer_groups(
        &self,
        request: Request<ListConsumerGroupsRequest>,
    ) -> Result<Response<ListConsumerGroupsResponse>, Status> {
        let req = request.into_inner();
        let groups = self
            .broker
            .list_consumer_groups(&req.namespace, &req.stream)
            .map_err(map_broker_err)?;
        Ok(Response::new(ListConsumerGroupsResponse {
            groups: groups
                .into_iter()
                .map(|g| ConsumerGroupInfo {
                    namespace: g.namespace,
                    stream: g.stream,
                    group: g.group,
                    committed_offsets: g.committed_offsets.into_iter().collect(),
                    in_flight_count: g.in_flight_count,
                })
                .collect(),
        }))
    }

    async fn reset_cursor(
        &self,
        request: Request<ResetCursorRequest>,
    ) -> Result<Response<ResetCursorResponse>, Status> {
        let req = request.into_inner();
        self.broker
            .reset_cursor(
                &req.namespace,
                &req.stream,
                &req.group,
                req.partition,
                req.sequence,
            )
            .await
            .map_err(map_broker_err)?;
        Ok(Response::new(ResetCursorResponse { reset: true }))
    }
}

fn sub_req_to_opts(req: SubscribeRequest) -> SubscriptionOptions {
    let start_position =
        StartPosition::try_from(req.start_position).unwrap_or(StartPosition::Earliest);
    SubscriptionOptions {
        namespace: req.namespace,
        stream: req.stream,
        consumer_group: req.consumer_group,
        consumer_id: req.consumer_id,
        start_position,
        start_sequence: req.start_sequence,
        start_timestamp_ns: req.start_timestamp_ns,
        max_in_flight: req.max_in_flight,
        visibility_timeout_ms: req.visibility_timeout_ms,
        max_deliveries: req.max_deliveries,
    }
}

fn proto_to_stream_config(cfg: v1::StreamConfig) -> StreamConfig {
    let fsync_policy = match v1::FsyncPolicy::try_from(cfg.fsync_policy) {
        Ok(v1::FsyncPolicy::Always) => FsyncPolicy::Always,
        Ok(v1::FsyncPolicy::Os) => FsyncPolicy::Os,
        _ => FsyncPolicy::Interval {
            interval_ms: if cfg.fsync_interval_ms == 0 {
                10
            } else {
                cfg.fsync_interval_ms
            },
        },
    };
    StreamConfig {
        namespace: cfg.namespace,
        name: cfg.name,
        partitions: cfg.partitions,
        fsync_policy,
        retention_max_age_ms: cfg.retention_max_age_ms,
        retention_max_bytes: cfg.retention_max_bytes,
        schemaless: cfg.schemaless,
        encrypted: cfg.encrypted,
        compaction_enabled: cfg.compaction_enabled,
        max_deliveries: cfg.max_deliveries,
        visibility_timeout_ms: cfg.visibility_timeout_ms,
    }
}

fn summary_to_proto(summary: StreamSummary) -> StreamInfo {
    let cfg = summary.meta.config;
    let (fsync_policy, fsync_interval_ms) = match cfg.fsync_policy {
        FsyncPolicy::Always => (v1::FsyncPolicy::Always as i32, 0),
        FsyncPolicy::Interval { interval_ms } => (v1::FsyncPolicy::Interval as i32, interval_ms),
        FsyncPolicy::Os => (v1::FsyncPolicy::Os as i32, 0),
    };
    StreamInfo {
        stream_id: summary.meta.stream_id,
        config: Some(v1::StreamConfig {
            namespace: cfg.namespace,
            name: cfg.name,
            partitions: cfg.partitions,
            fsync_policy,
            fsync_interval_ms,
            retention_max_age_ms: cfg.retention_max_age_ms,
            retention_max_bytes: cfg.retention_max_bytes,
            schemaless: cfg.schemaless,
            encrypted: cfg.encrypted,
            compaction_enabled: cfg.compaction_enabled,
            max_deliveries: cfg.max_deliveries,
            visibility_timeout_ms: cfg.visibility_timeout_ms,
        }),
        total_messages: summary.total_messages,
        total_bytes: summary.total_bytes,
        created_at_ns: summary.meta.created_at_ns,
    }
}

#[allow(clippy::needless_pass_by_value)]
fn map_broker_err(err: BrokerError) -> Status {
    match err {
        BrokerError::StreamNotFound { .. } | BrokerError::DeliveryNotFound(_) => {
            Status::not_found(err.to_string())
        }
        BrokerError::StreamAlreadyExists { .. } | BrokerError::IdempotencyConflict { .. } => {
            Status::already_exists(err.to_string())
        }
        BrokerError::InvalidArgument(_) | BrokerError::SchemaValidation(_) => {
            Status::invalid_argument(err.to_string())
        }
        BrokerError::Timeout(_) => Status::deadline_exceeded(err.to_string()),
        BrokerError::Log(
            chaski_log::LogError::NotLeader { .. } | chaski_log::LogError::NoQuorum { .. },
        ) => Status::unavailable(err.to_string()),
        BrokerError::Log(_) | BrokerError::Decode(_) => Status::internal(err.to_string()),
    }
}

#[cfg(test)]
mod quorum_status_tests {
    use super::*;
    use chaski_log::LogError;

    #[test]
    fn a_missing_majority_or_leader_is_unavailable_and_other_log_errors_stay_internal() {
        let code = |e: LogError| map_broker_err(BrokerError::Log(e)).code();
        assert_eq!(
            code(LogError::NoQuorum { acks: 1, needed: 2 }),
            tonic::Code::Unavailable
        );
        assert_eq!(
            code(LogError::NotLeader { leader_id: None }),
            tonic::Code::Unavailable
        );
        assert_eq!(code(LogError::Meta("disk".into())), tonic::Code::Internal);
    }
}
