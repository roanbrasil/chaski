//! Native gRPC (`tonic`) implementations of `BrokerService` and `AdminService`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::boundary::{Boundary, Caller, auth_error_status};
use chaski_auth::{Action, IngestError, SecurityManager};
use chaski_core::{
    Broker, BrokerError, PublishOutcome, StreamSummary, SubscriptionOptions, normalize_namespace,
};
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
use futures::{FutureExt, Stream, StreamExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tonic_types::{ErrorDetails, StatusExt as _};

/// gRPC implementation of `chaski.v1.BrokerService`.
#[derive(Debug, Clone)]
pub struct GrpcBrokerService {
    boundary: Arc<Boundary>,
    security: Arc<SecurityManager>,
    broker: Arc<Broker>,
}

impl GrpcBrokerService {
    /// Creates a new [`GrpcBrokerService`] behind the shared authentication boundary.
    pub(crate) const fn new(
        broker: Arc<Broker>,
        security: Arc<SecurityManager>,
        boundary: Arc<Boundary>,
    ) -> Self {
        Self {
            boundary,
            security,
            broker,
        }
    }

    /// Names the leader in an error of `stream`. It comes after the headers, so the layer of the
    /// server does not see it.
    fn answers<T: 'static>(
        &self,
        stream: impl Stream<Item = Result<T, Status>> + Send + 'static,
    ) -> BoxStream<T> {
        let boundary = Arc::clone(&self.boundary);
        Box::pin(stream.map(move |item| item.map_err(|e| boundary.addresses.name_status(e))))
    }
}

/// Tells the client when to try again, with the standard `google.rpc.RetryInfo`.
fn capacity_reached(broker: &Broker) -> Status {
    Status::with_error_details(
        tonic::Code::ResourceExhausted,
        "publish capacity reached",
        ErrorDetails::with_retry_info(Some(broker.retry_after())),
    )
}

/// Applies the same admission controls as the HTTP publish route.
async fn admit(
    security: &SecurityManager,
    caller: &Caller,
    ns: &str,
    stream: &str,
    event: &mut v1::CloudEventEnvelope,
) -> Result<(), Status> {
    caller
        .check_publish(ns, stream)
        .map_err(|err| auth_error_status(&err))?;
    security
        .admit_event(
            &caller.principal(),
            &normalize_namespace(ns),
            stream,
            event,
            true,
        )
        .await
        .map_err(|err| match err {
            IngestError::Denied(err) => auth_error_status(&err),
            IngestError::Guardrail(msg) | IngestError::Unprotected(msg) => {
                Status::invalid_argument(msg)
            }
            IngestError::Provenance(msg) => Status::permission_denied(msg),
            IngestError::Erased(msg) => Status::failed_precondition(msg),
        })?;
    if caller.is_active().await {
        Ok(())
    } else {
        Err(Status::permission_denied("credential expired or revoked"))
    }
}

/// Limits of the events of one `PublishStream` that are stored and answered together.
const MAX_GROUP: usize = 64;
const MAX_GROUP_BYTES: usize = 1024 * 1024;
/// The first event of a group waits at most this long for others, plus the checks of the last one.
const MAX_GROUP_DELAY: Duration = Duration::from_micros(500);

/// Admitted events for one stream.
struct Group {
    started: Instant,
    namespace: String,
    stream: String,
    events: Vec<v1::CloudEventEnvelope>,
    bytes: usize,
    /// Why the event after `events` was refused.
    refused: Option<Status>,
}

impl Default for Group {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            namespace: String::new(),
            stream: String::new(),
            events: Vec::new(),
            bytes: 0,
            refused: None,
        }
    }
}

impl Group {
    /// Returns the request if it belongs to another stream.
    async fn add(
        &mut self,
        item: Result<PublishRequest, Status>,
        security: &SecurityManager,
        caller: &Caller,
    ) -> Option<PublishRequest> {
        let mut req = match item {
            Ok(req) => req,
            Err(status) => {
                self.refused = Some(status);
                return None;
            }
        };
        if self.events.is_empty() {
            self.namespace = std::mem::take(&mut req.namespace);
            self.stream = std::mem::take(&mut req.stream);
        } else if req.namespace != self.namespace || req.stream != self.stream {
            return Some(req);
        }
        let Some(mut event) = req.event else {
            self.refused = Some(Status::invalid_argument("missing event envelope"));
            return None;
        };
        match admit(security, caller, &self.namespace, &self.stream, &mut event).await {
            Ok(()) => {
                self.bytes += event.payload.len();
                self.events.push(event);
            }
            Err(status) => self.refused = Some(status),
        }
        None
    }

    fn has_room(&self) -> bool {
        self.refused.is_none()
            && self.events.len() < MAX_GROUP
            && self.bytes < MAX_GROUP_BYTES
            && self.started.elapsed() < MAX_GROUP_DELAY
    }

    /// Stores the events. Only the last reply can be an error.
    async fn publish(self, broker: &Broker) -> Vec<Result<PublishResponse, Status>> {
        let mut replies = Vec::with_capacity(self.events.len() + 1);
        let mut error = self.refused;
        if !self.events.is_empty() {
            // The group is one bounded piece of work, so it takes one place.
            let Ok(slot) = broker.admit_publish().await else {
                return vec![Err(capacity_reached(broker))];
            };
            let done = broker
                .publish_batch_admitted(slot, &self.namespace, &self.stream, self.events)
                .await;
            replies.extend(done.confirmed.into_iter().map(|out| Ok(reply(out))));
            if let Some(err) = done.error {
                error = Some(map_broker_err(err));
            }
        }
        replies.extend(error.map(Err));
        replies
    }
}

fn reply(out: PublishOutcome) -> PublishResponse {
    PublishResponse {
        message_id: out.message_id,
        partition: out.partition,
        sequence: out.sequence,
        timestamp_ns: out.timestamp_ns,
        deduplicated: out.deduplicated,
    }
}

async fn publish_one(
    broker: &Broker,
    security: &SecurityManager,
    caller: &Caller,
    req: PublishRequest,
) -> Result<PublishResponse, Status> {
    let mut event = req
        .event
        .ok_or_else(|| Status::invalid_argument("missing event envelope"))?;
    admit(security, caller, &req.namespace, &req.stream, &mut event).await?;
    let slot = broker
        .admit_publish()
        .await
        .map_err(|_| capacity_reached(broker))?;
    broker
        .publish_admitted(slot, &req.namespace, &req.stream, event)
        .await
        .map(reply)
        .map_err(map_broker_err)
}

/// Checked on every control message: a bidirectional stream may outlive its credential.
async fn check_consume(caller: &Caller, ns: &str, stream: &str, group: &str) -> Result<(), Status> {
    if !caller.is_active().await {
        return Err(Status::permission_denied("credential expired or revoked"));
    }
    caller
        .check_consume(ns, stream, group)
        .await
        .map_err(|err| auth_error_status(&err))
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
        let caller = self.boundary.grpc(&request).await?;
        publish_one(&self.broker, &self.security, &caller, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn publish_stream(
        &self,
        request: Request<Streaming<PublishRequest>>,
    ) -> Result<Response<Self::PublishStreamStream>, Status> {
        let caller = self.boundary.grpc(&request).await?;
        let mut inbound = request.into_inner();
        let broker = Arc::clone(&self.broker);
        let security = Arc::clone(&self.security);
        let (tx, rx) = mpsc::channel(8);

        tokio::spawn(async move {
            let mut waiting = None;
            loop {
                let first = match waiting.take() {
                    Some(req) => Some(Ok(req)),
                    None => inbound.next().await,
                };
                let Some(first) = first else { return };
                let mut group = Group::default();
                // Take what has arrived. One write and one wake-up per event would cost more than
                // the event itself.
                let mut next = Some(first);
                while let Some(item) = next.take() {
                    waiting = group.add(item, &security, &caller).await;
                    if waiting.is_none() && group.has_room() {
                        next = inbound.next().now_or_never().flatten();
                    }
                }
                let replies = group.publish(&broker).await;
                let failed = replies.last().is_some_and(Result::is_err);
                if tx.send(replies).await.is_err() || failed {
                    return;
                }
            }
        });

        let replies = ReceiverStream::new(rx).flat_map(futures::stream::iter);
        Ok(Response::new(self.answers(replies)))
    }

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let caller = self.boundary.grpc(&request).await?;
        let req = request.into_inner();
        check_consume(&caller, &req.namespace, &req.stream, &req.consumer_group).await?;
        let opts = sub_req_to_opts(req);
        let mut rx = self.broker.subscribe(opts).await.map_err(map_broker_err)?;
        let (tx, out_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            while let Some(delivery) =
                tokio::select! { () = tx.closed() => None, delivery=rx.recv()=>delivery }
            {
                if !caller.is_active().await {
                    let _ = tx
                        .send(Err(Status::permission_denied(
                            "credential expired or revoked",
                        )))
                        .await;
                    break;
                }
                if tx.send(Ok(delivery)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(self.answers(ReceiverStream::new(out_rx))))
    }

    async fn subscribe_bidi(
        &self,
        request: Request<Streaming<ClientControl>>,
    ) -> Result<Response<Self::SubscribeBidiStream>, Status> {
        let caller = self.boundary.grpc(&request).await?;
        let mut inbound = request.into_inner();
        let broker = Arc::clone(&self.broker);
        let (tx, out_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            let mut forward_task: Option<tokio::task::JoinHandle<()>> = None;
            let mut report_failures = false;
            while let Some(item) = inbound.next().await {
                let Ok(ctrl) = item else { break };
                match ctrl.control {
                    Some(v1::client_control::Control::Subscribe(sub_req)) => {
                        if let Err(err) = check_consume(
                            &caller,
                            &sub_req.namespace,
                            &sub_req.stream,
                            &sub_req.consumer_group,
                        )
                        .await
                        {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        if let Some(prev) = forward_task.take() {
                            prev.abort();
                        }
                        report_failures = sub_req.report_failed_answers;
                        match broker.subscribe(sub_req_to_opts(sub_req)).await {
                            Ok(mut rx) => {
                                let tx_clone = tx.clone();
                                let caller = caller.clone();
                                forward_task = Some(tokio::spawn(async move {
                                    while let Some(delivery) = tokio::select! { () = tx_clone.closed() => None, delivery=rx.recv()=>delivery }
                                    {
                                        if !caller.is_active().await {
                                            let _ = tx_clone
                                                .send(Err(Status::permission_denied(
                                                    "credential expired or revoked",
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
                        if let Err(err) =
                            check_consume(&caller, &ack.namespace, &ack.stream, &ack.consumer_group)
                                .await
                        {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        let failure = ack_failure(&broker, ack).await;
                        if let Some(failure) = failure.filter(|_| report_failures) {
                            let _ = tx.send(Ok(failure)).await;
                        }
                    }
                    Some(v1::client_control::Control::Nack(nack)) => {
                        if let Err(err) = check_consume(
                            &caller,
                            &nack.namespace,
                            &nack.stream,
                            &nack.consumer_group,
                        )
                        .await
                        {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                        let failure = nack_failure(&broker, nack).await;
                        if let Some(failure) = failure.filter(|_| report_failures) {
                            let _ = tx.send(Ok(failure)).await;
                        }
                    }
                    None => {}
                }
            }
            if let Some(task) = forward_task {
                task.abort();
            }
        });

        Ok(Response::new(self.answers(ReceiverStream::new(out_rx))))
    }

    async fn ack(&self, request: Request<AckRequest>) -> Result<Response<AckResponse>, Status> {
        let caller = self.boundary.grpc(&request).await?;
        let req = request.into_inner();
        check_consume(&caller, &req.namespace, &req.stream, &req.consumer_group).await?;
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
        let caller = self.boundary.grpc(&request).await?;
        let req = request.into_inner();
        check_consume(&caller, &req.namespace, &req.stream, &req.consumer_group).await?;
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
        let caller = self.boundary.grpc(&request).await?;
        if caller.is_stream_grant() {
            return Err(Status::permission_denied(
                "dynamic reply streams require separate authorization",
            ));
        }
        let req = request.into_inner();
        let mut event = req
            .event
            .ok_or_else(|| Status::invalid_argument("missing event envelope"))?;
        admit(
            &self.security,
            &caller,
            &req.namespace,
            &req.stream,
            &mut event,
        )
        .await?;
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
        let caller = self.boundary.grpc(&request).await?;
        if caller.is_stream_grant() {
            return Err(Status::permission_denied(
                "dynamic reply streams require separate authorization",
            ));
        }
        let req = request.into_inner();
        let mut event = req
            .event
            .ok_or_else(|| Status::invalid_argument("missing event envelope"))?;
        admit(
            &self.security,
            &caller,
            &req.namespace,
            &req.stream,
            &mut event,
        )
        .await?;
        let mut rx = self
            .broker
            .request_stream(&req.namespace, &req.stream, event, req.timeout_ms)
            .await
            .map_err(map_broker_err)?;

        let (tx, out_rx) = mpsc::channel(64);
        tokio::spawn(async move {
            while let Some((env, is_final)) = rx.recv().await {
                if !caller.is_active().await {
                    let _ = tx
                        .send(Err(Status::permission_denied(
                            "credential expired or revoked",
                        )))
                        .await;
                    break;
                }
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

        Ok(Response::new(self.answers(ReceiverStream::new(out_rx))))
    }
}

/// gRPC implementation of `chaski.v1.AdminService`.
#[derive(Debug, Clone)]
pub struct GrpcAdminService {
    boundary: Arc<Boundary>,
    broker: Arc<Broker>,
}

impl GrpcAdminService {
    /// Creates a new [`GrpcAdminService`] behind the shared authentication boundary.
    pub(crate) const fn new(broker: Arc<Broker>, boundary: Arc<Boundary>) -> Self {
        Self { boundary, broker }
    }
}

#[tonic::async_trait]
impl AdminService for GrpcAdminService {
    async fn create_stream(
        &self,
        request: Request<CreateStreamRequest>,
    ) -> Result<Response<StreamInfo>, Status> {
        let (ns, name) = request
            .get_ref()
            .config
            .as_ref()
            .map(|cfg| (cfg.namespace.clone(), cfg.name.clone()))
            .unwrap_or_default();
        self.boundary
            .grpc_admin(&request, Action::CreateStream, &ns, &name)
            .await?;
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
        self.boundary
            .grpc_admin(
                &request,
                Action::Subscribe,
                &request.get_ref().namespace,
                &request.get_ref().name,
            )
            .await?;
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
        self.boundary
            .grpc_admin(&request, Action::Admin, "*", "streams")
            .await?;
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
        self.boundary
            .grpc_admin(
                &request,
                Action::DeleteStream,
                &request.get_ref().namespace,
                &request.get_ref().name,
            )
            .await?;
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
        self.boundary
            .grpc_admin(&request, Action::Admin, "*", "compact_stream")
            .await?;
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
        self.boundary
            .grpc_admin(&request, Action::Admin, "*", "get_consumer_group")
            .await?;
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
        self.boundary
            .grpc_admin(&request, Action::Admin, "*", "list_consumer_groups")
            .await?;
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
        self.boundary
            .grpc_admin(&request, Action::Admin, "*", "reset_cursor")
            .await?;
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

/// Acknowledges a delivery. Returns what to tell the subscriber if that had no effect.
async fn ack_failure(broker: &Broker, req: AckRequest) -> Option<Delivery> {
    let failure = match broker
        .ack_async(
            &req.namespace,
            &req.stream,
            &req.consumer_group,
            &req.delivery_id,
        )
        .await
    {
        Ok(true) => return None,
        Ok(false) => BrokerError::DeliveryNotFound(req.delivery_id.clone()),
        Err(error) => error,
    };
    Some(failed_answer(
        req.namespace,
        req.stream,
        req.delivery_id,
        failure,
    ))
}

/// Refuses a delivery. Returns what to tell the subscriber if that had no effect.
async fn nack_failure(broker: &Broker, req: NackRequest) -> Option<Delivery> {
    let failure = broker
        .nack(
            &req.namespace,
            &req.stream,
            &req.consumer_group,
            &req.delivery_id,
            &req.reason,
            req.retry_delay_ms,
        )
        .await
        .err()?;
    Some(failed_answer(
        req.namespace,
        req.stream,
        req.delivery_id,
        failure,
    ))
}

/// Tells a subscriber that its answer to `delivery_id` had no effect.
fn failed_answer(
    namespace: String,
    stream: String,
    delivery_id: String,
    failure: BrokerError,
) -> Delivery {
    let not_pending = matches!(failure, BrokerError::DeliveryNotFound(_));
    Delivery {
        delivery_id,
        namespace,
        stream,
        failed_answer: Some(v1::FailedAnswer {
            not_pending,
            error: map_broker_err(failure).message().to_owned(),
        }),
        ..Delivery::default()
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
    if let BrokerError::Log(ref e) = err {
        if let Some(reason) = e.capacity() {
            return Status::resource_exhausted(reason);
        }
        if matches!(e, chaski_log::LogError::Fenced) {
            return Status::unavailable("storage fenced, outcome unknown");
        }
    }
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
        BrokerError::ForkConflict { .. } | BrokerError::ChainTooLong { .. } => {
            Status::failed_precondition(err.to_string())
        }
        BrokerError::ControlPlane(_)
        | BrokerError::Delivery(_)
        | BrokerError::Log(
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
