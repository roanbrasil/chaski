# Chaski agent delivery architecture

## Implemented paths

Consumers can use the durable stream without agent discovery. The registry describes which agents could handle a task. A consumer group tracks deliveries independently.

```mermaid
flowchart TD
    Agent[Agent card] --> Registry[Agent registry]
    Registry --> Router[Capability and semantic routing]
    Router --> Candidate[Candidate agent]
    Producer[Producer] --> Broker[Broker]
    Broker --> Log[(Partition log)]
    Log --> Projection[Projection group]
    Log --> Audit[Audit group]
    Projection --> Buffer[Optional SequenceBuffer]
    Buffer --> Batches[Optional snapshot batches]
    Batches --> Durable[Persist effect and checkpoint]
    Durable -->|ACK each original delivery| Broker
    Audit --> History[Process every event]
    History -->|Independent ACKs| Broker
```

The application chooses the [registry](crates/chaski-agents/src/registry.rs) and [consumer helpers](crates/chaski-agents/src/backpressure.rs) independently. Use a buffer only for a single owner of a contiguous sequence. Filtered feeds and permanent gaps can stall.

## Recovery after partial acknowledgement

```mermaid
sequenceDiagram
    participant Broker
    participant Buffer as Consumer buffer
    participant Store as Application storage
    Note over Broker,Store: Restart with checkpoint 2
    Broker->>Buffer: Deliver 5 before retries
    Broker->>Buffer: Deliver 4
    Note over Buffer: Hold 4 and 5 without ACK
    Broker->>Buffer: Redeliver 3
    Buffer->>Store: Apply 3, 4, 5 in sequence
    Store-->>Buffer: Durable success
    Buffer->>Broker: ACK original handles individually
```

The storage step is the consumer's responsibility. The [restart test](crates/chaski-agents/tests/snapshot_restart.rs) checks release and ACK order. It does not implement an application database transaction. Budget fresh visibility time for old leases, retry polling and processing. On failure, resume from the durable checkpoint and handle duplicate effects idempotently. See the [recovery guide](docs/guides/semantic-engine.md).

## Proposed interoperability

Every dotted arrow below represents future integration. Each role can use another implementation. No connection in this diagram is required to run the local features above.

```mermaid
flowchart TD
    Studio[AIDE or another process editor] -.->|Versioned process| Executor[Independent process executor]
    Executor -.->|Capability and constraints| Selector[AyniMesh or another selector]
    Selector -.->|Eligible offer or no match| Executor
    Executor -.->|Recheck policy and reserve budget| Agreement[Durable agreement]
    Agreement -.->|Authorized A2A request| Runtime[Sinew or another agent runtime]
    Runtime -.->|Task status and evidence| Executor
    Runtime -.->|Optional events| Stream[Chaski or another broker]
    Stream -.->|Redacted progress| Studio
```

For a code review, the executor would send capability requirements before sharing a diff. A no-match response stops automatic dispatch. After approval, a stable agreement ID would bind authorization, the execution attempt and the result. Reconcile uncertain outcomes before retrying. Check protocol versions explicitly and keep credentials and raw documents out of progress events.
