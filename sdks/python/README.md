
### Clusters

Pass the addresses of all members. The client leaves a member that fails, and goes to the leader
when a member names it:

```python
client = ChaskiClient(["https://chaski-1:8080", "https://chaski-2:8080", "https://chaski-3:8080"])
client.publish("orders", "order.created", {"id": 7})
```

Reads and publications are tried again for `retry_seconds` (30 by default), with growing pauses. A
publication keeps its event ID, so the broker stores it once. Other changes, such as
`create_stream`, are tried again only if they were never sent: after an error, check the state and
call again. The leader is used only if its address is in the list, because every call carries the
API key. Write the addresses as in `CHASKI_CLUSTER_CLIENT_HTTP` of the brokers.

### Auditable semantic delivery

Use a trusted controller to pass a versioned subscription preview request and
a source event to the optional SQLite journal. Keep subscriptions and routes
under operator control. Use a private persistent directory and a separate
journal per trust boundary. The source stream and event ID must be stable.

```python
from pathlib import Path
from chaski import ChaskiClient
from chaski.delivery import SemanticDelivery

controller = ChaskiClient(url, api_key=admin_token)
router = SemanticDelivery(controller, Path("decisions.db"),
    {"geo": "addresses"}, {"geo": ChaskiClient(url, api_key=addresses_producer_token)})
request = dict(namespace="default", stream_id="poi", contract_version="1",
               intent="hotel moved", attributes={"region": "QC"},
               subscriptions=[dict(agent_id="geo", interest="hotel moved",
                                   min_similarity=0.8, requires={"region": "QC"})])
router.deliver(request, "event-731", "HotelMoved", {"id": "731"})
print(router.audit("poi", "event-731"))
```

Register the agent first and create the destination with sync_on_publish
enabled. Each target requires its own authorized producer when stream access
is enabled. The controller pins the matcher revision, saves the selected
agents, stream identities, contract, cache status and input digest before
sending, then records broker receipts. An empty target set is a recorded
no-match. A receipt confirms publication only. It does not prove agent execution.

On interruption, retry deliver with identical inputs and the same journal.
Only pending destinations are retried. Completed decisions return locally
without matching again. A new contract or changed inputs require a new event
ID. Keep source events available until completion. No payload or token is
journaled. The journal is local, mutable and requires backups. Protect its
identifiers as sensitive metadata. Deterministic IDs use the broker's retained
idempotency records. This is not an atomic multi-stream transaction. A crash
between broker append and its metadata commit can still cause redelivery.
Use idempotent consumers and acknowledge the source after all publishes succeed.

From the repository root run
`PYTHONPATH=sdks/python CHASKI_BIN=target/debug/chaski-server python3 tools/check_semantic_delivery.py`
for a disposable protected broker test.

### Consumer confirmation across restarts

Enable `CHASKI_AUDIT_ACKS=true` on the broker before consuming. It defaults
to false. Protect the admin API with `CHASKI_STREAM_ADMIN_TOKEN` and restrict
controller access. The setting records all positive durable group ACKs,
including ordinary non-semantic messages. It adds metadata writes and retains
one record per stream incarnation, group, partition and sequence. Budget disk
space before enabling it. Receipts persist by default. Set CHASKI_ACK_RETENTION_SECONDS to a positive interval to expire them asynchronously. There is no historical backfill.
Turning the feature off disables recording and lookup without deleting records.

```python
report = router.audit_consumption("poi", "event-731", {"geo": "geo-workers"})
ack = report["acknowledgements"]["geo"]
```

The SDK joins the original local decision and broker publication receipts
with the broker's ACK index. Provide an expected consumer group per selected
agent. A null entry means there is no recorded confirmation. Check receipts
to distinguish an outstanding publication. A disabled index or changed stream
identity returns an error. The evidence is in the broker database, so a live
broker and the original controller journal are both needed for this view.

The first positive ACK and lease removal commit together. Duplicates do not
replace evidence. A replay of the same position preserves the original receipt.
Negative ACKs and lease expiration do not create evidence. The consumer ID is
a client identifier. This record establishes a broker ACK, not independent
proof of business outcomes. The index is not a signed audit trail.

The admin GET endpoint is `/admin/v1/streams/{ns}/{name}/ack-receipt` with
query fields `stream_id`, `group`, `partition`, and `sequence`. Receipts
include delivery and consumer IDs, attempt and server receive time in nanoseconds.
