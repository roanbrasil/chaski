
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
