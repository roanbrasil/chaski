# AI priorities for Chaski

The following priorities guide future changes. They do not assert that each capability has shipped.

| Priority | First use case |
| --- | --- |
| AI-Enhanced | Explain consumer lag from broker telemetry. |
| AI-Native | Recommend a routing plan from message metadata under explicit delivery constraints. |
| AI-Frontier | Replay routing alternatives on recorded traffic without publishing messages. |

## Decisions for each change

Start from a reproducible baseline. Describe what remains under user control and
which inputs may leave the deployment. Keep provider adapters replaceable and
avoid requiring another portfolio product. Preserve a local test path.

Preserve deterministic partitioning as fallback. Never let inferred similarity change event identity or acknowledge messages.

## Evaluation and release

Track lag, duplicate deliveries and ordering violations. Record model revision, dataset version,
latency and cost per completed task. Choose acceptance limits before evaluation.
Test missing providers, malformed responses and denied permissions.
Run frontier experiments only by explicit opt-in, with external effects disabled.
Document regressions and the rollback procedure before enabling a new default.
