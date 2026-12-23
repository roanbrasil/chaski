# Chaski Runnable Samples

[Exemplos por menu e triagem integrada](../docs/guides/samples.md)

| Sample | Command | What it demonstrates |
| :--- | :--- | :--- |
| **Pub/Sub + Request-Reply** | `cargo run -p chaski-client --example pubsub_reqrep` | Embedded server, partitioned streams, consumer group ack, and synchronous request-reply over gRPC. |
| **Schema Evolution & PII** | `cargo run -p chaski-schema --example schema_evolution` | JSON Schema registration, `BACKWARD_TRANSITIVE` compatibility enforcement, diffing, and automatic PII extraction. |
| **Orchestrator + Action-Bound HITL** | `cargo run -p chaski-agents --example orchestrator_hitl` | Agent registry, capability routing, Task FSM (`SUBMITTED -> WORKING -> INPUT_REQUIRED -> COMPLETED`), cryptographic `args_sha256` HITL approval, and artifacts. |
| **Blackboard Pattern (CAS KV + Object Store)** | `cargo run -p chaski-agents --example blackboard_kv` | Multi-agent Blackboard coordination using optimistic CAS (`expected_version`) and content-addressed SHA-256 artifacts. |
| **Built-in AI Gateway (Fallback, Guardrails & Audit)** | `cargo run -p chaski-gateway-ai --example ai_gateway_demo` | Multi-provider fallback chain, PII email redaction, prompt-injection guardrail, virtual key budget, and `_sys.audit.llm` audit events. |
| **Native MCP `2026-07-28` Server & Proxy** | `cargo run -p chaski-gateway-mcp --example mcp_gateway_demo` | MCP `2026-07-28` `server/discover`, built-in broker tools (`chaski_publish`), external MCP server federation into `AgentRegistry`, allowlist enforcement, and `_sys.audit.mcp` audit trail. |
| **Native A2A `v1.0` Server & Federation** | `cargo run -p chaski-gateway-a2a --example a2a_federation_demo` | Signed `/.well-known/agent-card.json`, local skill routing, external A2A `v1.0` agent federation into `AgentRegistry`, transparent task delegation, and `_sys.audit.a2a` audit trail. |
| **Zero-Trust Security, Per-Event ACLs & Audit Chain** | `cargo run -p chaski-auth --example zero_trust_security_demo` | Salted API keys, HS256 JWTs, per-event-type publish ACLs (blocking agents from forging `approval.decided`), live Policy-as-Events (`_sys.policies`), and tamper-evident `_sys.audit.security` hash-chain verification. |
| **Causation Graph, Replay Diff & DLQ Redrive** | `cargo run -p chaski-core --example observability_replay_demo` | Causation DAG & orphan detection, stream replay + field-level regression diff, and per-group DLQ triage & redrive. |
| **3-Node Raft Cluster (Failover & Catch-Up)** | `cargo run -p chaski-log --example raft_cluster_demo` | 3-node Raft election, quorum log replication, split-brain rejection, automatic failover, and partition-heal catch-up. |
| **Live Web Console Demo Seeder** | `cargo run -p chaski-cli -- server` then `bash examples/seed_demo.sh` | Seeds streams, contract-enforced JSON Schema with PII markers, live events, agents, tasks, and a pending HITL approval to explore live at `http://127.0.0.1:8080/ui`. |
| **Agentic Commerce B2B (Auto-HITL + External MCP Rail)** | `python3 examples/agentic-commerce-b2b/run_commerce_demo.py` | End-to-end B2B negotiation with Zero-Trust auth, prompt-injection guardrails, Ed25519 mandates/agreements, `$500` Auto-HITL escalation, pluggable `x402`/`AP2`/`ACP`/`Pix` MCP rail adapter, and hash-chained audit verification. |
