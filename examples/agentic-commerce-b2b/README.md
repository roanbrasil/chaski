# Agentic Commerce B2B Demo (Chaski as Agentic Broker)

End-to-end executable reference flow demonstrating **Chaski** as the **Agentic Broker / Orchestration & Governance Engine** behind B2B *Agentic Commerce* (while keeping payment rails like `x402`, `AP2`, `ACP`, Stripe, or Pix outside the broker core as pluggable adapters).

## What this demo verifies against a live `chaski-server`

1. **Zero-Trust Identity & Enforcement:** Issues separate API keys for `admin:ops`, `agent:buyer-acme`, `agent:seller-cloud-a`, and `agent:seller-cloud-b`, then enables `enforce_mode: true`.
2. **Contract-First Commerce Schemas:** Registers JSON Schemas for `commerce.rfqs` and `commerce.agreements` in Chaski's Schema Registry.
3. **Anti-Prompt-Injection Guardrails:** Blocks a malicious vendor offer containing a prompt-injection payload (`HTTP 422`) at the broker data plane before it reaches the buyer agent.
4. **Multi-Vendor RFQ & Agreement Signing:** Compares competing offers from two sellers and seals the winning ZOPA terms into a deterministic SHA-256 `agreement_id`.
5. **Policy-as-Code Auto-HITL via MCP `ToolSandbox`:**
   - Purchase within mandate threshold (`$215 < $500`) executes automatically (`HTTP 200`).
   - High-value purchase (`$1,500 >= $500`) triggers automatic Human-in-the-Loop escalation (`HTTP 202` + `approval_id`).
6. **Pluggable Payment Rail (`mock-x402`):** Settles the approved `agreement_id` outside the broker core and verifies the tamper-evident SHA-256 audit chain via `GET /admin/v1/auth/audit/verify`.

## Run

```bash
# Against an already running Chaski server (default http://127.0.0.1:8080):
python3 examples/agentic-commerce-b2b/run_commerce_demo.py

# Or specify a custom URL:
CHASKI_URL=http://127.0.0.1:8080 python3 examples/agentic-commerce-b2b/run_commerce_demo.py
```
