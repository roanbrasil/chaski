# Pluggable External MCP Payment Rail Adapter (`x402` / `AP2` / `ACP` / `Pix`)

Reference external MCP server (`2026-07-28` Streamable HTTP) exposing standardized payment and conditional escrow tools **outside** the Chaski broker core:

- `payment.authorize` — Authorize payment bound to `agreement_id` + `mandate_id` on `x402-usdc`, `google-ap2`, `openai-acp`, or `pix-br`
- `payment.capture` — Capture an authorization and return a canonical settlement receipt
- `escrow.lock` — Lock conditional escrow bound to `agreement_id`
- `escrow.release` — Release escrow upon presenting `delivery_proof_sha256`

## Register in Chaski

```bash
# 1. Start the external rail adapter
python3 examples/agentic-commerce-b2b/rails/mcp_rail_adapter.py --port 18390

# 2. Register it as an upstream MCP server in Chaski (proxied through ToolSandbox + Auto-HITL)
curl -X POST http://127.0.0.1:8080/admin/v1/mcp/servers \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "rails",
    "endpoint": "http://127.0.0.1:18390/mcp",
    "allow_private_urls": true,
    "allowed_tools": ["payment.authorize", "payment.capture", "escrow.lock", "escrow.release"]
  }'
```

Agents then call `rails__escrow.lock` / `rails__escrow.release` / `rails__payment.authorize` / `rails__payment.capture` via Chaski's `/mcp` endpoint, inheriting Zero-Trust auth, `hitl_cost_threshold_usd` Auto-HITL escalation, and `_sys.audit.security` hash-chained auditing automatically.
