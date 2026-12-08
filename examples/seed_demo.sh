#!/usr/bin/env bash
# Seeds a running Chaski server (http://127.0.0.1:8080) with sample streams,
# JSON/Avro/Protobuf schemas, live events (with PII tags), agents, tasks,
# and a pending HITL refund approval so you can explore the Web Console at /ui!

set -euo pipefail

BASE="${CHASKI_HTTP_ENDPOINT:-http://127.0.0.1:8080}"

echo "==> Seeding Chaski at $BASE ..."

# 1. Register JSON Schema with PII marker for 'invoices-value'
curl -sS -X POST "$BASE/subjects/invoices-value/versions" \
  -H "Content-Type: application/json" \
  -d '{
    "schemaType": "JSON",
    "schema": "{\"title\":\"InvoiceEvent\",\"description\":\"Billing invoice event\",\"type\":\"object\",\"properties\":{\"invoice_id\":{\"type\":\"string\"},\"amount\":{\"type\":\"number\"},\"customer_email\":{\"type\":\"string\",\"x-pii\":true}},\"required\":[\"invoice_id\",\"amount\"]}",
    "metadata": { "owner": "billing-team", "description": "Billing contract with PII email" }
  }' | cat; echo ""

# 2. Create contract-enforced stream 'invoices' and schemaless stream 'agent-events'
curl -sS -X POST "$BASE/admin/v1/streams" \
  -H "Content-Type: application/json" \
  -d '{"namespace":"default","name":"invoices","partitions":2,"schemaless":false}' | cat; echo ""

curl -sS -X POST "$BASE/admin/v1/streams" \
  -H "Content-Type: application/json" \
  -d '{"namespace":"default","name":"agent-events","partitions":3,"schemaless":true}' | cat; echo ""

# 3. Publish sample events (including PII-tagged invoice events!)
curl -sS -X POST "$BASE/v1/namespaces/default/streams/invoices/events" \
  -H "Content-Type: application/json" \
  -d '{"type":"invoice.charged","source":"chaski://billing","partition_key":"c1","task_id":"task-c1","payload":{"invoice_id":"INV-1001","amount":49.0,"customer_email":"alice@acme.com"}}' | cat; echo ""

curl -sS -X POST "$BASE/v1/namespaces/default/streams/invoices/events" \
  -H "Content-Type: application/json" \
  -d '{"type":"invoice.charged","source":"chaski://billing","partition_key":"c3","task_id":"task-c3","payload":{"invoice_id":"INV-3003","amount":480.0,"customer_email":"bob@acme.com"}}' | cat; echo ""

curl -sS -X POST "$BASE/v1/namespaces/default/streams/agent-events/events" \
  -H "Content-Type: application/json" \
  -d '{"type":"case.classified","source":"chaski://triage-agent","partition_key":"c3","task_id":"task-c3","payload":{"case_id":"c3","category":"billing","severity":"high","invoice_id":"INV-3003"}}' | cat; echo ""

# 4. Register specialist agents
curl -sS -X POST "$BASE/admin/v1/agents" \
  -H "Content-Type: application/json" \
  -d '{"agent_id":"triage-agent-1","namespace":"default","name":"Support Triage Agent","model":"claude-sonnet-4","capabilities":[{"name":"support.triage","description":"Classifies incoming support cases"}],"max_concurrency":8}' | cat; echo ""

curl -sS -X POST "$BASE/admin/v1/agents" \
  -H "Content-Type: application/json" \
  -d '{"agent_id":"refund-agent-1","namespace":"default","name":"Billing Refund Agent","model":"llama3.3:70b","capabilities":[{"name":"billing.refund","description":"Processes customer refunds"}],"max_concurrency":4}' | cat; echo ""

# 5. Submit a refund task, transition to WORKING, and create a pending HITL approval!
TASK_ID=$(curl -sS -X POST "$BASE/admin/v1/tasks" \
  -H "Content-Type: application/json" \
  -d '{"namespace":"default","capability":"billing.refund","input":{"case_id":"c3","invoice_id":"INV-3003","amount":480.0}}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["task_id"])')

curl -sS -X POST "$BASE/admin/v1/tasks/$TASK_ID/transition" \
  -H "Content-Type: application/json" \
  -d '{"state":"WORKING"}' | cat; echo ""

curl -sS -X POST "$BASE/admin/v1/tasks/$TASK_ID/approvals" \
  -H "Content-Type: application/json" \
  -d '{"action":"issue_refund","args":{"invoice_id":"INV-3003","amount":480.0},"reason":"Refund $480.00 exceeds $100 autonomous threshold"}' | cat; echo ""

echo ""
echo "Done! Open the live Chaski Web Console at: $BASE/ui"
