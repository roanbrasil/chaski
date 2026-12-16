#!/usr/bin/env python3
"""Flagship Chaski demo: Zero-Trust Streaming RAG + Tool Sandbox Auto-HITL + LGPD Crypto-Shredding.

Run against a local Chaski server:
    cargo run -p chaski-cli -- server --data-dir ./chaski-data
    python3 examples/chaskidb-zero-trust-rag/run_demo.py
"""

import json
import os
import sys
import urllib.request

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "sdks", "python"))

from chaski import ChaskiClient  # noqa: E402


def mcp_call(base_url: str, agent_id: str, tool_name: str, arguments: dict) -> tuple[int, dict]:
    data = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        f"{base_url}/mcp",
        data=data,
        headers={"Content-Type": "application/json", "x-chaski-agent-id": agent_id},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def main() -> int:
    base = os.environ.get("CHASKI_HTTP_URL", "http://127.0.0.1:8080").rstrip("/")
    client = ChaskiClient(base)

    # 1. Streaming RAG via Chaski Connect -> ChaskiDB
    client.create_stream("kb.runbooks", partitions=1)
    client.create_connector(
        {
            "id": "demo-rag-sink",
            "kind": "chaski_db_sink",
            "source_stream": "kb.runbooks",
            "entity_kind": "Runbook",
            "id_field": "id",
            "label_field": "title",
            "content_field": "content",
        }
    )
    client.publish(
        "kb.runbooks",
        "runbook.published",
        {
            "id": "rb-pix-1",
            "title": "PIX Refund Policy",
            "content": "Enterprise PIX refunds above $500 require human approval and idempotency key verification.",
        },
    )
    rag = client.db_rag("PIX refund above 500 human approval", top_k=3, use_ppr=True, mmr_lambda=0.7)
    print(f"[1/4] ChaskiDB Streaming GraphRAG: hits={len(rag['seed_hits'])}, latency_ms={rag['trace']['latency_ms']:.2f}")

    # 2. Policy-as-Code Tool Sandboxing + Auto-HITL Escalation on MCP
    client.upsert_sandbox_policy(
        {
            "id": "demo-refund-policy",
            "agent_pattern": "agent:refund-*",
            "allowed_tools": ["chaski.*"],
            "denied_tools": ["chaski.create_stream"],
            "hitl_cost_threshold_usd": 500.0,
        }
    )
    status_deny, _ = mcp_call(base, "agent:refund-bot", "chaski.create_stream", {"name": "rogue"})
    status_hitl, hitl_body = mcp_call(
        base, "agent:refund-bot", "chaski.publish_event", {"stream": "payouts", "amount_usd": 1200.0}
    )
    print(
        f"[2/4] MCP Tool Sandbox: create_stream={status_deny} (denied), "
        f"$1200 payout={status_hitl} ({hitl_body['result']['status']})"
    )

    # 3. Learning & Adaptation Feedback Loop -> ChaskiDB Episodic Memory
    fb = client.submit_feedback(
        rating=5,
        lesson="Escalated $1200 PIX refund to HITL per enterprise policy.",
        agent_id="agent:refund-bot",
        tags=["pix", "hitl"],
    )
    print(f"[3/4] Feedback Loop stored in ChaskiDB node={fb['chaskidb_node_id']}")

    # 4. LGPD/GDPR PII AES-256-GCM Envelope Encryption & Crypto-Shredding
    enc = client.encrypt_pii("cust-lgpd-42", ["email"], {"customer": "cust-lgpd-42", "email": "maria@empresa.com.br"})
    dec_before = client.decrypt_pii(enc["payload"])["payload"]["email"]
    client.shred_subject_key("cust-lgpd-42")
    dec_after = client.decrypt_pii(enc["payload"])["payload"]["email"]
    print(f"[4/4] PII Crypto-Shredding: before='{dec_before}' -> after='{dec_after}'")

    assert len(rag["seed_hits"]) >= 1
    assert status_deny == 403 and status_hitl == 202
    assert dec_before == "maria@empresa.com.br" and dec_after == "[CRYPTO-SHREDDED]"
    print("FLAGSHIP ZERO-TRUST STREAMING RAG DEMO PASSED!")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
