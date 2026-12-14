#!/usr/bin/env python3
"""End-to-End EDAA Support-Triage Reference Demo on Chaski (zero external deps)."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdks" / "python"))

from chaski.client import ChaskiClient  # noqa: E402


def main() -> None:
    base_url = os.environ.get("CHASKI_HTTP_URL", "http://127.0.0.1:8080")
    client = ChaskiClient(base_url, namespace="default")
    print(f"Connected to Chaski at {base_url}")

    # 1. Streams + JSON Schema + Reflection Policy
    for name, schemaless in [
        ("cases.classified", False),
        ("cases.baseline", True),
        ("cases.candidate", True),
    ]:
        try:
            client.create_stream(name, partitions=1, schemaless=schemaless)
        except urllib.error.HTTPError as exc:
            if exc.code != 409:
                raise

    schema = json.dumps(
        {
            "type": "object",
            "required": ["case_id", "category", "severity"],
            "properties": {
                "case_id": {"type": "string"},
                "category": {"type": "string", "enum": ["billing", "technical", "other"]},
                "severity": {"type": "string", "enum": ["low", "medium", "high"]},
            },
        }
    )
    client.register_schema("cases.classified-value", schema)
    client.register_reflection_policy("cases.classified", "cases.repair", max_repair_attempts=2)
    print("[1/4] Schema & Reflection Policy registered on cases.classified")

    # Malformed LLM output -> triggers 422 + chaski.schema.repair_requested
    try:
        client.publish(
            "cases.classified",
            {"case_id": "c1", "category": "billing"},  # missing severity
            event_type="case.classified",
            source="agent://triage-v1",
            correlation_id="c1",
        )
    except urllib.error.HTTPError as exc:
        print(f"      Malformed output intercepted (HTTP {exc.code}) -> routed to cases.repair")

    # Self-corrected output succeeds
    client.publish(
        "cases.classified",
        {"case_id": "c1", "category": "billing", "severity": "high"},
        event_type="case.classified",
        source="agent://triage-v1",
        correlation_id="c1",
    )
    print("      Self-corrected output accepted on cases.classified")

    # 2. Two-Phase Budget Guard
    client.upsert_budget("triage-tenant", max_usd=1.0, max_tokens=1000)
    client.reserve_budget("triage-tenant", reservation_id="llm-1", estimated_usd=0.60, estimated_tokens=600)
    try:
        client.reserve_budget("triage-tenant", reservation_id="llm-2", estimated_usd=0.60, estimated_tokens=600)
    except urllib.error.HTTPError as exc:
        print(f"[2/4] Parallel fan-out budget overrun blocked (HTTP {exc.code})")
    settled = client.settle_budget("triage-tenant", "llm-1", actual_usd=0.18, actual_tokens=180)
    print(f"      Settled llm-1 -> available_tokens={settled['available_tokens']}")

    # 3. Event-Sourced Saga with Reverse Compensation
    saga = client.start_saga(
        "refund_saga_c1",
        [
            {"name": "lookup_invoice", "action": "billing.lookup_invoice"},
            {
                "name": "issue_refund",
                "action": "billing.issue_refund",
                "compensation": "billing.reverse_refund",
            },
            {"name": "send_reply", "action": "comms.send_reply"},
        ],
    )
    sid = saga["id"]
    client.complete_saga_step(sid, "lookup_invoice", {"invoice": "INV-1001", "amount": 49.0})
    client.complete_saga_step(sid, "issue_refund", {"refund_id": "REF-9001"})
    client.fail_saga_step(sid, "send_reply", "SMTP permanent bounce")
    comp = client.complete_saga_compensation(sid, "issue_refund")
    print(f"[3/4] Saga {sid} compensated cleanly -> status={comp['status']}")

    # 4. Baseline vs Candidate Eval Drift Gate
    for cid, cat in [("c1", "billing"), ("c2", "technical"), ("c3", "billing")]:
        client.publish("cases.baseline", {"category": cat}, event_type="case.classified", correlation_id=cid)
    for cid, cat in [("c1", "billing"), ("c2", "technical"), ("c3", "technical")]:
        client.publish("cases.candidate", {"category": cat}, event_type="case.classified", correlation_id=cid)

    report = client.eval_compare(
        "cases.baseline",
        "cases.candidate",
        name="triage-prompt-v2",
        event_type="case.classified",
        min_pass_rate=0.95,
    )
    print(
        f"[4/4] Eval Drift Gate: pass_rate={report['pass_rate']:.2f}, "
        f"drifted={report['drifted_cases']}, gate_passed={report['gate_passed']}"
    )


if __name__ == "__main__":
    main()
