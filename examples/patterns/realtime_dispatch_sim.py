#!/usr/bin/env python3
"""Reference Pattern #5: Real-Time Event-Driven Multi-Agent Dispatch Simulation.

Demonstrates decoupled micro-agents coordinating over Chaski streams, AI Gateway,
MCP 2026-07-28, A2A v1.0, and Causation Graph verification (inspired by Cloud Native
Days & Solace Agent Mesh architectures).

Usage:
  1. Start Chaski: `cargo run -p chaski-cli -- server`
  2. Run: `PYTHONPATH=sdks/python python3 examples/patterns/realtime_dispatch_sim.py`
"""

from __future__ import annotations

import os
import sys
from chaski import ChaskiClient


def run_simulation(base_url: str) -> None:
    client = ChaskiClient(base_url, agent_id="dispatch-sim")
    assert client.healthz()["status"] == "ok"

    # 1. Create domain streams
    for stream in ("rides.requested", "rides.dispatched", "rides.billed"):
        try:
            client.create_stream(stream, schemaless=True)
        except Exception:
            pass  # already exists

    # 2. Register 3 specialized micro-agents
    for aid, cap, desc in [
        ("pricing-agent", "ride.price", "Computes dynamic surge pricing"),
        ("matcher-agent", "ride.match", "Matches rider with nearest driver"),
        ("billing-agent", "ride.bill", "Captures payment & emits receipt"),
    ]:
        client.register_agent(aid, [{"name": cap, "description": desc}], model="chaski-echo")

    # 3. Rider requests a ride (root event)
    task_id = "ride-case-2026"
    e1 = client.publish(
        "rides.requested",
        "ride.requested",
        {"rider": "alice", "pickup": "SFO T2", "dropoff": "Downtown SF"},
        task_id=task_id,
        correlation_id=task_id,
    )
    print(f"1. Rider requested ride -> seq={e1['sequence']} id={e1['message_id']}")

    # 4. Pricing & Matcher agents react asynchronously (chaining causation_id!)
    quote = client.ai_chat(
        "chaski-echo",
        [{"role": "user", "content": "Quote fare for SFO T2 to Downtown SF"}],
    )
    e2 = client.publish(
        "rides.dispatched",
        "driver.assigned",
        {
            "driver_id": "drv-404",
            "eta_min": 4,
            "ai_note": quote["choices"][0]["message"]["content"],
        },
        task_id=task_id,
        correlation_id=task_id,
        causation_id=e1["message_id"],
    )
    print(f"2. Matcher assigned driver -> seq={e2['sequence']} caused_by={e1['message_id']}")

    # 5. Billing agent reacts to driver.assigned
    e3 = client.publish(
        "rides.billed",
        "ride.charged",
        {"amount_usd": 42.50, "status": "captured"},
        task_id=task_id,
        correlation_id=task_id,
        causation_id=e2["message_id"],
    )
    print(f"3. Billing captured payment -> seq={e3['sequence']} caused_by={e2['message_id']}")

    # 6. Verify MCP 2026-07-28 discovery, A2A v1.0 Agent Card, Causation DAG & Topology
    mcp_disc = client.mcp_rpc("server/discover")
    a2a_card = client.a2a_agent_card()
    graph = client.causation_graph(task_id=task_id)
    topo = client.topology()

    assert mcp_disc["result"]["supportedVersions"][0] == "2026-07-28"
    assert a2a_card["protocolVersion"] == "1.0"
    assert len(graph["nodes"]) >= 3
    assert graph["max_depth"] >= 3
    assert len(graph["orphan_ids"]) == 0

    print(
        f"4. Verified end-to-end: MCP={mcp_disc['result']['supportedVersions'][0]} "
        f"A2A={a2a_card['protocolVersion']} "
        f"CausationDAG(nodes={len(graph['nodes'])}, depth={graph['max_depth']}, orphans=0) "
        f"Topology(nodes={len(topo['nodes'])})"
    )


if __name__ == "__main__":
    url = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("CHASKI_HTTP_ENDPOINT", "http://127.0.0.1:8080")
    run_simulation(url)
