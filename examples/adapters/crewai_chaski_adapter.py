"""Plug-and-play Chaski adapter for CrewAI multi-agent crews.

Provides:
- Shared ChaskiDB knowledge base across crew agents.
- Event-driven task handoff via Priority Channel (with anti-starvation aging).
- Goal Watchdog registration so stalled crew objectives trigger automatic replan or HITL escalation.
"""

from __future__ import annotations

import os
import sys
from typing import Any

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "sdks", "python"))

from chaski import ChaskiClient  # noqa: E402


class ChaskiCrewAdapter:
    """Shared memory, priority task handoff & SLA watchdog for CrewAI crews."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8080",
        *,
        queue: str = "crewai.handoff",
        namespace: str = "default",
    ) -> None:
        self.client = ChaskiClient(base_url, namespace=namespace)
        self.queue = queue

    def share_knowledge(self, doc_id: str, title: str, content: str, *, kind: str = "CrewArtifact") -> dict[str, Any]:
        """Persist a crew agent's finding into ChaskiDB for other crew members to query."""
        return self.client.db_upsert_node(doc_id, kind=kind, label=title, content=content)

    def query_knowledge(self, question: str, *, top_k: int = 3) -> dict[str, Any]:
        """Retrieve shared GraphRAG context + observability trace from ChaskiDB."""
        return self.client.db_rag(question, top_k=top_k, use_ppr=True)

    def handoff_task(self, payload: dict[str, Any], *, priority: int = 5) -> dict[str, Any]:
        """Enqueue a prioritized handoff task with anti-starvation aging."""
        return self.client.priority_enqueue(self.queue, payload, priority=priority)

    def claim_next_task(self) -> dict[str, Any]:
        """Claim the highest effective-priority pending handoff task."""
        return self.client.priority_dequeue(self.queue, limit=1)

    def watch_crew_goal(self, objective: str, *, deadline_ms: int = 60_000) -> dict[str, Any]:
        """Register an SLA watchdog on `_sys.goals` for the crew's objective."""
        return self.client.create_goal(objective, deadline_ms=deadline_ms, on_breach="escalate_hitl")
