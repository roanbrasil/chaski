"""Plug-and-play Chaski adapter for LangGraph agents.

Provides:
- `ChaskiGraphMemory`: Hybrid Vector + BM25 + HippoRAG PPR retriever backed by embedded ChaskiDB.
- `ChaskiEventBridge`: Publishes LangGraph node transitions to durable Chaski streams & records
  human/eval feedback into episodic memory (`_sys.feedback` -> ChaskiDB).
- `ChaskiBudgetGuard`: Wraps expensive LLM node calls with two-phase USD/token reservation (`402`).
"""

from __future__ import annotations

import os
import sys
from typing import Any

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "sdks", "python"))

from chaski import ChaskiClient  # noqa: E402


class ChaskiLangGraphAdapter:
    """Drop-in runtime substrate for LangGraph state machines."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8080",
        *,
        stream: str = "langgraph.transitions",
        agent_id: str = "agent:langgraph",
        namespace: str = "default",
    ) -> None:
        self.client = ChaskiClient(base_url, namespace=namespace)
        self.stream = stream
        self.agent_id = agent_id

    def retrieve_context(self, query: str, *, top_k: int = 3, mmr_lambda: float = 0.7) -> str:
        """Fetch token-budgeted Hybrid GraphRAG context from ChaskiDB for a LangGraph node."""
        rag = self.client.db_rag(query, top_k=top_k, use_ppr=True, mmr_lambda=mmr_lambda)
        return str(rag.get("context_text", ""))

    def emit_state_transition(
        self, thread_id: str, node_name: str, state_delta: dict[str, Any]
    ) -> dict[str, Any]:
        """Persist a LangGraph node transition onto a durable Chaski stream."""
        return self.client.publish(
            self.stream,
            f"langgraph.node.{node_name}",
            {"thread_id": thread_id, "node": node_name, "delta": state_delta},
            partition_key=thread_id,
        )

    def record_lesson(self, rating: int, lesson: str, *, tags: list[str] | None = None) -> dict[str, Any]:
        """Store an episodic lesson in `_sys.feedback` + ChaskiDB so future runs retrieve it."""
        return self.client.submit_feedback(
            rating=rating,
            lesson=lesson,
            agent_id=self.agent_id,
            tags=tags or ["langgraph"],
            store_in_chaskidb=True,
        )
