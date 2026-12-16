"""Plug-and-play Chaski MCP + Zero-Trust adapter for OpenAI Agents SDK & Claude Agent SDK.

Connects any MCP-compatible agent directly to Chaski's stateless Streamable HTTP `/mcp` endpoint
with per-agent identity (`x-chaski-agent-id`), enforcing Policy-as-Code Least-Privilege Tool
Sandboxing and automatic Action-Bound HITL escalation.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any


class ChaskiMcpAgentAdapter:
    """Zero-dependency MCP 2026-07-28 client with sandboxed tool execution & HITL handling."""

    def __init__(self, base_url: str = "http://127.0.0.1:8080", *, agent_id: str = "agent:assistant") -> None:
        self.base_url = base_url.rstrip("/")
        self.agent_id = agent_id

    def list_tools(self) -> list[dict[str, Any]]:
        """Discover all native Chaski MCP tools + registered upstream proxy tools."""
        _, body = self._rpc("tools/list", {})
        return list(body.get("result", {}).get("tools", []))

    def call_tool(self, name: str, arguments: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """Invoke a sandboxed MCP tool.

        Returns:
            `(200, result)` when allowed and executed.
            `(202, {status: "hitl_approval_required", approval_id, ...})` when escalated to HITL.
            `(403, error)` when blocked by Policy-as-Code Tool Sandbox or rate cap.
        """
        return self._rpc("tools/call", {"name": name, "arguments": arguments})

    def _rpc(self, method: str, params: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}/mcp",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "x-chaski-agent-id": self.agent_id,
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))
