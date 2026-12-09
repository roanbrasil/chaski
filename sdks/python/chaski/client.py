"""Zero-dependency HTTP/JSON client for Chaski Broker, Schema Registry, Agents, AI, MCP, A2A, and Observability."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class ChaskiError(RuntimeError):
    """Raised when the Chaski broker returns an HTTP error."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message


class ChaskiClient:
    """Synchronous zero-dependency Python client for Chaski."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8080",
        *,
        api_key: str | None = None,
        agent_id: str = "",
        namespace: str = "default",
        timeout: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.agent_id = agent_id
        self.namespace = namespace
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        body: Any | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> Any:
        url = f"{self.base_url}{path}"
        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        if self.agent_id:
            headers["X-Chaski-Agent-Id"] = self.agent_id
        if self.namespace:
            headers["X-Chaski-Namespace"] = self.namespace
        if extra_headers:
            headers.update(extra_headers)

        data: bytes | None = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                if not raw:
                    return None
                return json.loads(raw)
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", "replace")
            raise ChaskiError(exc.code, err_body) from exc

    # --- Streams & Events ---

    def healthz(self) -> dict[str, Any]:
        return self._request("GET", "/healthz")

    def create_stream(
        self,
        name: str,
        *,
        namespace: str | None = None,
        partitions: int = 1,
        schemaless: bool = True,
    ) -> dict[str, Any]:
        ns = namespace or self.namespace
        return self._request(
            "POST",
            "/admin/v1/streams",
            {
                "namespace": ns,
                "name": name,
                "partitions": partitions,
                "schemaless": schemaless,
            },
        )

    def list_streams(self) -> list[dict[str, Any]]:
        res = self._request("GET", "/admin/v1/streams")
        return res.get("streams", [])

    def publish(
        self,
        stream: str,
        event_type: str,
        payload: Any,
        *,
        namespace: str | None = None,
        event_id: str = "",
        partition_key: str = "",
        task_id: str = "",
        correlation_id: str = "",
        causation_id: str = "",
        source: str = "",
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        return self._request(
            "POST",
            f"/v1/namespaces/{ns}/streams/{st}/events",
            {
                "id": event_id,
                "type": event_type,
                "source": source or f"agent://{self.agent_id or 'python-sdk'}",
                "partition_key": partition_key,
                "task_id": task_id,
                "correlation_id": correlation_id,
                "causation_id": causation_id,
                "payload": payload,
            },
        )

    def read_events(
        self,
        stream: str,
        *,
        namespace: str | None = None,
        from_sequence: int = 1,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        res = self._request(
            "GET",
            f"/v1/namespaces/{ns}/streams/{st}/events?from_sequence={from_sequence}&limit={limit}",
        )
        return res.get("events", [])

    # --- Schema Registry ---

    def register_schema(
        self,
        subject: str,
        schema: str,
        *,
        schema_type: str = "JSON",
    ) -> dict[str, Any]:
        subj = urllib.parse.quote(subject, safe="")
        return self._request(
            "POST",
            f"/subjects/{subj}/versions",
            {"schemaType": schema_type, "schema": schema},
        )

    # --- Agents & Tasks ---

    def register_agent(
        self,
        agent_id: str,
        capabilities: list[dict[str, Any]],
        *,
        name: str = "",
        model: str = "",
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/agents",
            {
                "agent_id": agent_id,
                "namespace": namespace or self.namespace,
                "name": name or agent_id,
                "model": model,
                "capabilities": capabilities,
            },
        )

    def submit_task(
        self,
        capability: str,
        input_data: Any,
        *,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/tasks",
            {
                "namespace": namespace or self.namespace,
                "capability": capability,
                "input": input_data,
            },
        )

    # --- AI, MCP & A2A Gateways ---

    def ai_chat(
        self,
        model: str,
        messages: list[dict[str, str]],
        *,
        temperature: float = 0.0,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/ai/v1/chat/completions",
            {"model": model, "temperature": temperature, "messages": messages},
        )

    def mcp_rpc(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return self._request(
            "POST",
            "/mcp",
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            extra_headers={"Mcp-Method": method},
        )

    def a2a_agent_card(self) -> dict[str, Any]:
        return self._request("GET", "/.well-known/agent-card.json")

    def a2a_send_message(self, skill: str, text: str) -> dict[str, Any]:
        return self._request(
            "POST",
            "/a2a/v1/message:send",
            {
                "skill": skill,
                "namespace": self.namespace,
                "message": {"role": "user", "parts": [{"text": text}]},
            },
        )

    # --- Security & Observability ---

    def verify_audit(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/auth/audit/verify")

    def causation_graph(self, *, task_id: str = "") -> dict[str, Any]:
        qs = f"?task_id={urllib.parse.quote(task_id)}" if task_id else ""
        return self._request("GET", f"/admin/v1/causation{qs}")

    def topology(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/topology")

    def redrive_dlq(self, stream: str, *, namespace: str | None = None) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        return self._request("POST", f"/admin/v1/dlq/{ns}/{st}/redrive", {})
