"""Zero-dependency HTTP/JSON client for Chaski Broker, Schema Registry, Agents, AI, MCP, A2A, and Observability."""

from __future__ import annotations

import http.client
import json
import random
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Iterator, Sequence
from typing import Any


class ChaskiError(RuntimeError):
    """Raised when the Chaski broker returns an HTTP error."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message
        self.leader: str | None = None
        """Address of the leader, if the member that refused the call named it."""


_BUSY = {429, 502, 503, 504}
"""Answers after which the same publication can succeed, on this member or on another one."""


class ChaskiClient:
    """Synchronous zero-dependency Python client for Chaski.

    For a cluster, pass the addresses of all members as ``base_url``. The client then goes to
    another member when one fails, and to the leader when a member names it. Reads and
    publications are tried again for ``retry_seconds``: 30 with several addresses, 0 with one.
    A publication keeps its event ID, so the broker stores it once. Other changes are tried again
    only if they were never sent. After an error, the next call uses the other member.
    """

    def __init__(
        self,
        base_url: str | Sequence[str] = "http://127.0.0.1:8080",
        *,
        api_key: str | None = None,
        agent_id: str = "",
        namespace: str = "default",
        timeout: float = 15.0,
        retry_seconds: float | None = None,
    ) -> None:
        listed = [base_url] if isinstance(base_url, str) else base_url
        self._addresses = [address.rstrip("/") for address in listed]
        if not self._addresses:
            raise ValueError("at least one address is required")
        self._current = 0
        self.base_url = self._addresses[0]
        if retry_seconds is None:
            retry_seconds = 30.0 if len(self._addresses) > 1 else 0.0
        self.retry_seconds = retry_seconds
        self.api_key = api_key
        self.agent_id = agent_id
        self.namespace = namespace
        self.timeout = timeout

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        if self.agent_id:
            headers["X-Chaski-Agent-Id"] = self.agent_id
        if self.namespace:
            headers["X-Chaski-Namespace"] = self.namespace
        return headers

    @property
    def _address(self) -> str:
        """The member that the next call goes to."""
        return self._addresses[self._current]

    def _move(self, used: int, leader: str | None = None) -> None:
        """Leave a member: go to the leader if it is one of the addresses, else to the next one.

        Only listed addresses are used, because every call carries the API key.
        """
        leader = (leader or "").rstrip("/")
        if leader in self._addresses:
            self._current = self._addresses.index(leader)
        elif self._current == used:  # Else another thread has moved on already.
            self._current = (used + 1) % len(self._addresses)

    def _request(
        self,
        method: str,
        path: str,
        body: Any | None = None,
        extra_headers: dict[str, str] | None = None,
        *,
        repeatable: bool | None = None,
    ) -> Any:
        """Send a call. ``repeatable`` says that doing it twice changes nothing more."""
        if repeatable is None:
            repeatable = method == "GET"
        deadline = time.monotonic() + self.retry_seconds
        pause, tries = 0.1, 0
        while True:
            used = self._current
            try:
                url = self._addresses[used] + path
                return self._send(method, url, body, extra_headers)
            except ChaskiError as exc:
                again = repeatable and exc.status in _BUSY
                if exc.status in _BUSY - {429}:
                    self._move(used, exc.leader)
                if exc.status == 429:
                    tries = len(self._addresses) - 1  # Every member would pass it to this one.
                error: Exception = exc
            except (OSError, http.client.HTTPException) as exc:
                reason = getattr(exc, "reason", exc)
                unsent = isinstance(reason, (ConnectionRefusedError, socket.gaierror))
                again = repeatable or unsent
                self._move(used)
                error = exc
            tries += 1
            wait = 0.0
            if tries % len(self._addresses) == 0:
                wait = pause * random.uniform(0.5, 1.0)
                pause = min(pause * 2, 2.0)
            if not again or time.monotonic() + wait >= deadline:
                raise error
            time.sleep(wait)

    def _send(
        self,
        method: str,
        url: str,
        body: Any | None,
        extra_headers: dict[str, str] | None,
    ) -> Any:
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
                pin = headers.get("Chaski-Matcher")
                if pin and resp.headers.get_all("Chaski-Matcher") != [pin]:
                    raise ChaskiError(502, "Missing or incompatible matcher revision")
                raw = resp.read().decode("utf-8")
                if not raw:
                    return None
                return json.loads(raw)
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", "replace")
            error = ChaskiError(exc.code, err_body)
            error.leader = exc.headers.get("chaski-leader")
            raise error from exc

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
        encrypted: bool = False,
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
                **({"encrypted": True} if encrypted else {}),
            },
        )

    def list_streams(self) -> list[dict[str, Any]]:
        res = self._request("GET", "/admin/v1/streams")
        return res if isinstance(res, list) else res.get("streams", [])

    def fork_stream(
        self, stream: str, name: str, *, at_sequence: int | None = None, ttl_seconds: int = 0
    ) -> dict[str, Any]:
        """Copy a stream, up to an event or in full. The fork is deleted after its lifetime."""
        ns = urllib.parse.quote(self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        return self._request(
            "POST",
            f"/admin/v1/streams/{ns}/{st}/forks",
            {"name": name, "at_sequence": at_sequence, "ttl_seconds": ttl_seconds},
        )

    def promote_fork(self, name: str) -> dict[str, Any]:
        """Append the new events of a fork to its source. Fails with 409 if the source changed."""
        ns = urllib.parse.quote(self.namespace, safe="")
        st = urllib.parse.quote(name, safe="")
        return self._request("POST", f"/admin/v1/streams/{ns}/{st}/promote", {})

    def begin_action(
        self,
        action_id: str,
        tool: str,
        arguments: Any = None,
        *,
        lease_seconds: int = 60,
        idempotent: bool = False,
        approvals: int = 0,
    ) -> dict[str, Any]:
        """Ask before an action with external effects. Run it only if "decision" is "execute"."""
        ns = urllib.parse.quote(self.namespace, safe="")
        return self._request(
            "POST",
            f"/admin/v1/actions/{ns}",
            {
                "action_id": action_id,
                "tool": tool,
                "arguments": arguments,
                "lease_seconds": lease_seconds,
                "idempotent": idempotent,
                "approvals": approvals,
            },
        )

    def finish_action(
        self, action_id: str, token: str, *, happened: bool, result: Any = None
    ) -> dict[str, Any]:
        """Report the outcome of an action. Do not call this if the outcome is unknown."""
        ns = urllib.parse.quote(self.namespace, safe="")
        action = urllib.parse.quote(action_id, safe="")
        body = {"token": token, "happened": happened, "result": result}
        return self._request("POST", f"/admin/v1/actions/{ns}/{action}/finish", body)

    def vote_action(
        self, action_id: str, *, approve: bool, reason: str = ""
    ) -> dict[str, Any]:
        """Vote on an action that waits for approval. One vote against it rejects it."""
        ns = urllib.parse.quote(self.namespace, safe="")
        action = urllib.parse.quote(action_id, safe="")
        body = {"approve": approve, "reason": reason}
        return self._request("POST", f"/admin/v1/actions/{ns}/{action}/vote", body)

    def resolve_action(
        self, action_id: str, *, happened: bool, result: Any = None
    ) -> dict[str, Any]:
        """Settle an action whose outcome was unknown, after checking the external system."""
        ns = urllib.parse.quote(self.namespace, safe="")
        action = urllib.parse.quote(action_id, safe="")
        body = {"happened": happened, "result": result}
        return self._request("POST", f"/admin/v1/actions/{ns}/{action}/resolve", body)

    def publish_sealed(self, stream: str, envelope: dict[str, Any]) -> dict[str, Any]:
        """Publish a sealed body from Recipient.seal without generating a new ID."""
        if envelope.get("type") != "chaski.sealed.v1":
            raise ValueError("expected a sealed agent envelope")
        ns = urllib.parse.quote(self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        path = f"/v1/namespaces/{ns}/streams/{st}/events"
        return self._request("POST", path, envelope, repeatable=bool(envelope.get("id")))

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
        """Publish one event.

        The broker stores an event ID once per stream. To try again after an error, publish the
        same event with the same ``event_id``. Without one the client makes a new ID. Every
        exception has it as ``event_id``.
        """
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        event_id = event_id or str(uuid.uuid4())
        try:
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
                repeatable=True,
            )
        except Exception as exc:
            # The event may be stored even so, for example if only the answer was lost.
            exc.event_id = event_id  # type: ignore[attr-defined]
            raise

    def read_events(
        self,
        stream: str,
        *,
        namespace: str | None = None,
        from_sequence: int = 1,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Return one page of at most 500 events. Use ``iter_events`` to read a whole stream."""
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        res = self._request(
            "GET",
            f"/v1/namespaces/{ns}/streams/{st}/events?from_sequence={from_sequence}&limit={limit}",
        )
        return res.get("events", [])

    def read_event_page(
        self,
        stream: str,
        *,
        namespace: str | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        """Return ``events``, ``next_cursor`` and ``has_more``.

        Pass ``next_cursor`` back as ``cursor`` for the next page. It stays valid after the last
        page, for the events published later.
        """
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        query: dict[str, Any] = {"limit": limit}
        if cursor is not None:
            query["cursor"] = cursor
        page = self._request(
            "GET",
            f"/v1/namespaces/{ns}/streams/{st}/events?{urllib.parse.urlencode(query)}",
        )
        if "next_cursor" not in page:
            raise RuntimeError("this broker is too old to page through events; upgrade it")
        return page

    def iter_events(
        self,
        stream: str,
        *,
        namespace: str | None = None,
        cursor: str | None = None,
        page_size: int = 500,
    ) -> Iterator[dict[str, Any]]:
        """Yield every stored event of a stream once, those of a partition in log order."""
        while True:
            page = self.read_event_page(stream, namespace=namespace, cursor=cursor, limit=page_size)
            yield from page["events"]
            if not page["has_more"]:
                return
            cursor = page["next_cursor"]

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
        """Send a message to an agent and return the task."""
        sent = self._request(
            "POST",
            "/a2a/v1/message:send",
            {
                "skill": skill,
                "namespace": self.namespace,
                "message": {"role": "ROLE_USER", "parts": [{"text": text}]},
            },
        )
        # Brokers before A2A 1.0 return the task alone.
        return sent.get("task", sent)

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

    def export_otlp_traces(
        self, *, namespace: str | None = None, correlation_id: str = "", task_id: str = ""
    ) -> dict[str, Any]:
        params = urllib.parse.urlencode(
            {
                k: v
                for k, v in {
                    "namespace": namespace or self.namespace,
                    "correlation_id": correlation_id,
                    "task_id": task_id,
                }.items()
                if v
            }
        )
        return self._request("GET", f"/admin/v1/traces/otlp?{params}")

    # --- Vector Memory, Stream Query, Semantic Routing ---

    def upsert_memory(
        self,
        agent_id: str,
        content: str,
        *,
        memory_id: str | None = None,
        session_id: str | None = None,
        tags: list[str] | None = None,
        ttl_ms: int | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "agent_id": agent_id,
            "content": content,
            "tags": tags or [],
        }
        if memory_id:
            body["id"] = memory_id
        if session_id:
            body["session_id"] = session_id
        if ttl_ms is not None:
            body["ttl_ms"] = ttl_ms
        return self._request("POST", "/admin/v1/memory", body)

    def search_memory(
        self,
        query: str,
        *,
        agent_id: str | None = None,
        session_id: str | None = None,
        required_tags: list[str] | None = None,
        top_k: int = 5,
        min_similarity: float = 0.05,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "query": query,
            "required_tags": required_tags or [],
            "top_k": top_k,
            "min_similarity": min_similarity,
        }
        if agent_id:
            body["agent_id"] = agent_id
        if session_id:
            body["session_id"] = session_id
        return self._request("POST", "/admin/v1/memory/search", body)

    def delete_memory(self, memory_id: str) -> dict[str, Any]:
        mid = urllib.parse.quote(memory_id, safe="")
        return self._request("DELETE", f"/admin/v1/memory/{mid}")

    def query_stream(
        self,
        stream: str,
        *,
        event_type: str | None = None,
        sender: str | None = None,
        filters: list[dict[str, Any]] | None = None,
        group_by: str | None = None,
        limit: int = 100,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        body: dict[str, Any] = {"filters": filters or [], "limit": limit}
        if event_type:
            body["event_type"] = event_type
        if sender:
            body["sender"] = sender
        if group_by:
            body["group_by"] = group_by
        return self._request("POST", f"/v1/namespaces/{ns}/streams/{st}/query", body)

    def route_semantic(
        self, intent: str, *, min_similarity: float = 0.15, namespace: str | None = None
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/agents/route/semantic",
            {
                "namespace": namespace or self.namespace,
                "intent": intent,
                "min_similarity": min_similarity,
            },
        )

    # --- Schedules, Event Pipes & Sagas ---

    def create_schedule(
        self,
        stream: str,
        event_type: str,
        *,
        cron: str | None = None,
        interval_ms: int = 0,
        payload: Any = None,
        max_runs: int | None = None,
        schedule_id: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "stream": stream,
            "event_type": event_type,
            "interval_ms": interval_ms,
            "payload": payload if payload is not None else {},
        }
        if schedule_id:
            body["id"] = schedule_id
        if cron:
            body["cron"] = cron
        if max_runs is not None:
            body["max_runs"] = max_runs
        return self._request("POST", "/admin/v1/schedules", body)

    def list_schedules(self, *, namespace: str | None = None) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("GET", f"/admin/v1/schedules?namespace={ns}")

    def trigger_schedule(self, schedule_id: str) -> dict[str, Any]:
        sid = urllib.parse.quote(schedule_id, safe="")
        return self._request("POST", f"/admin/v1/schedules/{sid}/trigger", {})

    def delete_schedule(self, schedule_id: str) -> dict[str, Any]:
        sid = urllib.parse.quote(schedule_id, safe="")
        return self._request("DELETE", f"/admin/v1/schedules/{sid}")

    def create_pipe(
        self,
        source_stream: str,
        target_stream: str,
        *,
        pipe_id: str | None = None,
        event_type_filter: str | None = None,
        filters: list[dict[str, Any]] | None = None,
        override_event_type: str | None = None,
        add_headers: dict[str, str] | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "source_stream": source_stream,
            "target_stream": target_stream,
            "filters": filters or [],
            "add_headers": add_headers or {},
        }
        if pipe_id:
            body["id"] = pipe_id
        if event_type_filter:
            body["event_type_filter"] = event_type_filter
        if override_event_type:
            body["override_event_type"] = override_event_type
        return self._request("POST", "/admin/v1/pipes", body)

    def list_pipes(self, *, namespace: str | None = None) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("GET", f"/admin/v1/pipes?namespace={ns}")

    def delete_pipe(self, pipe_id: str) -> dict[str, Any]:
        pid = urllib.parse.quote(pipe_id, safe="")
        return self._request("DELETE", f"/admin/v1/pipes/{pid}")

    def start_saga(
        self,
        name: str,
        steps: list[dict[str, Any]],
        *,
        saga_id: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "name": name,
            "steps": steps,
        }
        if saga_id:
            body["id"] = saga_id
        return self._request("POST", "/admin/v1/sagas", body)

    def get_saga(self, saga_id: str) -> dict[str, Any]:
        sid = urllib.parse.quote(saga_id, safe="")
        return self._request("GET", f"/admin/v1/sagas/{sid}")

    def complete_saga_step(
        self, saga_id: str, step_name: str, output: Any = None
    ) -> dict[str, Any]:
        sid = urllib.parse.quote(saga_id, safe="")
        st = urllib.parse.quote(step_name, safe="")
        return self._request("POST", f"/admin/v1/sagas/{sid}/step/{st}/complete", {"output": output})

    def fail_saga_step(self, saga_id: str, step_name: str, reason: str) -> dict[str, Any]:
        sid = urllib.parse.quote(saga_id, safe="")
        st = urllib.parse.quote(step_name, safe="")
        return self._request("POST", f"/admin/v1/sagas/{sid}/step/{st}/fail", {"reason": reason})

    def complete_saga_compensation(self, saga_id: str, step_name: str) -> dict[str, Any]:
        sid = urllib.parse.quote(saga_id, safe="")
        st = urllib.parse.quote(step_name, safe="")
        return self._request("POST", f"/admin/v1/sagas/{sid}/compensate/{st}/complete", {})

    # --- Coalescing Windows, Scatter-Gather, Context Compiler & Reflection ---

    def create_window(
        self,
        source_stream: str,
        target_stream: str,
        *,
        max_events: int = 10,
        max_wait_ms: int = 5000,
        debounce_ms: int = 0,
        event_type_filter: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "source_stream": source_stream,
            "target_stream": target_stream,
            "max_events": max_events,
            "max_wait_ms": max_wait_ms,
            "debounce_ms": debounce_ms,
        }
        if event_type_filter:
            body["event_type_filter"] = event_type_filter
        return self._request("POST", "/admin/v1/windows", body)

    def list_windows(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/windows")

    def delete_window(self, window_id: str) -> dict[str, Any]:
        wid = urllib.parse.quote(window_id, safe="")
        return self._request("DELETE", f"/admin/v1/windows/{wid}")

    def create_gather(
        self,
        target_stream: str,
        expected_sources: list[str],
        *,
        correlation_id: str = "gather-default",
        policy: dict[str, Any] | None = None,
        timeout_ms: int = 30000,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "correlation_id": correlation_id,
            "target_stream": target_stream,
            "expected_sources": expected_sources,
            "timeout_ms": timeout_ms,
        }
        if policy:
            body["policy"] = policy
        return self._request("POST", "/admin/v1/gathers", body)

    def list_gathers(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/gathers")

    def get_gather(self, gather_id: str) -> dict[str, Any]:
        gid = urllib.parse.quote(gather_id, safe="")
        return self._request("GET", f"/admin/v1/gathers/{gid}")

    def contribute_gather(
        self, gather_id: str, contributor: str, payload: Any
    ) -> dict[str, Any]:
        gid = urllib.parse.quote(gather_id, safe="")
        return self._request(
            "POST",
            f"/admin/v1/gathers/{gid}/contribute",
            {"contributor": contributor, "payload": payload},
        )

    def compile_context(
        self,
        *,
        stream: str | None = None,
        agent_id: str | None = None,
        query: str | None = None,
        max_tokens: int = 2048,
        recent_limit: int = 20,
        memory_top_k: int = 5,
        include_tasks: bool = True,
        include_sagas: bool = True,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "max_tokens": max_tokens,
            "recent_limit": recent_limit,
            "memory_top_k": memory_top_k,
            "include_tasks": include_tasks,
            "include_sagas": include_sagas,
        }
        if stream:
            body["stream"] = stream
        if agent_id:
            body["agent_id"] = agent_id
        if query:
            body["query"] = query
        return self._request("POST", "/admin/v1/context/compile", body)

    def register_reflection_policy(
        self,
        source_stream: str,
        repair_stream: str,
        *,
        max_repair_attempts: int = 3,
        dlq_stream: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "source_stream": source_stream,
            "repair_stream": repair_stream,
            "max_repair_attempts": max_repair_attempts,
        }
        if dlq_stream:
            body["dlq_stream"] = dlq_stream
        return self._request("POST", "/admin/v1/reflection/policies", body)

    def list_reflection_policies(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/reflection/policies")

    def delete_reflection_policy(
        self, source_stream: str, *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(source_stream, safe="")
        return self._request("DELETE", f"/admin/v1/reflection/policies/{ns}/{st}")

    # --- Eval Drift Gate & Two-Phase Budget Guard ---

    def eval_compare(
        self,
        baseline_stream: str,
        candidate_stream: str,
        *,
        name: str = "",
        event_type: str | None = None,
        compare_fields: list[str] | None = None,
        ignore_fields: list[str] | None = None,
        min_pass_rate: float = 1.0,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "name": name,
            "baseline_stream": baseline_stream,
            "candidate_stream": candidate_stream,
            "compare_fields": compare_fields or [],
            "ignore_fields": ignore_fields or [],
            "min_pass_rate": min_pass_rate,
        }
        if event_type:
            body["event_type"] = event_type
        return self._request("POST", "/admin/v1/evals/compare", body)

    def eval_history(
        self, *, limit: int = 50, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("GET", f"/admin/v1/evals/history?namespace={ns}&limit={limit}")

    def upsert_budget(
        self,
        budget_id: str,
        *,
        max_usd: float = 0.0,
        max_tokens: int = 0,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/budgets",
            {
                "budget_id": budget_id,
                "namespace": namespace or self.namespace,
                "max_usd": max_usd,
                "max_tokens": max_tokens,
            },
        )

    def list_budgets(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/budgets")

    def get_budget(self, budget_id: str) -> dict[str, Any]:
        bid = urllib.parse.quote(budget_id, safe="")
        return self._request("GET", f"/admin/v1/budgets/{bid}")

    def reserve_budget(
        self,
        budget_id: str,
        *,
        reservation_id: str = "",
        estimated_usd: float = 0.0,
        estimated_tokens: int = 0,
        ttl_ms: int = 60000,
    ) -> dict[str, Any]:
        bid = urllib.parse.quote(budget_id, safe="")
        return self._request(
            "POST",
            f"/admin/v1/budgets/{bid}/reserve",
            {
                "reservation_id": reservation_id,
                "estimated_usd": estimated_usd,
                "estimated_tokens": estimated_tokens,
                "ttl_ms": ttl_ms,
            },
        )

    def settle_budget(
        self,
        budget_id: str,
        reservation_id: str,
        *,
        actual_usd: float = 0.0,
        actual_tokens: int = 0,
    ) -> dict[str, Any]:
        bid = urllib.parse.quote(budget_id, safe="")
        return self._request(
            "POST",
            f"/admin/v1/budgets/{bid}/settle",
            {
                "reservation_id": reservation_id,
                "actual_usd": actual_usd,
                "actual_tokens": actual_tokens,
            },
        )

    def release_budget(self, budget_id: str, reservation_id: str) -> dict[str, Any]:
        bid = urllib.parse.quote(budget_id, safe="")
        return self._request(
            "POST",
            f"/admin/v1/budgets/{bid}/release",
            {"reservation_id": reservation_id},
        )

    # --- Outbox Batch Flush, Consumer Inbox & Agent Circuit Breakers ---

    def outbox_flush(
        self, stream: str, events: list[dict[str, Any]], *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        return self._request("POST", f"/v1/namespaces/{ns}/streams/{st}/outbox/flush", {"events": events})

    def inbox_claim(
        self,
        consumer_group: str,
        event_id: str,
        *,
        source: str = "",
        ttl_ms: int = 86400000,
    ) -> dict[str, Any]:
        grp = urllib.parse.quote(consumer_group, safe="")
        return self._request(
            "POST",
            f"/admin/v1/inbox/{grp}/claim",
            {"source": source, "event_id": event_id, "ttl_ms": ttl_ms},
        )

    def inbox_stats(self, consumer_group: str) -> dict[str, Any]:
        grp = urllib.parse.quote(consumer_group, safe="")
        return self._request("GET", f"/admin/v1/inbox/{grp}/stats")

    def agent_circuit_status(
        self, agent_id: str, *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        aid = urllib.parse.quote(agent_id, safe="")
        return self._request("GET", f"/admin/v1/agents/{ns}/{aid}/circuit")

    def agent_record_failure(
        self,
        agent_id: str,
        *,
        threshold: int | None = None,
        cooldown_ms: int | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        aid = urllib.parse.quote(agent_id, safe="")
        body: dict[str, Any] = {}
        if threshold is not None:
            body["threshold"] = threshold
        if cooldown_ms is not None:
            body["cooldown_ms"] = cooldown_ms
        return self._request("POST", f"/admin/v1/agents/{ns}/{aid}/health/failure", body)

    def agent_record_success(
        self, agent_id: str, *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        aid = urllib.parse.quote(agent_id, safe="")
        return self._request("POST", f"/admin/v1/agents/{ns}/{aid}/health/success", {})

    def agent_reset_circuit(
        self, agent_id: str, *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        aid = urllib.parse.quote(agent_id, safe="")
        return self._request("POST", f"/admin/v1/agents/{ns}/{aid}/circuit/reset", {})

    # --- Outbound Webhooks, Stream Snapshots & Canary Routing ---

    def create_webhook(
        self,
        source_stream: str,
        target_url: str,
        *,
        webhook_id: str = "",
        event_type_filter: str | None = None,
        signing_secret: str = "",
        max_retries: int = 3,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "id": webhook_id,
            "namespace": namespace or self.namespace,
            "source_stream": source_stream,
            "target_url": target_url,
            "signing_secret": signing_secret,
            "max_retries": max_retries,
        }
        if event_type_filter:
            body["event_type_filter"] = event_type_filter
        return self._request("POST", "/admin/v1/webhooks", body)

    def list_webhooks(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/webhooks")

    def delete_webhook(self, webhook_id: str) -> dict[str, Any]:
        wid = urllib.parse.quote(webhook_id, safe="")
        return self._request("DELETE", f"/admin/v1/webhooks/{wid}")

    def export_snapshot(self, stream: str, *, namespace: str | None = None) -> str:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        url = f"{self._address}/admin/v1/streams/{ns}/{st}/snapshot"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return resp.read().decode("utf-8")

    def restore_snapshot(
        self, stream: str, ndjson: str, *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        st = urllib.parse.quote(stream, safe="")
        url = f"{self._address}/admin/v1/streams/{ns}/{st}/restore"
        hdrs = self._headers()
        hdrs["Content-Type"] = "application/x-ndjson"
        req = urllib.request.Request(url, data=ndjson.encode("utf-8"), headers=hdrs, method="POST")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def set_canary_policy(
        self,
        capability: str,
        version_weights: dict[str, int],
        *,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/agents/canary",
            {
                "namespace": namespace or self.namespace,
                "capability": capability,
                "version_weights": version_weights,
            },
        )

    def list_canary_policies(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/agents/canary")

    def delete_canary_policy(
        self, capability: str, *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        cap = urllib.parse.quote(capability, safe="")
        return self._request("DELETE", f"/admin/v1/agents/canary/{ns}/{cap}")

    # --- DAG Workflow Orchestrator ---

    def start_dag(
        self,
        name: str,
        nodes: list[dict[str, Any]],
        *,
        dag_id: str = "",
        correlation_id: str = "",
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/dags",
            {
                "id": dag_id,
                "namespace": namespace or self.namespace,
                "name": name,
                "correlation_id": correlation_id,
                "nodes": nodes,
            },
        )

    def list_dags(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/dags")

    def get_dag(self, dag_id: str) -> dict[str, Any]:
        did = urllib.parse.quote(dag_id, safe="")
        return self._request("GET", f"/admin/v1/dags/{did}")

    def start_dag_node(self, dag_id: str, node_id: str) -> dict[str, Any]:
        did = urllib.parse.quote(dag_id, safe="")
        nid = urllib.parse.quote(node_id, safe="")
        return self._request("POST", f"/admin/v1/dags/{did}/nodes/{nid}/start")

    def complete_dag_node(
        self, dag_id: str, node_id: str, output: Any = None
    ) -> dict[str, Any]:
        did = urllib.parse.quote(dag_id, safe="")
        nid = urllib.parse.quote(node_id, safe="")
        return self._request(
            "POST", f"/admin/v1/dags/{did}/nodes/{nid}/complete", {"output": output}
        )

    def fail_dag_node(
        self, dag_id: str, node_id: str, reason: str = "node failed"
    ) -> dict[str, Any]:
        did = urllib.parse.quote(dag_id, safe="")
        nid = urllib.parse.quote(node_id, safe="")
        return self._request(
            "POST", f"/admin/v1/dags/{did}/nodes/{nid}/fail", {"reason": reason}
        )

    # --- Versioned Agent Prompt Registry ---

    def register_prompt(
        self,
        name: str,
        template: str,
        *,
        model_hint: str | None = None,
        alias: str | None = None,
        metadata: dict[str, Any] | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/prompts",
            {
                "namespace": namespace or self.namespace,
                "name": name,
                "template": template,
                "model_hint": model_hint,
                "alias": alias,
                "metadata": metadata or {},
            },
        )

    def list_prompts(self, *, namespace: str | None = None) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("GET", f"/admin/v1/prompts?namespace={ns}")

    def resolve_prompt(
        self, name: str, *, ref: str = "latest", namespace: str | None = None
    ) -> dict[str, Any]:
        nm = urllib.parse.quote(name, safe="")
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        rf = urllib.parse.quote(ref, safe="")
        return self._request("GET", f"/admin/v1/prompts/{nm}?namespace={ns}&ref={rf}")

    def set_prompt_alias(
        self, name: str, alias: str, version: int, *, namespace: str | None = None
    ) -> dict[str, Any]:
        nm = urllib.parse.quote(name, safe="")
        al = urllib.parse.quote(alias, safe="")
        return self._request(
            "PUT",
            f"/admin/v1/prompts/{nm}/aliases/{al}",
            {"namespace": namespace or self.namespace, "version": version},
        )

    def render_prompt(
        self,
        name: str,
        variables: dict[str, str],
        *,
        ref: str = "latest",
        strict: bool = True,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        nm = urllib.parse.quote(name, safe="")
        return self._request(
            "POST",
            f"/admin/v1/prompts/{nm}/render",
            {
                "namespace": namespace or self.namespace,
                "ref": ref,
                "variables": variables,
                "strict": strict,
            },
        )

    # --- AsyncAPI 3.0 & LLMAPI Discovery ---

    def export_asyncapi(
        self, *, namespace: str | None = None, include_system: bool = False
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        inc = "true" if include_system else "false"
        return self._request("GET", f"/asyncapi.json?namespace={ns}&include_system={inc}")

    def import_asyncapi(
        self, spec: dict[str, Any], *, namespace: str | None = None
    ) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("POST", f"/v1/asyncapi/import?namespace={ns}", spec)

    def get_llmapi(self, *, namespace: str | None = None) -> dict[str, Any]:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("GET", f"/llmapi.json?namespace={ns}")

    def get_llms_txt(self, *, full: bool = False, namespace: str | None = None) -> str:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        path = "/llms-full.txt" if full else "/llms.txt"
        url = f"{self._address}{path}?namespace={ns}"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return resp.read().decode("utf-8")

    # --- SSRF Egress Firewall & Data-Plane Guardrails ---

    def get_egress_policy(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/auth/egress")

    def set_egress_policy(self, policy: dict[str, Any]) -> dict[str, Any]:
        return self._request("PUT", "/admin/v1/auth/egress", policy)

    def check_egress_url(self, url: str) -> dict[str, Any]:
        return self._request("POST", "/admin/v1/auth/egress/check", {"url": url})

    def get_guardrails(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/auth/guardrails")

    def set_guardrails(self, policy: dict[str, Any]) -> dict[str, Any]:
        return self._request("PUT", "/admin/v1/auth/guardrails", policy)

    def scan_guardrails(self, text: str) -> dict[str, Any]:
        return self._request("POST", "/admin/v1/auth/guardrails/scan", {"text": text})

    # --- ChaskiDB (Embedded Hybrid Vector HNSW + BM25 + Temporal GraphRAG) ---

    def db_upsert_node(
        self,
        node_id: str,
        *,
        kind: str = "Entity",
        label: str = "",
        content: str = "",
        embedding: list[float] | None = None,
        properties: dict[str, Any] | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "id": node_id,
            "namespace": namespace or self.namespace,
            "kind": kind,
            "label": label or node_id,
            "content": content,
            "properties": properties or {},
        }
        if embedding is not None:
            body["embedding"] = embedding
        return self._request("POST", "/v1/db/nodes", body)

    def db_get_node(self, node_id: str, *, namespace: str | None = None) -> dict[str, Any]:
        nid = urllib.parse.quote(node_id, safe="")
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("GET", f"/v1/db/nodes/{nid}?namespace={ns}")

    def db_upsert_edge(
        self,
        from_id: str,
        to_id: str,
        relation: str,
        *,
        weight: float = 1.0,
        properties: dict[str, Any] | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/db/edges",
            {
                "namespace": namespace or self.namespace,
                "from_id": from_id,
                "to_id": to_id,
                "relation": relation,
                "weight": weight,
                "properties": properties or {},
            },
        )

    def db_ingest_document(
        self,
        title: str,
        text: str,
        *,
        doc_id: str = "",
        chunk_size: int = 600,
        chunk_overlap: int = 100,
        properties: dict[str, Any] | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/db/documents",
            {
                "id": doc_id,
                "namespace": namespace or self.namespace,
                "title": title,
                "text": text,
                "chunk_size": chunk_size,
                "chunk_overlap": chunk_overlap,
                "properties": properties or {},
            },
        )

    def db_search(
        self,
        query: str,
        *,
        top_k: int = 5,
        kind: str | None = None,
        filters: list[dict[str, Any]] | None = None,
        mmr_lambda: float | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "query": query,
            "top_k": top_k,
            "filters": filters or [],
        }
        if kind:
            body["kind"] = kind
        if mmr_lambda is not None:
            body["mmr_lambda"] = mmr_lambda
        return self._request("POST", "/v1/db/search", body)

    def db_rag(
        self,
        query: str,
        *,
        top_k: int = 3,
        max_hops: int = 2,
        use_ppr: bool = True,
        mmr_lambda: float | None = None,
        max_tokens: int = 1500,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "query": query,
            "top_k": top_k,
            "max_hops": max_hops,
            "use_ppr": use_ppr,
            "max_tokens": max_tokens,
        }
        if mmr_lambda is not None:
            body["mmr_lambda"] = mmr_lambda
        return self._request("POST", "/v1/db/rag", body)

    def db_stats(self) -> dict[str, Any]:
        return self._request("GET", "/v1/db/stats")

    # --- Chaski Connect (Streaming RAG, Enricher & Lakehouse Sinks) ---

    def create_connector(self, config: dict[str, Any]) -> dict[str, Any]:
        body = {"namespace": self.namespace, **config}
        return self._request("POST", "/admin/v1/connectors", body)

    def list_connectors(self) -> dict[str, Any]:
        return self._request("GET", "/admin/v1/connectors")

    def delete_connector(self, connector_id: str) -> dict[str, Any]:
        cid = urllib.parse.quote(connector_id, safe="")
        return self._request("DELETE", f"/admin/v1/connectors/{cid}")

    def flush_connector(self, connector_id: str) -> dict[str, Any]:
        cid = urllib.parse.quote(connector_id, safe="")
        return self._request("POST", f"/admin/v1/connectors/{cid}/flush", {})

    # --- EIP Patterns (Wire Tap, Message Splitter, Priority Channel) ---

    def create_wiretap(
        self,
        source_stream: str,
        tap_stream: str,
        *,
        wiretap_id: str = "",
        sample_rate: float = 1.0,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/wiretaps",
            {
                "id": wiretap_id,
                "namespace": namespace or self.namespace,
                "source_stream": source_stream,
                "tap_stream": tap_stream,
                "sample_rate": sample_rate,
            },
        )

    def create_splitter(
        self,
        source_stream: str,
        target_stream: str,
        array_field: str,
        *,
        splitter_id: str = "",
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/splitters",
            {
                "id": splitter_id,
                "namespace": namespace or self.namespace,
                "source_stream": source_stream,
                "target_stream": target_stream,
                "array_field": array_field,
            },
        )

    def priority_enqueue(
        self,
        queue: str,
        payload: Any,
        *,
        priority: int = 5,
        item_id: str = "",
        aging_interval_secs: float = 30.0,
    ) -> dict[str, Any]:
        q = urllib.parse.quote(queue, safe="")
        return self._request(
            "POST",
            f"/v1/priority/{q}/enqueue",
            {
                "id": item_id,
                "priority": priority,
                "aging_interval_secs": aging_interval_secs,
                "payload": payload,
            },
        )

    def priority_dequeue(self, queue: str, *, limit: int = 1) -> dict[str, Any]:
        q = urllib.parse.quote(queue, safe="")
        return self._request("POST", f"/v1/priority/{q}/dequeue", {"limit": limit})

    # --- Agentic Patterns (Goal Watchdog, Feedback Loop, Reasoning Policy) ---

    def create_goal(
        self,
        objective: str,
        *,
        goal_id: str = "",
        target_id: str = "",
        deadline_ms: int = 60000,
        on_breach: str = "emit_replan",
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/goals",
            {
                "id": goal_id,
                "namespace": namespace or self.namespace,
                "objective": objective,
                "target_id": target_id,
                "deadline_ms": deadline_ms,
                "on_breach": on_breach,
            },
        )

    def report_goal_progress(
        self, goal_id: str, progress_pct: int, *, note: str = "", achieved: bool = False
    ) -> dict[str, Any]:
        gid = urllib.parse.quote(goal_id, safe="")
        return self._request(
            "POST",
            f"/admin/v1/goals/{gid}/progress",
            {"progress_pct": progress_pct, "note": note, "achieved": achieved},
        )

    def sweep_goals(self, *, now_override_ns: int | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if now_override_ns is not None:
            body["now_override_ns"] = now_override_ns
        return self._request("POST", "/admin/v1/goals/sweep", body)

    def submit_feedback(
        self,
        rating: int,
        lesson: str,
        *,
        agent_id: str = "",
        prompt_ref: str = "",
        tags: list[str] | None = None,
        store_in_chaskidb: bool = True,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/feedback",
            {
                "namespace": namespace or self.namespace,
                "rating": rating,
                "lesson": lesson,
                "agent_id": agent_id,
                "prompt_ref": prompt_ref,
                "tags": tags or [],
                "store_in_chaskidb": store_in_chaskidb,
            },
        )

    def set_reasoning_policy(self, policy: dict[str, Any]) -> dict[str, Any]:
        return self._request("PUT", "/admin/v1/ai/reasoning-policy", policy)

    def apply_reasoning_policy(
        self,
        messages: list[dict[str, Any]],
        *,
        candidate_output: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"messages": messages}
        if candidate_output is not None:
            body["candidate_output"] = candidate_output
        return self._request("POST", "/admin/v1/ai/reasoning-policy/apply", body)

    # --- Advanced Security & Governance (AGENTS.md, AgBOM, Provenance, Privacy, Tool Sandbox) ---

    def get_agents_md(self) -> str:
        url = f"{self._address}/AGENTS.md"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return resp.read().decode("utf-8")

    def get_agbom(self, *, agent_id: str | None = None) -> dict[str, Any]:
        if agent_id:
            aid = urllib.parse.quote(agent_id, safe="")
            return self._request("GET", f"/admin/v1/agents/{aid}/agbom")
        return self._request("GET", "/agbom.json")

    def register_provenance_key(self, agent_id: str, public_key_b64: str) -> dict[str, Any]:
        return self._request(
            "POST",
            "/admin/v1/auth/provenance/keys",
            {"agent_id": agent_id, "public_key_b64": public_key_b64},
        )

    def set_provenance_policy(self, require_signed: bool) -> dict[str, Any]:
        return self._request(
            "PUT", "/admin/v1/auth/provenance/policy", {"require_signed": require_signed}
        )

    def verify_delegation(
        self,
        chain: list[dict[str, Any]],
        *,
        expected_leaf: str | None = None,
        required_scope: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"chain": chain}
        if expected_leaf:
            body["expected_leaf"] = expected_leaf
        if required_scope:
            body["required_scope"] = required_scope
        return self._request("POST", "/admin/v1/auth/provenance/verify-delegation", body)

    def encrypt_pii(
        self, subject_id: str, pii_fields: list[str], payload: dict[str, Any]
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/privacy/encrypt",
            {"subject_id": subject_id, "pii_fields": pii_fields, "payload": payload},
        )

    def decrypt_pii(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/privacy/decrypt", {"payload": payload})

    def shred_subject_key(self, subject_id: str) -> dict[str, Any]:
        sid = urllib.parse.quote(subject_id, safe="")
        return self._request("DELETE", f"/v1/privacy/subjects/{sid}/keys")

    def upsert_sandbox_policy(self, policy: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/admin/v1/auth/sandbox/policies", policy)

    def evaluate_sandbox_tool(self, req: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/admin/v1/auth/sandbox/evaluate", req)

    # --- Agentic Commerce Broker (Mandates, Co-Signed Agreements & Evidence Bundles) ---

    def verify_commerce_mandate(self, mandate: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/commerce/mandates/verify", {"mandate": mandate})

    def verify_commerce_agreement(
        self,
        mandate: dict[str, Any],
        agreement: dict[str, Any],
        buyer_public_key_b64: str,
        seller_public_key_b64: str,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/commerce/agreements/verify",
            {
                "mandate": mandate,
                "agreement": agreement,
                "buyer_public_key_b64": buyer_public_key_b64,
                "seller_public_key_b64": seller_public_key_b64,
            },
        )

    def build_commerce_evidence(
        self,
        mandate: dict[str, Any],
        agreement: dict[str, Any],
        buyer_public_key_b64: str,
        seller_public_key_b64: str,
        rail_receipt: dict[str, Any],
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/commerce/evidence/build",
            {
                "mandate": mandate,
                "agreement": agreement,
                "buyer_public_key_b64": buyer_public_key_b64,
                "seller_public_key_b64": seller_public_key_b64,
                "rail_receipt": rail_receipt,
            },
        )

    def verify_commerce_evidence(
        self,
        bundle: dict[str, Any],
        buyer_public_key_b64: str,
        seller_public_key_b64: str,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/commerce/evidence/verify",
            {
                "bundle": bundle,
                "buyer_public_key_b64": buyer_public_key_b64,
                "seller_public_key_b64": seller_public_key_b64,
            },
        )

    # --- P2 AI-Native Governance (Semantic Cache Invalidation, Drift, Idempotency, Context, Storm) ---

    def semantic_cache_insert(self, entry: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/ai/cache/entries", entry)

    def semantic_cache_lookup(
        self,
        query: str,
        query_embedding: list[float],
        *,
        namespace: str | None = None,
        embedding_model: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "namespace": namespace or self.namespace,
            "query": query,
            "query_embedding": query_embedding,
        }
        if embedding_model is not None:
            body["embedding_model"] = embedding_model
        return self._request("POST", "/v1/ai/cache/lookup", body)

    def semantic_cache_event(self, event: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/ai/cache/events", event)

    def semantic_cache_stats(self) -> dict[str, Any]:
        return self._request("GET", "/v1/ai/cache/stats")

    def semantic_cache_decisions(self) -> Any:
        return self._request("GET", "/v1/ai/cache/decisions")

    def semantic_drift_register_contract(self, contract: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/schemas/drift/contracts", contract)

    def semantic_drift_list_contracts(self, subject: str) -> Any:
        subj = urllib.parse.quote(subject, safe="")
        return self._request("GET", f"/v1/schemas/drift/contracts/{subj}")

    def semantic_drift_observe(self, subject: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/schemas/drift/observe",
            {"subject": subject, "payload": payload},
        )

    def semantic_drift_stats(self) -> dict[str, Any]:
        return self._request("GET", "/v1/schemas/drift/stats")

    def semantic_idempotency_evaluate(self, candidate: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/events/idempotency/evaluate", candidate)

    def semantic_idempotency_records(self, *, namespace: str | None = None) -> Any:
        ns = urllib.parse.quote(namespace or self.namespace, safe="")
        return self._request("GET", f"/v1/events/idempotency/records?namespace={ns}")

    def semantic_idempotency_stats(self) -> dict[str, Any]:
        return self._request("GET", "/v1/events/idempotency/stats")

    def select_minimum_context(self, request: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/context/select", request)

    def context_selector_stats(self) -> dict[str, Any]:
        return self._request("GET", "/v1/context/selector/stats")

    def storm_guard_check(self, step: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/events/storm/check", step)

    def storm_guard_stats(self) -> dict[str, Any]:
        return self._request("GET", "/v1/events/storm/stats")

    def guarded_publish(self, request: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/events/guarded-publish", request)
