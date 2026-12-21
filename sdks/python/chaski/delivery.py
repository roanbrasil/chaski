"""Opt-in, durable routing decisions for trusted Python controllers."""

import hashlib
import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import quote, urlencode

from .client import ChaskiClient

MATCHER = "hash-cosine-256-v1"


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value):
    return hashlib.sha256(_encode(value).encode()).hexdigest()


class SemanticDelivery:
    """Persist a routing decision before fan-out. Supply the original input on retry."""

    def __init__(
        self,
        client: ChaskiClient,
        journal: Path,
        routes: dict[str, str],
        producers: dict[str, ChaskiClient],
    ):
        self.client = client
        self.journal = Path(journal).resolve()
        self.routes = routes.copy()
        self.producers = producers.copy()
        if set(routes) != set(producers) or any(
            p.namespace != client.namespace or p.base_url != client.base_url
            for p in producers.values()
        ):
            raise ValueError("Expected one local producer per agent")
        if (
            not routes
            or len(set(routes.values())) != len(routes)
            or any(
                not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", name)
                for name in routes.values()
            )
        ):
            raise ValueError("Expected distinct, valid destination streams")
        with closing(sqlite3.connect(self.journal)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS decisions (
                    id TEXT PRIMARY KEY, decision TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS receipts (
                    id TEXT, agent TEXT, receipt TEXT NOT NULL, PRIMARY KEY(id, agent));
            """)

    def _key(self, stream, event_id):
        if not stream or not event_id:
            raise ValueError("Source stream and event ID required")
        return _digest([self.client.base_url, self.client.namespace, stream, event_id])

    def audit(self, stream: str, event_id: str) -> dict:
        key = self._key(stream, event_id)
        with closing(sqlite3.connect(self.journal)) as db:
            row = db.execute(
                "SELECT decision FROM decisions WHERE id=?", (key,)
            ).fetchone()
            if not row:
                raise KeyError(event_id)
            result = json.loads(row[0])
            result["receipts"] = {
                agent: json.loads(data)
                for agent, data in db.execute(
                    "SELECT agent, receipt FROM receipts WHERE id=? ORDER BY agent",
                    (key,),
                )
            }
            return result

    def deliver(self, request: dict, event_id: str, event_type: str, payload) -> dict:
        request, payload = json.loads(_encode([request, payload]))
        stream = request["stream_id"]
        key = self._key(stream, event_id)
        if (
            request["namespace"] != self.client.namespace
            or not request["contract_version"]
        ):
            raise ValueError("Expected local namespace and versioned contract")
        fingerprint = _digest([request, event_type, payload])
        with closing(sqlite3.connect(self.journal)) as db:
            db.execute("PRAGMA synchronous=FULL")

            def identities(targets):
                query = urlencode({"namespace": self.client.namespace})
                streams = self.client._request("GET", "/admin/v1/streams?" + query)
                ids = {
                    s["name"]: s["stream_id"]
                    for s in streams
                    if s["namespace"] == self.client.namespace and s["sync_on_publish"]
                }
                if any(not ids.get(name) for name in targets.values()):
                    raise ValueError("Destinations must exist and use sync_on_publish")
                return {a: ids[name] for a, name in targets.items()}

            if not db.execute("SELECT 1 FROM decisions WHERE id=?", (key,)).fetchone():
                preview = self.client._request(
                    "POST",
                    "/admin/v1/agents/subscriptions/preview",
                    request,
                    extra_headers={"Chaski-Matcher": MATCHER},
                )
                candidates = preview["candidates"]
                eligible = {s["agent_id"] for s in request["subscriptions"]}
                if (
                    preview.get("dry_run") is not True
                    or not isinstance(candidates, list)
                    or len(set(candidates)) != len(candidates)
                    or not set(candidates) <= eligible.intersection(self.routes)
                ):
                    raise ValueError("Invalid or unauthorized candidate set")
                targets = {a: self.routes[a] for a in candidates}
                if stream in targets.values():
                    raise ValueError("Cannot route back to the source")
                decision = {
                    "matcher": MATCHER,
                    "stream_ids": identities(targets),
                    "contract": request["contract_version"],
                    "fingerprint": fingerprint,
                    "targets": targets,
                    "cache_hit": preview["cache_hit"],
                    "event_id": event_id,
                    "namespace": request["namespace"],
                    "stream": stream,
                }
                with db:
                    db.execute(
                        "INSERT OR IGNORE INTO decisions VALUES (?,?)",
                        (key, _encode(decision)),
                    )
            saved = self.audit(stream, event_id)
            if (
                saved["fingerprint"] != fingerprint
                or saved["matcher"] != MATCHER
                or any(
                    self.routes.get(a) != dest for a, dest in saved["targets"].items()
                )
            ):
                raise ValueError("Input, matcher or destination changed since decision")
            if set(saved["targets"]) == set(saved["receipts"]):
                return saved
            if identities(saved["targets"]) != saved["stream_ids"]:
                raise ValueError("Stream identity changed")
            for agent, dest in saved["targets"].items():
                if agent in saved["receipts"]:
                    continue
                message_id = _digest([key, agent, dest])
                receipt = self.producers[agent].publish(
                    dest,
                    event_type,
                    payload,
                    event_id=message_id,
                    causation_id=event_id,
                    source="chaski://semantic",
                )
                if receipt["message_id"] != message_id or receipt["sequence"] <= 0:
                    raise RuntimeError("Missing durable publish receipt")
                evidence = {
                    k: receipt[k]
                    for k in (
                        "message_id",
                        "sequence",
                        "partition",
                        "timestamp_ns",
                        "deduplicated",
                    )
                }
                with db:
                    db.execute(
                        "INSERT OR IGNORE INTO receipts VALUES (?,?,?)",
                        (key, agent, _encode(evidence)),
                    )
        return self.audit(stream, event_id)

    def audit_consumption(
        self, stream: str, event_id: str, groups: dict[str, str]
    ) -> dict:
        """Join saved publish receipts to the first durable ACK per expected group."""
        result = self.audit(stream, event_id)
        if set(groups) != set(result["targets"]) or not all(groups.values()):
            raise ValueError("Specify one consumer group per selected agent")
        acknowledgements = {}
        for agent, dest in result["targets"].items():
            receipt = result["receipts"].get(agent)
            if receipt is None:
                acknowledgements[agent] = None
                continue
            position = {
                "stream_id": result["stream_ids"][agent],
                "partition": receipt["partition"],
                "sequence": receipt["sequence"],
                "group": groups[agent],
            }
            ns = quote(result["namespace"], safe="")
            path = f"/admin/v1/streams/{ns}/{quote(dest, safe='')}/ack-receipt"
            evidence = self.client._request("GET", path + "?" + urlencode(position))[
                "receipt"
            ]
            if evidence is not None and any(
                evidence.get(k) != v for k, v in position.items()
            ):
                raise ValueError("Wrong consumer ACK returned")
            acknowledgements[agent] = evidence
        result["acknowledgements"] = acknowledgements
        return result
