"""Real HTTP delivery, lost response and journal replay on a disposable server."""

import os
import secrets
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bench_semantic import broker
from chaski import ChaskiClient, ChaskiError
from chaski.delivery import SemanticDelivery


def check(client, journal):
    routes = {"geo": "addresses", "map": "tiles", "other": "ignored"}
    producers, readers = {}, {}
    for agent, target in routes.items():
        stream = client._request(
            "POST",
            "/admin/v1/streams",
            {
                "name": target,
                "namespace": "default",
                "sync_on_publish": True,
                "schemaless": True,
            },
        )
        for role, clients in [("producer", producers), ("consumer", readers)]:
            token = client._request(
                "POST",
                f"/admin/v1/streams/default/{target}/access",
                {
                    "stream_id": stream["stream_id"],
                    "role": role,
                    "principal": agent,
                    "ttl_seconds": 600,
                    "group": agent if role == "consumer" else "",
                },
            )["token"]
            clients[agent] = ChaskiClient(client.base_url, api_key=token)
        client.register_agent(agent, [])
    request = {
        "namespace": "default",
        "stream_id": "poi",
        "contract_version": "1",
        "intent": "hotel moved",
        "attributes": {"region": "QC"},
        "subscriptions": [
            {
                "agent_id": a,
                "interest": "hotel moved",
                "min_similarity": 0.8,
                "requires": {"region": "ON" if a == "other" else "QC"},
            }
            for a in routes
        ],
    }
    args = (request, "source-1", "HotelMoved", {"name": "private-example"})
    router = SemanticDelivery(client, journal, routes, producers)
    publish = producers["map"].publish

    def lose_response(stream, *values, **kw):
        result = publish(stream, *values, **kw)
        if stream == "tiles":
            raise TimeoutError("lost receipt")
        return result

    with patch.object(producers["map"], "publish", lose_response):
        try:
            router.deliver(*args)
        except TimeoutError:
            pass
        else:
            raise AssertionError("expected interrupted delivery")
    assert set(router.audit("poi", "source-1")["receipts"]) == {"geo"}
    forbidden = SemanticDelivery(
        client, journal, routes, dict(producers, map=producers["geo"])
    )
    try:
        forbidden.deliver(*args)
    except ChaskiError as exc:
        assert exc.status in (401, 403)
    else:
        raise AssertionError("wrong stream credential accepted")
    restored = SemanticDelivery(client, journal, routes, producers)
    with patch.object(client, "_request", wraps=client._request) as calls:
        evidence = restored.deliver(*args)
        assert evidence["receipts"]["map"]["deduplicated"]
        assert restored.deliver(*args) == evidence
        assert calls.call_count == 1
    assert (
        len(readers["geo"].read_events("addresses"))
        == len(readers["map"].read_events("tiles"))
        == 1
    )
    assert not readers["other"].read_events("ignored")
    assert b"private-example" not in journal.read_bytes()
    assert b"chk_stream_" not in journal.read_bytes()
    empty = dict(request, attributes={"region": "BC"})
    skipped = restored.deliver(empty, "source-2", "HotelMoved", {})
    assert skipped["targets"] == skipped["receipts"] == {}
    assert not readers["other"].read_events("ignored")
    for candidate, data in [
        (restored, {}),
        (
            SemanticDelivery(client, journal, dict(routes, geo="different"), producers),
            args[-1],
        ),
    ]:
        try:
            candidate.deliver(*args[:-1], data)
        except ValueError:
            continue
        raise AssertionError("replayed changed input or destination")
    endpoint = "/admin/v1/agents/subscriptions/deliver"
    body = {
        "request": request,
        "event_id": "native",
        "event_type": args[2],
        "payload": args[3],
        "routes": routes,
        "tokens": {"geo": producers["geo"].api_key},
    }
    try:
        client._request("POST", endpoint, body)
    except ChaskiError as exc:
        assert exc.status == 403
    else:
        raise AssertionError("missing credential accepted")
    body["tokens"]["map"] = producers["map"].api_key
    result = client._request("POST", endpoint, body)
    assert set(result["decision"]["receipts"]) == {"geo", "map"}
    again = client._request("POST", endpoint, dict(body, tokens={}))
    assert again["decision"]["receipts"] == result["decision"]["receipts"]
    for agent in ("geo", "map"):
        assert len(readers[agent].read_events(routes[agent])) == 2
    assert not readers["other"].read_events("ignored")
    try:
        client._request("POST", endpoint, dict(body, payload={}))
    except ChaskiError as exc:
        assert exc.status == 409
    else:
        raise AssertionError("changed payload accepted")
    # Shadow a new model before switching new event IDs. Keep the old request for replay.
    preview = "/admin/v1/agents/subscriptions/preview"
    vectors = {
        "model": "example/geo",
        "revision": "r1",
        "query": [1, 0],
        "interests": {"geo": [1, 0], "map": [1, 0], "other": [1, 0]},
    }
    old = dict(request, embeddings=vectors)
    new = dict(request, embeddings=dict(vectors, revision="r2"))
    for revision, candidate in [("r1", old), ("r2", new)]:
        match = client._request(
            "POST",
            preview,
            candidate,
            {"Chaski-Matcher": f"external-cosine-v1:example/geo:{revision}:2"},
        )
        assert match["candidates"] == ["geo", "map"] and not match["cache_hit"]
        assert client._request("POST", preview, candidate)["cache_hit"]
    for candidate, headers, expected in [
        (old, {"Chaski-Matcher": "external-cosine-v1:example/geo:r2:2"}, 409),
        (dict(request, embeddings=dict(vectors, query=[1, 0, 0])), {}, 400),
        (dict(request, embeddings=dict(vectors, query=[0, 0])), {}, 400),
    ]:
        try:
            client._request("POST", preview, candidate, headers)
        except ChaskiError as exc:
            assert exc.status == expected
        else:
            raise AssertionError("incompatible vector contract accepted")
    v1 = dict(body, request=old, event_id="model1")
    sent = client._request("POST", endpoint, v1)
    switched = client._request(
        "POST", endpoint, dict(body, request=new, event_id="model2")
    )
    assert switched["decision"]["matcher"].endswith(":r2:2")
    assert client._request("POST", endpoint, v1) == sent
    for agent in ("geo", "map"):
        assert len(readers[agent].read_events(routes[agent])) == 4
    assert not readers["other"].read_events("ignored")
    print(
        "Verified partial delivery, deduplicated retry, replay and destination isolation"
    )


if __name__ == "__main__":
    admin = secrets.token_hex(32)
    with (
        TemporaryDirectory() as root,
        broker(
            Path(os.environ["CHASKI_BIN"]).resolve(),
            "on",
            admin_token=admin,
            native=True,
        ) as conn,
    ):
        check(
            ChaskiClient(f"http://{conn.host}:{conn.port}", api_key=admin),
            Path(root) / "audit.db",
        )
