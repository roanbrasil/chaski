"""Fill a disposable broker of an earlier version, then open its data with the current one.

Usage: CHASKI_OLD_BIN=<0.9.0 server> CHASKI_BIN=<new server> python3 tools/check_upgrade.py
"""

import os
import secrets
import signal
from pathlib import Path

import check_closed_broker as closed
from check_closed_broker import Broker, disposable, kek

NEW = closed.BIN
OLD = Path(os.environ["CHASKI_OLD_BIN"]).resolve()
EVENTS = "/v1/namespaces/default/streams/orders/events"


def ok(result):
    status, body = result
    assert 200 <= status < 300, (status, body)
    return body


def fill(b):
    ok(b.call("POST", "/admin/v1/streams", {"name": "orders", "schemaless": True}))
    for i in range(50):
        ok(b.call("POST", EVENTS, {"id": f"o{i}", "type": "order", "payload": {"n": i}}))
    ok(b.call("PUT", "/admin/v1/kv/default/color", {"value": "blue"}))
    ok(
        b.call(
            "POST",
            "/admin/v1/schedules",
            {"id": "s1", "stream": "orders", "event_type": "tick", "cron": "@hourly"},
        )
    )
    ok(
        b.call(
            "POST",
            "/admin/v1/webhooks",
            {
                "id": "wh-1",
                "source_stream": "orders",
                "target_url": "https://example.com/hook",
                "signing_secret": "upgrade-check-secret",
            },
        )
    )
    ai = ok(b.call("POST", "/admin/v1/ai/keys", {"agent_id": "a1", "max_cost_usd_micros": 5}))
    api = ok(b.call("POST", "/admin/v1/auth/keys", {"subject": "a1", "roles": ["admin"]}))
    sealed = ok(
        b.call(
            "POST",
            "/v1/privacy/encrypt",
            {"subject_id": "user-1", "payload": {"email": "x@example.com"}, "pii_fields": ["email"]},
        )
    )
    return ai, api, sealed


def verify(b, admin, sealed):
    events = ok(b.call("GET", EVENTS + "?limit=200", token=admin))
    text = str(events)
    assert all(f"'o{i}'" in text for i in range(50)), text[:500]
    assert "blue" in str(ok(b.call("GET", "/admin/v1/kv/default/color", token=admin)))
    assert "'s1'" in str(ok(b.call("GET", "/admin/v1/schedules", token=admin)))
    hooks = ok(b.call("GET", "/admin/v1/webhooks", token=admin))
    assert "'wh-1'" in str(hooks) and "upgrade-check-secret" not in str(hooks), hooks
    assert "'a1'" in str(ok(b.call("GET", "/admin/v1/ai/keys", token=admin)))
    assert "'a1'" in str(ok(b.call("GET", "/admin/v1/auth/keys", token=admin)))
    opened = ok(b.call("POST", "/v1/privacy/decrypt", {"payload": sealed["payload"]}, admin))
    assert "x@example.com" in str(opened), opened
    chain = ok(b.call("GET", "/admin/v1/auth/audit/verify", token=admin))
    # The first call after an upgrade must continue the sequence, not reuse one.
    ack = ok(b.call("POST", EVENTS, {"id": "new", "type": "order", "payload": {}}, admin))
    repeat = ok(b.call("POST", EVENTS, {"id": "o7", "type": "order", "payload": {"n": 7}}, admin))
    return chain, ack, repeat


def check(kill, with_admin):
    settings = {"CHASKI_MASTER_KEK_B64": kek()}
    admin = secrets.token_hex(32) if with_admin else None
    with disposable() as root:
        b = Broker(root, **settings)
        closed.BIN = OLD
        with b.running():
            _, _, sealed = fill(b)
            if kill:
                b.process.send_signal(signal.SIGKILL)
        closed.BIN = NEW
        extra = {"CHASKI_STREAM_ADMIN_TOKEN": admin} if admin else {}
        with b.running(**extra):
            chain, ack, repeat = verify(b, admin, sealed)
            ok(b.call("DELETE", "/admin/v1/schedules/s1", token=admin))
        with b.running(**extra):
            assert "'s1'" not in str(ok(b.call("GET", "/admin/v1/schedules", token=admin)))
            assert "'wh-1'" in str(ok(b.call("GET", "/admin/v1/webhooks", token=admin)))
        secret = b"upgrade-check-secret"
        assert secret not in (root / "data" / "control-plane.redb").read_bytes()
        print(f"kill={kill} admin={with_admin}: ok, next={ack} repeat={repeat} audit={chain}")


if __name__ == "__main__":
    for kill in (False, True):
        for with_admin in (False, True):
            check(kill, with_admin)
