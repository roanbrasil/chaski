"""Fill a disposable broker of an earlier version, then open its data with the current one.

Usage: CHASKI_OLD_BIN=<0.9.0 server> CHASKI_BIN=<new server> python3 tools/check_upgrade.py
"""

import base64
import os
import secrets
import signal
from pathlib import Path

import check_closed_broker as closed
from check_closed_broker import Broker, disposable, kek

NEW = closed.BIN
OLD = Path(os.environ["CHASKI_OLD_BIN"]).resolve()
EVENTS = "/v1/namespaces/default/streams/orders/events"


POLICIES = ("policies", "egress", "guardrails", "sandbox/policies", "provenance/keys", "keys")


def policies(b, token=None):
    return {p: ok(b.call("GET", f"/admin/v1/auth/{p}", token=token)) for p in POLICIES}


def kept(old, new, path=""):
    """Everything the old version showed is still there. New fields may appear."""
    if isinstance(old, dict):
        for key, value in old.items():
            assert key in new, f"{path}/{key} is gone"
            kept(value, new[key], f"{path}/{key}")
    elif isinstance(old, list) and old and isinstance(old[0], dict):
        name = next(k for k in ("id", "key_id", "agent_id") if k in old[0])
        kept({x[name]: x for x in old}, {x[name]: x for x in new}, path)
    else:
        assert old == new, f"{path}: {old} became {new}"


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
    ok(b.call("POST", "/admin/v1/ai/keys", {"agent_id": "a1", "max_cost_usd_micros": 5}))
    api = ok(b.call("POST", "/admin/v1/auth/keys", {"subject": "a1", "roles": ["admin"]}))
    sealed = ok(
        b.call(
            "POST",
            "/v1/privacy/encrypt",
            {"subject_id": "user-1", "payload": {"email": "x@example.com"}, "pii_fields": ["email"]},
        )
    )
    rule = {
        "id": "deny-x",
        "effect": "deny",
        "subjects": ["agent:x"],
        "actions": ["publish"],
        "streams": ["orders"],
    }
    ok(b.call("POST", "/admin/v1/auth/policies", {"rule": rule}))
    egress = ok(b.call("GET", "/admin/v1/auth/egress")) | {"blocked_hosts": ["bad.example"]}
    ok(b.call("PUT", "/admin/v1/auth/egress", egress))
    guard = ok(b.call("GET", "/admin/v1/auth/guardrails"))
    ok(b.call("PUT", "/admin/v1/auth/guardrails", guard))
    sandbox = {"id": "p1", "agent_pattern": "a*", "allowed_tools": ["read"], "denied_tools": []}
    ok(b.call("POST", "/admin/v1/auth/sandbox/policies", sandbox))
    public = base64.b64encode(bytes([88]) + bytes([102]) * 31).decode()
    signer = {"agent_id": "a1", "public_key_b64": public}
    ok(b.call("POST", "/admin/v1/auth/provenance/keys", signer))
    chain = ok(b.call("GET", "/admin/v1/auth/audit/verify"))
    before = policies(b)
    # The built-in rules may change with the version. Those of the operator may not.
    rules = before["policies"]["policies"]
    before["policies"]["policies"] = [r for r in rules if r["id"] == "deny-x"]
    before["guardrails"].pop("stats")  # counted since the last start
    return api, sealed, before, chain


def verify(b, admin, key, sealed, before, old_chain):
    kept(before, policies(b, admin))
    # The administrator token does not reach events. A key made by the old version does.
    events = ok(b.call("GET", EVENTS + "?limit=200", token=key))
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
    assert chain["valid"] and chain["entries_checked"] >= old_chain["entries_checked"], chain
    # The first call after an upgrade must continue the sequence, not reuse one.
    ack = ok(b.call("POST", EVENTS, {"id": "new", "type": "order", "payload": {}}, key))
    repeat = ok(b.call("POST", EVENTS, {"id": "o7", "type": "order", "payload": {"n": 7}}, key))
    assert ack["sequence"] == 51 and repeat["deduplicated"] and repeat["sequence"] == 8


def check(kill, with_admin, with_kek):
    settings = {"CHASKI_MASTER_KEK_B64": kek()} if with_kek else {}
    admin = secrets.token_hex(32) if with_admin else None
    with disposable() as root:
        b = Broker(root, **settings)
        closed.BIN = OLD
        with b.running():
            api, sealed, before, chain = fill(b)
            if kill:
                b.process.send_signal(signal.SIGKILL)
                b.process.wait()
        closed.BIN = NEW
        extra = {"CHASKI_STREAM_ADMIN_TOKEN": admin} if admin else {}
        with b.running(**extra):
            verify(b, admin, api["token"] if admin else None, sealed, before, chain)
            ok(b.call("DELETE", "/admin/v1/schedules/s1", token=admin))
        with b.running(**extra):
            assert "'s1'" not in str(ok(b.call("GET", "/admin/v1/schedules", token=admin)))
            assert "'wh-1'" in str(ok(b.call("GET", "/admin/v1/webhooks", token=admin)))
        secret = b"upgrade-check-secret"
        assert not with_kek or secret not in (root / "data" / "control-plane.redb").read_bytes()
        print(f"ok: kill={kill} admin={with_admin} kek={with_kek}", flush=True)


if __name__ == "__main__":
    check(kill=False, with_admin=False, with_kek=True)
    check(kill=True, with_admin=True, with_kek=True)
    check(kill=True, with_admin=False, with_kek=False)
