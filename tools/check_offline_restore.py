"""Restore stopped, disposable brokers to fresh roots without copying credentials from the environment."""

import secrets
import shutil
import subprocess

from check_closed_broker import BIN, Broker, disposable, kek

EVENTS = "/v1/namespaces/default/streams/orders/events"


def grant(broker, stream_id, role, admin, name="orders"):
    status, result = broker.call(
        "POST",
        f"/admin/v1/streams/default/{name}/access",
        {
            "stream_id": stream_id,
            "principal": "drill",
            "role": role,
            "group": "read" if role == "consumer" else "",
            "ttl_seconds": 600,
        },
        admin,
    )
    assert 200 <= status < 300, status
    return result["token"]


def check(profile, split):
    admin = secrets.token_hex(32)
    settings = {
        "CHASKI_VERSION": profile,
        "CHASKI_STREAM_ADMIN_TOKEN": admin,
        "CHASKI_MASTER_KEK_B64": kek(),
    }
    volumes = ("data", "metadata") if split else ("data",)

    def instance(root):
        extra = {"CHASKI_METADATA_DIR": str(root / "metadata")} if split else {}
        return Broker(root, **settings, **extra)

    with disposable() as source, disposable() as backup, disposable() as destination:
        old = instance(source)
        if split:
            for volume in volumes:
                (source / volume).mkdir()
            subprocess.run(
                [BIN, "--init-split-storage"],
                cwd=source,
                env=old.env,
                check=True,
                timeout=30,
            )
        events = [
            {"id": f"order-{i}", "type": "order", "payload": {"n": i}} for i in range(4)
        ]
        with old.running():
            status, stream = old.call(
                "POST",
                "/admin/v1/streams",
                {"name": "orders", "schemaless": True, "sync_on_publish": True},
                admin,
            )
            assert status == 201, status
            producer = grant(old, stream["stream_id"], "producer", admin)
            consumer = grant(old, stream["stream_id"], "consumer", admin)
            for i, event in enumerate(events[:3], 1):
                status, ack = old.call("POST", EVENTS, event, producer)
                assert status == 202 and ack["sequence"] == i, status
        for volume in volumes:
            shutil.copytree(source / volume, backup / volume)
            (source / volume).rename(source / (volume + "-offline"))
            shutil.copytree(backup / volume, destination / volume)
        restored = instance(destination)
        for count in (3, 4):
            with restored.running():
                assert restored.call("GET", EVENTS)[0] in (401, 403)
                code, body = restored.call("GET", EVENTS, token=consumer)
                assert code == 200, code
                assert [(row["id"], row["payload"]) for row in body["events"]] == [
                    (e["id"], e["payload"]) for e in events[:count]
                ]
                if count == 3:
                    for event, expected in [(events[2], 3), (events[3], 4)]:
                        code, ack = restored.call("POST", EVENTS, event, producer)
                        assert code == 202 and ack["sequence"] == expected, (
                            code,
                            ack.get("sequence"),
                        )
        print(
            profile, volumes, "offline restore, grants, replay and next sequence passed"
        )


if __name__ == "__main__":
    for version in ("default", "lightweight"):
        for separate in (False, True):
            check(version, separate)
