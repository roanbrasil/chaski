"""Linux partial-write test. Only a disposable child gets an RLIMIT_FSIZE ceiling."""

import resource
import secrets
import signal
import subprocess
import time

from check_closed_broker import BIN, Broker, disposable, kek


def check(version):
    admin = secrets.token_hex(32)
    with disposable() as root:
        broker = Broker(
            root,
            CHASKI_VERSION=version,
            CHASKI_SEGMENT_WRITERS="2",
            CHASKI_STREAM_ADMIN_TOKEN=admin,
            CHASKI_MASTER_KEK_B64=kek(),
        )
        path = "/v1/namespaces/default/streams/test/events"
        with broker.running():
            status, stream = broker.call(
                "POST",
                "/admin/v1/streams",
                {"name": "test", "schemaless": True, "sync_on_publish": True},
                admin,
            )
            assert status == 201, status
            keys = {}
            for role in ["producer", "consumer"]:
                code, grant = broker.call(
                    "POST",
                    "/admin/v1/streams/default/test/access",
                    {
                        "stream_id": stream["stream_id"],
                        "role": role,
                        "principal": "test",
                        "group": "read" if role == "consumer" else "",
                        "ttl_seconds": 600,
                    },
                    admin,
                )
                assert code < 300, code
                keys[role] = grant["token"]
            first = {"id": "first", "type": "test", "payload": {"value": "confirmed"}}
            assert broker.call("POST", path, first, keys["producer"])[0] == 202
        event = {
            "id": "retry",
            "type": "test",
            "payload": {"value": secrets.token_hex(350000)},
        }
        before = signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        try:
            proc = subprocess.Popen(
                [BIN],
                cwd=root,
                env=broker.env,
                restore_signals=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        finally:
            signal.signal(signal.SIGXFSZ, before)
        try:
            for _ in range(200):
                if proc.poll() is not None:
                    raise RuntimeError("child stopped")
                try:
                    if broker.call("GET", "/readyz")[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.1)
            else:
                raise RuntimeError("readiness timeout")
            old = resource.prlimit(proc.pid, resource.RLIMIT_FSIZE)
            resource.prlimit(proc.pid, resource.RLIMIT_FSIZE, (524288, old[1]))
            try:
                status, body = broker.call("POST", path, event, keys["producer"])
                assert status == 507 and body["error"] == "file_limit", status
                print(version, "write refused", status, str(body)[:110], flush=True)
            finally:
                resource.prlimit(proc.pid, resource.RLIMIT_FSIZE, old)
            code, ack = broker.call("POST", path, event, keys["producer"])
            assert code == 202 and ack["sequence"] == 2, (code, str(ack)[:120])
        finally:
            proc.terminate()
            proc.wait(timeout=30)
        with broker.running():
            status, body = broker.call("GET", path, token=keys["consumer"])
            assert status == 200, status
            assert [(r["id"], r["payload"]) for r in body["events"]] == [
                (r["id"], r["payload"]) for r in (first, event)
            ]
        print(version, "confirmed prefix and retry verified after restart")


if __name__ == "__main__":
    for profile in ("default", "lightweight"):
        check(profile)
