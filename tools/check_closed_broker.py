"""Check startup policy, enforcement lock, and keys at rest on disposable brokers.

Usage: CHASKI_BIN=target/debug/chaski-server python3 tools/check_closed_broker.py
"""

import base64
import json
import os
import secrets
import shutil
import socket
import stat
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from pathlib import Path

BIN = Path(os.environ["CHASKI_BIN"]).resolve()
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def broker_ports():
    # Hold the HTTP reservation while selecting the gRPC port.
    with socket.socket() as http:
        http.bind(("127.0.0.1", 0))
        return http.getsockname()[1], port()


class Broker:
    def __init__(self, root, **settings):
        self.http, grpc = broker_ports()
        self.auto_ports = not {"CHASKI_HTTP_ADDR", "CHASKI_GRPC_ADDR"}.intersection(settings)
        self.root = root
        self.env = {
            "CHASKI_DATA_DIR": str(root / "data"),
            "CHASKI_HTTP_ADDR": f"127.0.0.1:{self.http}",
            "CHASKI_GRPC_ADDR": f"127.0.0.1:{grpc}",
            **settings,
        }

    def refuses(self, reason, **settings):
        env = {k: v for k, v in {**self.env, **settings}.items() if v is not None}
        try:
            run = subprocess.run([BIN], cwd=self.root, env=env, capture_output=True, timeout=15)
        except subprocess.TimeoutExpired:
            raise AssertionError(f"the broker started, expected: {reason}") from None
        output = (run.stdout + run.stderr).decode()
        assert run.returncode != 0 and reason in output, output[-800:]
        for name, value in env.items():
            if "TOKEN" in name or "KEK" in name:
                assert len(value) < 16 or value not in output, f"{name} was logged"

    @contextmanager
    def running(self, **settings):
        auto = self.auto_ports and not {"CHASKI_HTTP_ADDR", "CHASKI_GRPC_ADDR"}.intersection(settings)
        for attempt in range(3):
            env = {k: v for k, v in {**self.env, **settings}.items() if v is not None}
            with (self.root / "log").open("a+b") as log:
                offset = log.tell()
                process = subprocess.Popen([BIN], cwd=self.root, env=env, stdout=log, stderr=log)
                self.process = process
                try:
                    for _ in range(150):
                        if process.poll() is not None:
                            log.seek(offset)
                            output = log.read().decode(errors="replace")
                            if auto and attempt < 2 and "Address already in use" in output:
                                self.http, grpc = broker_ports()
                                self.env["CHASKI_HTTP_ADDR"] = f"127.0.0.1:{self.http}"
                                self.env["CHASKI_GRPC_ADDR"] = f"127.0.0.1:{grpc}"
                                break
                            raise AssertionError(output[-1500:])
                        try:
                            ready = self.call("GET", "/readyz")[0] == 200
                        except OSError:
                            ready = False
                        if ready:
                            yield self
                            return
                        time.sleep(0.1)
                    else:
                        raise AssertionError("readiness timeout")
                finally:
                    process.terminate()
                    process.wait(timeout=20)

    def call(self, method, path, body=None, token=None, **headers):
        headers = {k.replace("_", "-"): v for k, v in headers.items()}
        if token:
            headers["Authorization"] = "Bearer " + token
        data = None if body is None else json.dumps(body).encode()
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.http}{path}", data, headers, method=method
        )
        try:
            with OPENER.open(request, timeout=10) as response:
                raw = response.read()
                status = response.status
        except urllib.error.HTTPError as error:
            raw, status = error.read(), error.code
        try:
            return status, json.loads(raw)
        except ValueError:
            return status, raw


def kek():
    return base64.b64encode(secrets.token_bytes(32)).decode()


@contextmanager
def disposable():
    with tempfile.TemporaryDirectory() as tmp:
        yield Path(tmp)


def check_startup_policy():
    with disposable() as root:
        broker = Broker(root)
        broker.refuses("without authentication", CHASKI_HTTP_ADDR=f"0.0.0.0:{port()}")
        broker.refuses("without authentication", CHASKI_GRPC_ADDR=f"0.0.0.0:{port()}")
        broker.refuses("32", CHASKI_STREAM_ADMIN_TOKEN="short")
        broker.refuses("KEK", CHASKI_MASTER_KEK_B64="invalid")
        broker.refuses("CHASKI_RAFT_SHARED_SECRET", CHASKI_RAFT_SHARED_SECRET="short")
        # Peers without a replicated log would look like a cluster and store events once.
        broker.refuses("CHASKI_CLUSTER_QUORUM=true", CHASKI_CLUSTER_PEERS="2=http://127.0.0.1:9")
        same = secrets.token_hex(32)
        broker.refuses("must differ", CHASKI_RAFT_SHARED_SECRET=same,
                       CHASKI_STREAM_ADMIN_TOKEN=same)


def check_enforcement_lock():
    admin = secrets.token_hex(32)
    with disposable() as root, Broker(root, CHASKI_STREAM_ADMIN_TOKEN=admin).running() as broker:
        streams = "/admin/v1/streams"
        assert broker.call("GET", streams)[0] == 401
        assert broker.call("GET", streams, X_Client_Cert_Subject="CN=admin")[0] == 401
        assert broker.call("GET", streams, token="0" * 64)[0] == 403
        assert broker.call("GET", streams, token=admin)[0] == 200
        status, body = broker.call("POST", "/admin/v1/auth/enforce", {"enforce": False}, admin)
        assert status == 409, (status, body)
        assert broker.call("GET", streams)[0] == 401
        vote = {"pre_vote": False, "request": {
            "vote": {"leader_id": {"term": 99, "voted_for": 9}, "committed": False},
            "last_log_id": None}}
        assert broker.call("POST", "/internal/raft/v2/vote", vote)[0] in (401, 403, 404)
        event = {"type": "a", "partition_key": "p", "payload": {"email": "fixture@example.org"},
                 "headers": {"x-chaski-pii-fields": "email"}}
        broker.call("POST", streams, {"name": "s", "schemaless": True}, admin)
        key = broker.call("POST", "/admin/v1/auth/keys", {
            "subject": "agent:a", "kind": "agent", "namespaces": ["default"], "roles": ["agent"],
        }, admin)[1]["token"]
        events = "/v1/namespaces/default/streams/s/events"
        status, body = broker.call("POST", events, event, key)
        assert status >= 400, "PII was accepted on a protected broker without a master key"
        assert b"fixture@example.org" not in stored_bytes(root)


def stored_bytes(root):
    return b"".join(p.read_bytes() for p in (root / "data").rglob("*") if p.is_file())


def check_keys_at_rest_and_recovery():
    admin, master = secrets.token_hex(32), kek()
    with disposable() as root:
        broker = Broker(root, CHASKI_STREAM_ADMIN_TOKEN=admin, CHASKI_MASTER_KEK_B64=master)
        events = "/v1/namespaces/default/streams/s/events"
        event = {"type": "a", "partition_key": "p", "payload": {"email": "fixture@example.org"},
                 "headers": {"x-chaski-pii-fields": "email"}}
        with broker.running():
            broker.call("POST", "/admin/v1/streams", {"name": "s", "schemaless": True}, admin)
            key = broker.call("POST", "/admin/v1/auth/keys", {
                "subject": "agent:a", "kind": "agent", "namespaces": ["default"],
                "roles": ["agent"],
            }, admin)[1]["token"]
            status, body = broker.call("POST", events, event, key)
            assert status < 300, (status, body)
            status, body = broker.call("POST", "/admin/v1/webhooks", {
                "id": "hook", "source_stream": "s", "target_url": "https://example.com/hook",
                "signing_secret": "webhook-signing-fixture",
            }, admin)
            assert status < 300, (status, body)
        at_rest = stored_bytes(root)
        for secret in (b"fixture@example.org", master.encode(), base64.b64decode(master),
                       admin.encode(), key.encode(), b"webhook-signing-fixture"):
            assert secret not in at_rest, "a secret is readable in the data directory"
        for path in (root / "data").rglob("*.redb"):
            if "security" in path.name or "control" in path.name:
                mode = stat.S_IMODE(path.stat().st_mode)
                assert mode & 0o077 == 0, f"{path.name} has mode {mode:o}"

        shutil.copytree(root / "data", root / "restored")
        restored = {"CHASKI_DATA_DIR": str(root / "restored")}
        broker.refuses("KEK", **restored, CHASKI_MASTER_KEK_B64=kek())
        broker.refuses("KEK", **restored, CHASKI_MASTER_KEK_B64=None)
        with broker.running(**restored):
            assert broker.call("GET", "/admin/v1/streams")[0] == 401
            assert broker.call("GET", events, token=key)[0] == 200
            status, hooks = broker.call("GET", "/admin/v1/webhooks", token=admin)
            assert status == 200 and [h["id"] for h in hooks["webhooks"]] == ["hook"], hooks
            status, report = broker.call("GET", "/admin/v1/auth/audit/verify", token=admin)
            assert status == 200 and report["valid"], report


def check_enforcement_survives_restart():
    with disposable() as root:
        broker = Broker(root)
        with broker.running():
            admin = broker.call("POST", "/admin/v1/auth/keys", {
                "subject": "admin:root", "kind": "admin", "namespaces": ["*"], "roles": ["admin"],
            })[1]["token"]
            assert broker.call("POST", "/admin/v1/auth/enforce", {"enforce": True})[0] in (401, 403)
            assert broker.call("POST", "/admin/v1/auth/enforce", {"enforce": True}, admin)[0] == 200
        with broker.running():
            assert broker.call("GET", "/admin/v1/streams")[0] == 401
            assert broker.call("GET", "/admin/v1/streams", token=admin)[0] == 200


if __name__ == "__main__":
    for check in (check_startup_policy, check_enforcement_lock, check_keys_at_rest_and_recovery,
                  check_enforcement_survives_restart):
        check()
        print(check.__name__, "passed", flush=True)
