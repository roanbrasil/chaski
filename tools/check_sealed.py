"""End-to-end sealed agent test. Requires a disposable local Vault binary."""

import copy
import json
import os
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError

import requests
from chaski import ChaskiClient, ChaskiError
from chaski.sealed import VaultTransit
from cryptography.exceptions import InvalidTag

HTTP = requests.Session()
HTTP.trust_env = False


def addr():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


@contextmanager
def run(cmd, env, cwd, url):
    proc = subprocess.Popen(
        cmd, cwd=cwd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        for _ in range(250):
            if proc.poll() is not None:
                raise RuntimeError("process exited during startup")
            try:
                if HTTP.get(url, timeout=1).ok:
                    break
            except requests.ConnectionError:
                pass
            time.sleep(0.05)
        else:
            raise TimeoutError("not ready")
        yield
    finally:
        proc.kill()
        proc.wait()


@contextmanager
def vault_roles(path):
    vault = addr()
    root = secrets.token_urlsafe(32)
    base = "http://" + vault
    binary = os.environ.get("VAULT_BIN") or shutil.which("vault")
    if not binary:
        raise RuntimeError("set VAULT_BIN")
    with run(
        [
            binary,
            "server",
            "-dev",
            "-dev-listen-address=" + vault,
            "-dev-no-store-token",
        ],
        {"HOME": path, "VAULT_DEV_ROOT_TOKEN_ID": root},
        path,
        base + "/v1/sys/health",
    ):

        def create(endpoint, data):
            res = HTTP.post(
                base + "/v1/" + endpoint,
                json=data,
                headers={"X-Vault-Token": root},
                timeout=15,
            )
            res.raise_for_status()
            return res.json() if res.content else None

        create("sys/mounts/transit", {"type": "transit"})
        create("transit/keys/agents", {"type": "rsa-2048", "exportable": False})

        def role(name, operation, cap):
            rule = f'path "transit/{operation}/agents" {{capabilities=["{cap}"]}}'
            create("sys/policies/acl/" + name, {"policy": rule})
            token = create("auth/token/create", {"policies": [name], "ttl": "10m"})[
                "auth"
            ]["client_token"]
            return VaultTransit(base, "agents", token)

        writer = role("writer", "keys", "read")
        reader = role("reader", "decrypt", "update")
        yield writer, reader, create


def test(path):
    with vault_roles(path) as (writer, reader, create):
        admin_token = secrets.token_urlsafe(32)
        http = addr()
        broker = "http://" + http
        server = Path(os.getenv("CHASKI_BIN", "target/debug/chaski-server")).resolve()
        with run(
            [server],
            {
                "CHASKI_STREAM_ADMIN_TOKEN": admin_token,
                "CHASKI_DATA_DIR": path,
                "CHASKI_HTTP_ADDR": http,
                "CHASKI_GRPC_ADDR": addr(),
            },
            path,
            broker + "/healthz",
        ):
            admin = ChaskiClient(broker, api_key=admin_token)
            meta = admin.create_stream("tasks", encrypted=True)
            sid = meta["stream_id"]
            assert meta["encrypted"]
            assert not admin.create_stream("plain")["encrypted"]

            def client(role):
                grant = HTTP.post(
                    broker + "/admin/v1/streams/default/tasks/access",
                    json={
                        "principal": "test-" + role,
                        "role": role,
                        "stream_id": sid,
                        "group": "workers" if role == "consumer" else "",
                        "ttl_seconds": 60,
                    },
                    headers=admin._headers(),
                    timeout=5,
                )
                grant.raise_for_status()
                return ChaskiClient(broker, api_key=grant.json()["token"])

            producer = client("producer")
            consumer = client("consumer")
            original = {
                "type": "case.classified",
                "task_id": "private-task-123",
                "correlation_id": "secret-correlation",
                "payload": {"name": "sensitive customer"},
            }
            try:
                producer.publish("tasks", "normal", original)
            except ChaskiError as exc:
                assert exc.status == 400
            else:
                raise AssertionError("accepted plaintext")
            for version in (1, 2):
                if version == 2:
                    create("transit/keys/agents/rotate", {})
                sealed = writer.recipient().seal(sid, original)
                assert sealed["payload"]["version"] == version
                producer.publish_sealed("tasks", sealed)
            events = consumer.read_events("tasks")
            assert len(events) == 2
            for event in events:
                assert "private-task" not in json.dumps(event) and not event["headers"]
                assert reader.open(sid, event) == original
            try:
                writer.open(sid, events[0])
            except HTTPError as exc:
                assert exc.code == 403
            else:
                raise AssertionError("producer could decrypt")
            tampered = copy.deepcopy(events[0])
            tampered["id"] = str(uuid.uuid4())
            try:
                reader.open(sid, tampered)
            except InvalidTag:
                pass
            else:
                raise AssertionError("accepted changed ID")
            segments = list(Path(path).rglob("*.seg"))
            assert any(file.stat().st_size for file in segments), "missing persisted segments"
            for file in segments:
                data = file.read_bytes()
                assert (
                    b"private-task-123" not in data
                    and b"sensitive customer" not in data
                )
            print(
                "Vault Transit passed: plaintext rejected, metadata sealed, rotation, ACLs and tamper detection"
            )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        test(directory)
