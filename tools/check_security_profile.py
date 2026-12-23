"""Local acceptance checks for protected deployments, using disposable grants."""

import http.client
import json
import os
import secrets
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

import broker_pb2 as pb
import broker_pb2_grpc as rpc
import grpc
from bench_semantic import port

BIN = Path(os.environ["CHASKI_BIN"]).resolve()


def check_shared_admission(request, grpc_port, admin, producer):
    """HTTP, gRPC and MCP must apply the same policies. Returns an agent API key."""
    auth = "/admin/v1/auth"
    agent = request(
        auth + "/keys",
        201,
        [admin],
        "POST",
        {
            "subject": "agent:pilot",
            "kind": "agent",
            "namespaces": ["default"],
            "roles": ["agent"],
        },
    )["token"]
    events = "/v1/namespaces/default/streams/alpha/events"
    call = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "chaski_publish",
            "arguments": {
                "stream": "alpha",
                "event_type": "test",
                "payload": {"ok": True},
            },
        },
    }
    result = request("/mcp", 200, [agent], "POST", call)
    assert not result.get("error") and not result["result"].get("isError")
    request("/mcp", 403, [producer], "POST", call)

    policies = [
        (
            "guardrails",
            {"secret_mode": "block", "prompt_injection_mode": "block", "exempt_streams": []},
            {"secret_mode": "off", "prompt_injection_mode": "off", "exempt_streams": []},
            {"note": "AKIA1234567890ABCDEF"},
        ),
        (
            "provenance/policy",
            {"require_signed": True},
            {"require_signed": False},
            {"note": "unsigned"},
        ),
    ]
    for path, closed, opened, payload in policies:
        request(f"{auth}/{path}", 200, [admin], "PUT", closed)
        with grpc.insecure_channel(f"127.0.0.1:{grpc_port}") as channel:
            client = rpc.BrokerServiceStub(channel)
            event = pb.CloudEventEnvelope(event_type="test", payload=json.dumps(payload).encode())
            item = pb.PublishRequest(namespace="default", stream="alpha", event=event)
            for key in (agent, producer):
                metadata = [("authorization", "Bearer " + key)]
                for publish in (
                    lambda: client.Publish(item, metadata=metadata, timeout=5),
                    lambda: list(client.PublishStream(iter([item]), metadata=metadata, timeout=5)),
                ):
                    try:
                        publish()
                    except grpc.RpcError as error:
                        assert error.code() in (
                            grpc.StatusCode.INVALID_ARGUMENT,
                            grpc.StatusCode.PERMISSION_DENIED,
                        ), error
                    else:
                        raise AssertionError(f"gRPC skipped {path}")
        for key in (agent, producer):
            try:
                request(events, 202, [key], "POST", {"event_type": "test", "payload": payload})
            except AssertionError:
                pass
            else:
                raise AssertionError(f"HTTP skipped {path}")
        call["params"]["arguments"]["payload"] = payload
        try:
            result = request("/mcp", 200, [agent], "POST", call)
        except AssertionError:
            pass
        else:
            assert result.get("error") or result["result"].get("isError"), f"MCP skipped {path}"
        request(f"{auth}/{path}", 200, [admin], "PUT", opened)
    return agent


def check(version, root):
    http_port, grpc_port = port(), port()
    while grpc_port == http_port:
        grpc_port = port()
    admin = secrets.token_hex(32)
    secret = root / "token"
    env = {
        "CHASKI_SECURITY_PROFILE": "restricted",
        "CHASKI_VERSION": version,
        "CHASKI_DATA_DIR": str(root / "data"),
        "CHASKI_HTTP_ADDR": f"127.0.0.1:{http_port}",
        "CHASKI_GRPC_ADDR": f"127.0.0.1:{grpc_port}",
    }

    def rejected(settings):
        r = subprocess.run(
            [BIN], cwd=root, env=settings, timeout=8, capture_output=True, check=False
        )
        assert r.returncode != 0 and admin.encode() not in r.stdout + r.stderr

    rejected(env)
    env["CHASKI_STREAM_ADMIN_TOKEN_FILE"] = str(secret)
    rejected(env)
    secret.write_text(admin + "\n")
    secret.chmod(0o644)
    rejected(env)
    secret.chmod(0o600)
    rejected(dict(env, CHASKI_STREAM_ADMIN_TOKEN=admin))
    rejected(dict(env, CHASKI_SECURITY_PROFILE="unknown"))
    for k in ("CHASKI_HTTP_ADDR", "CHASKI_GRPC_ADDR"):
        rejected({**env, k: "0.0.0.0:0"})

    def request(path, expected, tokens=(), method="GET", body=None):
        conn = http.client.HTTPConnection("127.0.0.1", http_port, timeout=3)
        try:
            conn.putrequest(method, path)
            for token in tokens:
                conn.putheader("Authorization", "Bearer " + token)
            raw = b"" if body is None else json.dumps(body).encode()
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Content-Length", str(len(raw)))
            conn.endheaders(raw)
            response = conn.getresponse()
            data = response.read()
            assert response.status == expected, (
                method,
                path,
                response.status,
                expected,
            )
            if tokens and expected < 300:
                assert response.getheader("cache-control") == "no-store"
            if path == "/ui":
                assert response.getheader("x-content-type-options") == "nosniff"
                assert "frame-ancestors 'none'" in response.getheader(
                    "content-security-policy"
                )
            if (
                data
                and expected < 300
                and "application/json" in response.getheader("content-type", "")
            ):
                return json.loads(data)
        finally:
            conn.close()

    @contextmanager
    def running():
        with tempfile.TemporaryFile() as log:
            proc = subprocess.Popen([BIN], cwd=root, env=env, stdout=log, stderr=log)
            try:
                for _ in range(200):
                    assert proc.poll() is None
                    try:
                        request("/healthz", 200)
                        break
                    except OSError:
                        time.sleep(0.05)
                else:
                    raise TimeoutError("startup")
                yield
            finally:
                proc.kill()
                proc.wait(timeout=10)
                log.seek(0)
                assert admin.encode() not in log.read()

    streams = "/admin/v1/streams"
    grants = streams + "/default/alpha/access"
    events = "/v1/namespaces/default/streams/alpha/events"
    with running():
        request(streams, 401)
        request(streams, 401, [admin, admin])
        if version == "default":
            request("/ui", 200, [admin])
        identity = request(
            streams,
            201,
            [admin],
            "POST",
            {
                "namespace": "default",
                "name": "alpha",
                "schemaless": True,
                "sync_on_publish": True,
            },
        )
        grant = {
            "stream_id": identity["stream_id"],
            "role": "producer",
            "principal": "agent",
            "ttl_seconds": 60,
        }
        request(grants, 400, [admin], "POST", dict(grant, ttl_seconds=0))
        request(grants, 409, [admin], "POST", dict(grant, stream_id="stale"))
        issued = request(grants, 201, [admin], "POST", grant)
        producer = issued["token"]
        assert producer not in json.dumps(request(grants, 200, [admin]))
        request(streams, 403, [producer])
        request(events, 403, [producer])
        message = {"event_type": "test", "payload": {"message": "example"}}
        request(events, 202, [producer], "POST", message)
        request(
            streams,
            201,
            [admin],
            "POST",
            {
                "namespace": "other",
                "name": "alpha",
                "schemaless": True,
                "sync_on_publish": True,
            },
        )
        request(
            events.replace("/default/", "/other/"), 403, [producer], "POST", message
        )
        consumer = request(
            grants, 201, [admin], "POST", dict(grant, role="consumer", group="readers")
        )["token"]
        request(events, 403, [consumer], "POST", message)
        temporary = request(grants, 201, [admin], "POST", dict(grant, ttl_seconds=1))[
            "token"
        ]
        time.sleep(1.1)
        request(events, 401, [temporary], "POST", message)
        with grpc.insecure_channel(f"127.0.0.1:{grpc_port}") as channel:
            client = rpc.AdminServiceStub(channel)
            for keys, code in [
                ([], grpc.StatusCode.UNAUTHENTICATED),
                ([producer], grpc.StatusCode.PERMISSION_DENIED),
                ([admin, admin], grpc.StatusCode.UNAUTHENTICATED),
                ([admin], None),
            ]:
                try:
                    client.ListStreams(
                        pb.ListStreamsRequest(namespace="default"),
                        metadata=[("authorization", "Bearer " + k) for k in keys],
                        timeout=5,
                    )
                    assert code is None
                except grpc.RpcError as error:
                    assert error.code() == code, (error.code(), code)
        if version == "default":
            agent = check_shared_admission(request, grpc_port, admin, producer)
        request(grants + "/" + issued["grant"]["id"], 204, [admin], "DELETE")
        request(events, 401, [producer], "POST", message)
    old_admin = admin
    admin = secrets.token_hex(32)
    secret.write_text(admin + "\r\n")
    with running():
        request(streams, 403, [old_admin])
        request(events, 401, [producer], "POST", message)
        listed = request(streams, 200, [admin])
        published = 2 if version == "default" else 1
        assert next(s for s in listed if s["name"] == "alpha")["total_messages"] == published
        if version == "default":
            request(events, 200, [agent])
            assert request("/admin/v1/auth/audit/verify", 200, [admin])["valid"]
    print(version, "restricted profile and persisted revocation passed")


for profile in ("default", "lightweight"):
    with tempfile.TemporaryDirectory() as tmp:
        check(profile, Path(tmp))
