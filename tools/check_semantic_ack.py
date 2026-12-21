"""Exercise published semantic decisions through protected gRPC ACKs."""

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
from chaski import ChaskiClient, ChaskiError
from chaski.delivery import SemanticDelivery

admin = secrets.token_hex(32)
address, http = port(), port()
while address == http:
    http = port()
url = f"http://127.0.0.1:{http}"
binary = Path(os.environ["CHASKI_BIN"]).resolve()


@contextmanager
def running(root):
    env = {
        "CHASKI_AUDIT_ACKS": "true",
        "CHASKI_STREAM_ADMIN_TOKEN": admin,
        "CHASKI_HTTP_ADDR": f"127.0.0.1:{http}",
        "CHASKI_GRPC_ADDR": f"127.0.0.1:{address}",
        "CHASKI_DATA_DIR": str(Path(root) / "data"),
    }
    proc = subprocess.Popen([binary], cwd=root, env=env, stdout=subprocess.DEVNULL)
    try:
        for _ in range(200):
            assert proc.poll() is None
            try:
                ChaskiClient(url, timeout=2).healthz()
                break
            except (OSError, RuntimeError):
                time.sleep(0.05)
        else:
            raise TimeoutError("server not ready")
        yield
    finally:
        proc.kill()
        proc.wait(timeout=10)


def exercise(root, channel):
    control = ChaskiClient(url, api_key=admin)
    stream = control._request(
        "POST",
        "/admin/v1/streams",
        {
            "namespace": "default",
            "name": "addresses",
            "sync_on_publish": True,
            "schemaless": True,
        },
    )

    def grant(role):
        return control._request(
            "POST",
            "/admin/v1/streams/default/addresses/access",
            {
                "principal": "geo",
                "stream_id": stream["stream_id"],
                "role": role,
                "group": "geo" if role == "consumer" else "",
                "ttl_seconds": 600,
            },
        )["token"]

    producer = ChaskiClient(url, api_key=grant("producer"))
    auth = (("authorization", "Bearer " + grant("consumer")),)
    control.register_agent("geo", [])
    router = SemanticDelivery(
        control, Path(root) / "decision.db", {"geo": "addresses"}, {"geo": producer}
    )
    request = {
        "namespace": "default",
        "stream_id": "poi",
        "contract_version": "1",
        "intent": "hotel moved",
        "attributes": {},
        "subscriptions": [
            {
                "agent_id": "geo",
                "interest": "hotel moved",
                "min_similarity": 0.8,
                "requires": {},
            }
        ],
    }
    record = router.deliver(request, "evt-42", "Moved", {"id": 42})
    receipt = record["receipts"]["geo"]
    client = rpc.BrokerServiceStub(channel)
    params = {"namespace": "default", "stream": "addresses", "consumer_group": "geo"}
    sub = client.Subscribe(
        pb.SubscribeRequest(
            **params, start_position=pb.START_POSITION_EARLIEST, max_in_flight=1
        ),
        metadata=auth,
        timeout=10,
    )
    item = next(sub)
    assert (item.event.id, item.partition, item.sequence) == (
        receipt["message_id"],
        receipt["partition"],
        receipt["sequence"],
    )
    assert (
        router.audit_consumption("poi", "evt-42", {"geo": "geo"})["acknowledgements"][
            "geo"
        ]
        is None
    )
    ack = pb.AckRequest(**params, delivery_id=item.delivery_id)
    assert client.Ack(ack, metadata=auth, timeout=5).acknowledged
    assert not client.Ack(ack, metadata=auth, timeout=5).acknowledged
    sub.cancel()
    try:
        producer._request("GET", "/admin/v1/streams/default/addresses/ack-receipt")
    except ChaskiError as exc:
        assert exc.status == 403
    else:
        raise AssertionError("producer accessed admin ACK lookup")
    evidence = router.audit_consumption("poi", "evt-42", {"geo": "geo"})
    assert evidence["acknowledgements"]["geo"]["delivery_id"] == item.delivery_id
    assert (
        router.audit_consumption("poi", "evt-42", {"geo": "other"})["acknowledgements"][
            "geo"
        ]
        is None
    )
    return router, evidence


with tempfile.TemporaryDirectory() as root:
    with running(root), grpc.insecure_channel(f"127.0.0.1:{address}") as channel:
        router, evidence = exercise(root, channel)
    with running(root):
        assert router.audit_consumption("poi", "evt-42", {"geo": "geo"}) == evidence
        print(json.dumps(evidence))
