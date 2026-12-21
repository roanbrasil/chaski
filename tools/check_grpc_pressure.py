"""Manual unary and streaming contention probe using bench_storage bindings."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import broker_pb2 as pb
import broker_pb2_grpc as rpc
import grpc
from bench_semantic import broker, port
from chaski import ChaskiClient

p = port()
with (
    broker(Path(os.environ["CHASKI_BIN"]), "off", publish_limit=1, grpc_port=p) as conn,
    grpc.insecure_channel(f"127.0.0.1:{p}") as channel,
):
    c = ChaskiClient(f"http://{conn.host}:{conn.port}")
    c._request(
        "POST",
        "/admin/v1/streams",
        {
            "name": "pressure",
            "namespace": "default",
            "schemaless": True,
            "sync_on_publish": True,
        },
    )
    stub = rpc.BrokerServiceStub(channel)
    for stream in (False, True):
        gate = Barrier(24)

        def send(i, stream=stream):
            request = pb.PublishRequest(
                namespace="default",
                stream="pressure",
                event=pb.CloudEventEnvelope(
                    id=str((stream, i)), payload=b"test", event_type="test"
                ),
            )
            if stream:
                return next(stub.PublishStream(iter([request]), timeout=10))
            return stub.Publish(request, timeout=10)

        def run(i, gate=gate, send=send):
            gate.wait(timeout=8)
            try:
                send(i)
                return True
            except grpc.RpcError as e:
                assert e.code() == grpc.StatusCode.RESOURCE_EXHAUSTED, e
                return False

        with ThreadPoolExecutor(24) as pool:
            results = list(pool.map(run, range(24)))
        print(stream, sum(results), results.count(False))
        assert 0 < sum(results) < 24
        for i, ok in enumerate(results):
            if not ok:
                assert not send(i).deduplicated
    assert len(c.read_events("pressure")) == 48
