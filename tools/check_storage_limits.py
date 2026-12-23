"""Verify storage admission, recovery and namespace isolation on disposable brokers."""

import argparse
import json
import secrets
from concurrent.futures import ThreadPoolExecutor

from check_closed_broker import Broker, disposable, kek


def check_grpc(address, token):
    import broker_pb2 as pb
    import broker_pb2_grpc as rpc
    import grpc

    with grpc.insecure_channel(address) as channel:
        client = rpc.BrokerServiceStub(channel)
        event = pb.CloudEventEnvelope(
            id="grpc-rejected",
            event_type="test",
            payload=json.dumps({"blob": "x" * 4096}).encode(),
        )
        item = pb.PublishRequest(namespace="default", stream="a", event=event)
        try:
            client.Publish(
                item, metadata=[("authorization", "Bearer " + token)], timeout=10
            )
        except grpc.RpcError as exc:
            assert exc.code() == grpc.StatusCode.RESOURCE_EXHAUSTED, exc.code()
            assert exc.details() == "stream_quota", exc.details()
        else:
            raise AssertionError("oversized gRPC publish accepted")
    print("gRPC stream quota returned RESOURCE_EXHAUSTED")


def check(profile, *, use_grpc):
    with disposable() as root:
        admin = secrets.token_hex(32)
        policy = {
            "force_sync": True,
            "streams": {"default/a": 4096},
            "namespaces": {"default": 32768},
        }
        broker = Broker(
            root,
            CHASKI_VERSION=profile,
            CHASKI_STORAGE_LIMITS=json.dumps(policy),
            CHASKI_STREAM_ADMIN_TOKEN=admin,
            CHASKI_MASTER_KEK_B64=kek(),
            CHASKI_SEGMENT_WRITERS="2",
        )
        broker.refuses(
            "invalid storage thresholds", CHASKI_STORAGE_LIMITS='{"stop":75}'
        )
        grants = {}
        with broker.running():
            for name in ("a", "b"):
                status, stream = broker.call(
                    "POST",
                    "/admin/v1/streams",
                    {"name": name, "sync_on_publish": True, "schemaless": True},
                    admin,
                )
                assert status < 300, (status, stream)
                for role in ("producer", "consumer"):
                    status, grant = broker.call(
                        "POST",
                        f"/admin/v1/streams/default/{name}/access",
                        {
                            "stream_id": stream["stream_id"],
                            "role": role,
                            "principal": "test",
                            "group": "read" if role == "consumer" else "",
                            "ttl_seconds": 600,
                        },
                        admin,
                    )
                    assert status < 300, status
                    grants[name, role] = grant["token"]

        def publish(name, mid, size):
            return broker.call(
                "POST",
                f"/v1/namespaces/default/streams/{name}/events",
                {"id": mid, "type": "capacity.test", "payload": {"data": "a" * size}},
                grants[name, "producer"],
            )

        with broker.running():
            assert publish("a", "first", 1024)[0] == 202
            for name, size, reason in [
                ("a", 4096, "stream_quota"),
                ("b", 32768, "namespace_quota"),
            ]:
                status, body = publish(name, "rejected", size)
                assert status == 507 and body["error"] == reason, (status, body)
            if use_grpc:
                check_grpc(broker.env["CHASKI_GRPC_ADDR"], grants["a", "producer"])
            assert publish("b", "other", 100)[0] == 202
            assert publish("a", "last", 100)[0] == 202
        with broker.running():
            status, body = broker.call(
                "GET",
                "/v1/namespaces/default/streams/a/events",
                token=grants["a", "consumer"],
            )
            assert status == 200 and [event["id"] for event in body["events"]] == [
                "first",
                "last",
            ], status
            assert publish("a", "too-large", 3000)[0] == 507
        print(
            profile,
            "storage quotas, persisted grants, restart and writer recovery passed",
        )


def check_concurrent_quota(profile):
    """Match receipts to retained records across a restart under concurrent load."""
    limit = 32768
    with disposable() as root:
        broker = Broker(
            root,
            CHASKI_VERSION=profile,
            CHASKI_STORAGE_LIMITS=json.dumps(
                {"force_sync": True, "streams": {"default/tasks": limit}}
            ),
            CHASKI_SEGMENT_WRITERS="2",
        )
        url = "/v1/namespaces/default/streams/tasks/events"

        def send(number):
            return broker.call(
                "POST",
                url,
                {"type": "test", "id": str(number), "payload": {"v": "x" * 1024}},
            )

        with broker.running():
            status, _ = broker.call(
                "POST",
                "/admin/v1/streams",
                {"name": "tasks", "schemaless": True, "sync_on_publish": True},
            )
            assert status == 201, status
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(send, range(64)))
            assert {status for status, _ in results} == {202, 507}
            accepted = {str(i) for i, (code, _) in enumerate(results) if code == 202}
            for code, body in results:
                if code == 507:
                    assert body["error"] == "stream_quota", body
        with broker.running():
            status, body = broker.call("GET", url + "?limit=100")
            assert status == 200, status
            rows = body["events"]
            assert (
                len(rows) == len(accepted) and {row["id"] for row in rows} == accepted
            )
            used = sum(
                file.stat().st_size
                for file in (root / "data/streams/default/tasks").rglob("*.seg")
            )
            assert 0 < used <= limit, used
            print(
                profile,
                len(accepted),
                "of 64 accepted,",
                used,
                "bytes, exact receipt set after restart",
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--grpc", action="store_true", help="Require generated Python gRPC bindings"
    )
    options = parser.parse_args()
    for version in ("default", "lightweight"):
        check(version, use_grpc=options.grpc)
        check_concurrent_quota(version)
