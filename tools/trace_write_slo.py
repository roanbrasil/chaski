"""Generate a fixed-rate producer trace on a private, disposable Chaski instance."""

import argparse
import csv
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from check_closed_broker import Broker, disposable, kek
from check_offline_restore import EVENTS, grant


def run(args, output):
    admin = secrets.token_hex(32)
    with disposable() as root:
        broker = Broker(
            root,
            CHASKI_VERSION=args.profile,
            CHASKI_STREAM_ADMIN_TOKEN=admin,
            CHASKI_MASTER_KEK_B64=kek(),
            CHASKI_SECURITY_PROFILE="restricted",
            **({"CHASKI_SEGMENT_WRITERS": str(args.writers)} if args.writers else {}),
        )
        with broker.running(), ThreadPoolExecutor(max_workers=args.clients) as pool:
            status, stream = broker.call(
                "POST",
                "/admin/v1/streams",
                {"name": "orders", "schemaless": True, "sync_on_publish": True},
                admin,
            )
            assert status == 201, status
            producer = grant(broker, stream["stream_id"], "producer", admin)
            data = "x" * args.payload
            writer = csv.writer(output)
            writer.writerow(
                ["arrival", "status", "sequence", "total_ms", "dispatch_lag_ms"]
            )

            def publish(i, due):
                started = time.monotonic_ns()
                try:
                    status, body = broker.call(
                        "POST",
                        EVENTS,
                        {
                            "id": f"sample-{i}",
                            "type": "sample",
                            "payload": {"data": data},
                        },
                        producer,
                    )
                    sequence = body["sequence"] if status == 202 else 0
                except OSError:
                    status, sequence = 0, 0
                return (
                    i,
                    status,
                    sequence,
                    (time.monotonic_ns() - due) / 1e6,
                    (started - due) / 1e6,
                )

            start = time.monotonic_ns()
            pending = []
            for i in range(args.count):
                due = start + i * 1_000_000_000 // args.rate
                while (remaining := due - time.monotonic_ns()) > 0:
                    time.sleep(remaining / 1e9)
                pending.append(pool.submit(publish, i, due))
            expected = {}
            for result in pending:
                row = result.result()
                writer.writerow(row)
                arrival, status, sequence = row[:3]
                if status == 202:
                    assert sequence not in expected, sequence
                    expected[sequence] = f"sample-{arrival}"
        if not expected:
            raise RuntimeError("no accepted writes to reconcile")
        with broker.running():
            consumer = grant(broker, stream["stream_id"], "consumer", admin)
            page = min(100, 4194304 // args.payload)
            cursor = 1
            while True:
                status, body = broker.call(
                    "GET",
                    f"{EVENTS}?from_sequence={cursor}&limit={page}",
                    token=consumer,
                )
                assert status == 200, status
                if not body["events"]:
                    break
                # HTTP history is timestamp-ordered. Concurrent commits can invert two timestamps.
                for event in sorted(body["events"], key=lambda item: item["sequence"]):
                    assert (event["partition"], event["sequence"]) == (0, cursor)
                    assert event["id"] == expected.pop(cursor, None), cursor
                    assert event["payload"] == {"data": data}, cursor
                    cursor += 1
            assert not expected, len(expected)
            print(args.profile, cursor - 1, "receipts matched after restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--profile", choices=["default", "lightweight"], default="default"
    )
    parser.add_argument(
        "--rate", type=int, default=120, help="Scheduled requests per second"
    )
    parser.add_argument("--count", type=int, default=7200)
    parser.add_argument(
        "--writers",
        type=int,
        choices=range(1, 17),
        help="Optional segment writer lanes",
    )
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument(
        "--payload", type=int, default=1024, help="ASCII bytes before JSON encoding"
    )
    args = parser.parse_args()
    if not (
        0 < args.rate <= 100000
        and 0 < args.count <= 100000
        and 0 < args.clients <= 128
        and 0 < args.payload <= 1048576
    ):
        parser.error(
            "Expected rate and count 1..100000, clients 1..128 and payload 1..1048576"
        )
    if args.count / args.rate >= 540:
        parser.error(
            "Keep scheduled duration below nine minutes for the ten-minute grant"
        )
    if args.count * args.payload > 512 * 1024**2:
        parser.error("Keep total payload at or below 512 MiB per disposable run")
    with args.output.open("x", newline="") as output:
        run(args, output)
