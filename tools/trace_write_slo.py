"""Generate a fixed-rate producer trace on a private, disposable Chaski instance."""

import argparse
import csv
import secrets
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from check_closed_broker import BIN, Broker, disposable, kek
from check_offline_restore import EVENTS, grant


def run(args, output):
    admin = secrets.token_hex(32)
    with (
        disposable() as root,
        tempfile.TemporaryDirectory(dir=args.metadata_parent) as metadata,
    ):
        volumes = {}
        if args.metadata_parent:
            volumes["CHASKI_METADATA_DIR"] = metadata
            (root / "data").mkdir()
        broker = Broker(
            root,
            **volumes,
            CHASKI_VERSION=args.profile,
            CHASKI_COMMIT_LINGER_US=str(args.linger_us),
            CHASKI_STREAM_ADMIN_TOKEN=admin,
            CHASKI_MASTER_KEK_B64=kek(),
            **(
                {"CHASKI_SECURITY_PROFILE": "restricted"}
                if args.audit == "required"
                else {"CHASKI_AUDIT_DURABILITY": "background"}
            ),
            **({"CHASKI_SEGMENT_WRITERS": str(args.writers)} if args.writers else {}),
        )
        if args.metadata_parent:
            subprocess.run(
                [BIN, "--init-split-storage"],
                env=broker.env,
                cwd=root,
                check=True,
                timeout=30,
            )
        with broker.running(), ThreadPoolExecutor(max_workers=args.clients) as pool:
            streams = []
            for idx in range(args.streams):
                name = "orders" if idx == 0 else f"orders-{idx}"
                status, stream = broker.call(
                    "POST",
                    "/admin/v1/streams",
                    {
                        "name": name,
                        "schemaless": True,
                        "sync_on_publish": args.sync == "always",
                    },
                    admin,
                )
                assert status == 201, status
                assert stream["sync_on_publish"] == (args.sync == "always")
                producer = grant(broker, stream["stream_id"], "producer", admin, name)
                streams.append(
                    (
                        name,
                        stream["stream_id"],
                        producer,
                        EVENTS.replace("/orders/", f"/{name}/"),
                    )
                )
            data = "x" * args.payload
            writer = csv.writer(output)
            writer.writerow(
                ["arrival", "status", "sequence", "total_ms", "dispatch_lag_ms"]
                + (["stream"] if args.streams > 1 else [])
            )

            def publish(i, due):
                _, _, producer, path = streams[i % args.streams]
                started = time.monotonic_ns()
                try:
                    status, body = broker.call(
                        "POST",
                        path,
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
                name = streams[row[0] % args.streams][0]
                writer.writerow((*row, name) if args.streams > 1 else row)
                arrival, status, sequence = row[:3]
                if status == 202:
                    assert (name, sequence) not in expected, sequence
                    expected[name, sequence] = f"sample-{arrival}"
            if args.metrics:
                status, metrics = broker.call("GET", "/metrics", token=admin)
                if status != 200 or not isinstance(metrics, bytes):
                    raise RuntimeError(f"metrics unavailable ({status})")
                with args.metrics.open("x") as out:
                    for line in metrics.decode().splitlines():
                        if line.startswith(
                            (
                                "chaski_storage_duration_microseconds_",
                                "chaski_http_publish_duration_microseconds_",
                                "chaski_security_audit_",
                                "chaski_commit_changes_total ",
                            )
                        ):
                            print(line, file=out)
            if args.kill_after_publish:
                broker.process.kill()
                broker.process.wait(timeout=20)
        if not expected:
            raise RuntimeError("no accepted writes to reconcile")
        with broker.running():
            matched = len(expected)
            for name, stream_id, _, path in streams:
                consumer = grant(broker, stream_id, "consumer", admin, name)
                page = min(100, 4194304 // args.payload)
                cursor = 1
                while True:
                    status, body = broker.call(
                        "GET",
                        f"{path}?from_sequence={cursor}&limit={page}",
                        token=consumer,
                    )
                    assert status == 200, status
                    if not body["events"]:
                        break
                    # HTTP history is timestamp-ordered. Concurrent commits can invert two timestamps.
                    for event in sorted(
                        body["events"], key=lambda item: item["sequence"]
                    ):
                        assert (event["partition"], event["sequence"]) == (0, cursor)
                        assert event["id"] == expected.pop((name, cursor), None), cursor
                        assert event["payload"] == {"data": data}, cursor
                        cursor += 1
            assert not expected, len(expected)
            if args.verify_audit:
                status, report = broker.call(
                    "GET", "/admin/v1/auth/audit/verify", token=admin
                )
                if (
                    status != 200
                    or not report["valid"]
                    # A killed process loses background entries still in memory.
                    or args.audit == "required"
                    and report["entries_checked"] < matched
                ):
                    raise RuntimeError(
                        "incomplete or invalid audit chain after restart"
                    )
                print("audit entries checked", report["entries_checked"])
            print(args.profile, matched, "receipts matched after restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--metadata-parent",
        type=Path,
        help="Parent for a separate disposable metadata directory",
    )
    parser.add_argument(
        "--metrics", type=Path, help="Write storage histograms before restart"
    )
    parser.add_argument(
        "--profile", choices=["default", "lightweight"], default="default"
    )
    parser.add_argument(
        "--rate", type=int, default=120, help="Scheduled requests per second"
    )
    parser.add_argument("--streams", type=int, default=1, choices=range(1, 33))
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
    parser.add_argument(
        "--linger-us",
        type=int,
        default=0,
        help="Maximum adaptive group commit wait in microseconds (0..1000)",
    )
    parser.add_argument(
        "--sync",
        choices=["always", "interval"],
        default="always",
        help="Interval may acknowledge before device sync. Diagnostic use only.",
    )
    parser.add_argument(
        "--audit",
        choices=["required", "background"],
        default="required",
        help="Required runs the restricted profile. Background runs the default settings.",
    )
    parser.add_argument(
        "--kill-after-publish",
        action="store_true",
        help="Kill the disposable broker after collecting responses, before replay.",
    )
    parser.add_argument(
        "--verify-audit",
        action="store_true",
        help="Check the stored chain after restart on the default profile",
    )
    args = parser.parse_args()
    if args.verify_audit and args.profile != "default":
        parser.error("--verify-audit requires the default profile")
    if not 0 <= args.linger_us <= 1000:
        parser.error("--linger-us must be between 0 and 1000")
    if args.metrics and args.profile == "lightweight":
        parser.error(
            "lightweight has no /metrics endpoint. Omit --metrics to collect client timings."
        )
    if args.metrics and (
        args.metrics.exists() or args.metrics.resolve() == args.output.resolve()
    ):
        parser.error("Choose a new metrics path distinct from the output CSV")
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
