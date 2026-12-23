"""Compare Kafka flush policies on one disposable, loopback-only Docker broker."""

import argparse
import csv
import json
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from check_write_slo import score
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=300).strip()


def ready(container, client):
    for _ in range(60):
        if docker("inspect", "-f", "{{.State.Running}}", container) != "true":
            raise RuntimeError(docker("logs", "--tail", "10", container))
        try:
            if client.list_topics(timeout=1).brokers:
                return
        except KafkaException:
            time.sleep(0.25)
    raise TimeoutError("Kafka readiness")


def measure(producer, name, count, rate, payload_bytes, clients):
    rows = []
    payload = b"x" * payload_bytes

    def send(i, due):
        def delivered(error, message):
            elapsed = (time.monotonic_ns() - due) / 1e6
            if error:
                raise RuntimeError(str(error))
            # Reuse Chaski's trace format. Kafka offsets start at zero.
            rows.append((i, 202, message.offset() + 1, elapsed, lag))

        lag = (time.monotonic_ns() - due) / 1e6
        producer.produce(
            name, value=payload, key=str(i).encode(), on_delivery=delivered
        )

    start = time.monotonic_ns()
    for i in range(count):
        due = start + i * 1_000_000_000 // rate
        while (left := due - time.monotonic_ns()) > 0:
            producer.poll(min(left / 1e9, 0.001))
        # Match the HTTP worker ceiling without dropping scheduled arrivals.
        while clients and i - len(rows) >= clients:
            producer.poll(0.001)
        send(i, due)
        producer.poll(0)
    if producer.flush(30) or len(rows) != count:
        raise RuntimeError("incomplete delivery reports")
    return rows


def verify(config, name, rows, payload_bytes):
    client = Consumer(
        {
            **config,
            "group.id": "drill",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    tp = TopicPartition(name, 0, 0)
    try:
        client.assign([tp])
        if client.get_watermark_offsets(tp, timeout=20) != (0, len(rows)):
            raise RuntimeError("unexpected offsets after restart")
        for i, _, seq, *_ in sorted(rows, key=lambda r: r[2]):
            message = client.poll(15)
            if (
                message is None
                or message.error()
                or (message.offset(), message.key(), message.value())
                != (seq - 1, str(i).encode(), b"x" * payload_bytes)
            ):
                raise RuntimeError(f"replay mismatch in {name} at {seq - 1}")
    finally:
        client.close()


def run(args, root):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    addr = f"127.0.0.1:{port}"
    config = {"bootstrap.servers": addr, "log_level": 0}
    env = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://localhost:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://{addr}",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_LOG_DIRS": "/trial",
        "KAFKA_HEAP_OPTS": "-Xms512m -Xmx512m",
    }
    flags = [item for k, v in env.items() for item in ("-e", f"{k}={v}")]
    container = docker(
        "create",
        "--pull=never",
        "-p",
        f"{addr}:9092",
        "--mount",
        f"type=bind,src={root},dst=/trial",
        *flags,
        args.image,
    )
    try:
        docker("start", container)
        admin = AdminClient(config)
        ready(container, admin)
        trials = {
            "warm": {},
            "a1": {},
            "b1": {"flush.messages": "1"},
            "b2": {"flush.messages": "1"},
            "a2": {},
        }
        for f in admin.create_topics(
            [NewTopic(n, 1, 1, config=c) for n, c in trials.items()]
        ).values():
            f.result(20)
        producer = Producer(
            {**config, "acks": "all", "enable.idempotence": True, "linger.ms": 0}
        )
        data = {}
        for name in trials:
            resource = ConfigResource(ResourceType.TOPIC, name)
            flush = (
                admin.describe_configs([resource])[resource]
                .result(15)["flush.messages"]
                .value
            )
            if (name.startswith("b")) != (flush == "1"):
                raise RuntimeError("unexpected flush policy")
            print(name, flush, flush=True)
            producer.list_topics(name, timeout=15)
            rows = measure(
                producer,
                name,
                120 if name == "warm" else args.count,
                args.rate,
                args.payload,
                args.clients,
            )
            if name != "warm":
                data[name] = (flush, rows)
        docker("kill", container)
        docker("wait", container)
        docker("start", container)
        ready(container, AdminClient(config))
        for name, (flush, rows) in data.items():
            verify(config, name, rows, args.payload)
            path = args.output / f"{name}.csv"
            with path.open("x", newline="") as f:
                w = csv.writer(f)
                w.writerow(
                    ["arrival", "status", "sequence", "total_ms", "dispatch_lag_ms"]
                )
                w.writerows(rows)
            with path.open() as f:
                print(
                    json.dumps(
                        {
                            "trial": name,
                            "flush.messages": flush,
                            **score(csv.DictReader(f), args.count, 100, 0.999),
                        }
                    )
                )
    finally:
        docker("rm", "-fv", container)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--ssd", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--count", type=int, default=1800)
    parser.add_argument("--rate", type=int, default=120)
    parser.add_argument(
        "--clients",
        type=int,
        default=0,
        help="Maximum outstanding records, zero for original unbounded run",
    )
    parser.add_argument("--payload", type=int, default=1024)
    args = parser.parse_args()
    if not (
        0 <= args.clients <= 128
        and 1 <= args.payload <= 512 * 1024
        and args.payload * args.count <= 512 * 1024**2
    ):
        parser.error(
            "Expected 0..128 clients, 1..524288 bytes and at most 512 MiB per trial"
        )
    if not (1 <= args.count <= 100000 and 1 <= args.rate <= 10000):
        parser.error("count must be 1..100000 and rate 1..10000")
    args.output.mkdir()
    with tempfile.TemporaryDirectory(dir=args.ssd.resolve()) as directory:
        run(args, directory)
