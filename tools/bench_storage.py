"""Exercise FsyncAlways from publish to ACK on independent streams."""
import argparse
import math
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import grpc
import broker_pb2 as pb
import broker_pb2_grpc as rpc
from bench_semantic import broker, port


def measure(binary, workers, count, size, metadata_root, audit_acks):
    start = threading.Barrier(workers, timeout=60)
    address = port()

    def worker(index):
        with grpc.insecure_channel(f"127.0.0.1:{address}") as conn:
            opts = dict(namespace="default", stream=f"bench-{index}")
            config = pb.StreamConfig(namespace="default", name=opts["stream"],
                                     partitions=1, schemaless=True,
                                     fsync_policy=pb.FSYNC_POLICY_ALWAYS)
            rpc.AdminServiceStub(conn).CreateStream(pb.CreateStreamRequest(config=config), timeout=15)
            client = rpc.BrokerServiceStub(conn)
            sub = client.Subscribe(pb.SubscribeRequest(
                **opts, consumer_group="workers", start_position=pb.START_POSITION_EARLIEST,
                max_in_flight=1), timeout=300)
            samples = []
            prefix = os.urandom(size - 8)
            for i in range(count + 10):
                if i == 10:
                    start.wait()
                payload = prefix + i.to_bytes(8, "big")
                request = pb.PublishRequest(**opts, event=pb.CloudEventEnvelope(
                    payload=payload, event_type="test"))
                begin = time.perf_counter_ns()
                client.Publish(request, timeout=15)
                item = next(sub)
                if item.event.payload != payload:
                    raise RuntimeError("out of order or damaged payload")
                if not client.Ack(pb.AckRequest(**opts, consumer_group="workers",
                                                delivery_id=item.delivery_id), timeout=15).acknowledged:
                    raise RuntimeError("ACK rejected")
                if i >= 10:
                    samples.append((time.perf_counter_ns() - begin) / 1e6)
            return samples

    with broker(binary, "off", grpc_port=address, metadata_root=metadata_root, audit_acks=audit_acks) as http, ThreadPoolExecutor(workers) as pool:
        values = sorted(v for group in pool.map(worker, range(workers)) for v in group)
        http.request("GET", "/metrics")
        metrics = http.getresponse().read().decode()
        Path(f"{binary.name}-{size}-{workers}.prom").write_text(metrics)
        print(binary.name, workers, size, len(values),
              *(round(values[math.ceil(len(values)*p)-1], 3) for p in (.5, .95, .99, 1)),
              sep=",", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--count", type=int, default=150)
    parser.add_argument("--size", type=int, default=1024)
    parser.add_argument("--metadata-root", type=Path, help="Parent for disposable paired metadata directories")
    parser.add_argument("--audit-acks", action="store_true", help="Persist first consumer ACK receipts")
    args = parser.parse_args()
    if args.size < 8 or args.count < 1:
        parser.error("size must be >= 8 and count >= 1")
    print("binary,workers,bytes,n,p50_ms,p95_ms,p99_ms,max_ms")
    for concurrency in (1, 8, 32):
        measure(args.binary.resolve(), concurrency, args.count, args.size, args.metadata_root, args.audit_acks)
