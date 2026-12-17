"""Sequential JetStream, Redis Streams and Chaski comparison on disposable loopback ports."""

import asyncio
import math
import os
import time
from uuid import uuid4

import broker_pb2 as pb
import broker_pb2_grpc as rpc
import grpc
import nats
import redis.asyncio as redis
from nats.js.api import ConsumerConfig


async def chaski(name):
    conn = grpc.aio.insecure_channel("127.0.0.1:39861")
    opts = {"namespace": "default", "stream": name}
    cfg = pb.StreamConfig(
        namespace="default",
        name=name,
        partitions=1,
        schemaless=True,
        fsync_policy=pb.FSYNC_POLICY_ALWAYS,
    )
    await rpc.AdminServiceStub(conn).CreateStream(
        pb.CreateStreamRequest(config=cfg), timeout=5
    )
    stub = rpc.BrokerServiceStub(conn)
    sub = stub.Subscribe(
        pb.SubscribeRequest(
            **opts,
            consumer_group="workers",
            start_position=pb.START_POSITION_EARLIEST,
            max_in_flight=1,
        )
    )

    async def send(data):
        await stub.Publish(
            pb.PublishRequest(
                **opts, event=pb.CloudEventEnvelope(payload=data, event_type="test")
            )
        )

    async def receive():
        item = await sub.read()

        async def ack():
            result = await stub.Ack(
                pb.AckRequest(
                    **opts, consumer_group="workers", delivery_id=item.delivery_id
                )
            )
            assert result.acknowledged

        return item.event.payload, ack

    return send, receive, conn.close


async def jetstream(name):
    conn = await nats.connect("nats://127.0.0.1:39862", allow_reconnect=False)
    js = conn.jetstream()
    await js.add_stream(name=name, subjects=[name], storage="file", num_replicas=1)
    sub = await js.pull_subscribe(
        name, durable="workers", config=ConsumerConfig(max_ack_pending=1)
    )

    async def send(data):
        await js.publish(name, data)

    async def receive():
        item = (await sub.fetch(1, timeout=5))[0]

        async def ack():
            await item.ack_sync()

        return item.data, ack

    return send, receive, conn.close


async def streams(name):
    conn = redis.Redis(host="127.0.0.1", port=39863)
    await conn.xgroup_create(name, "workers", id="0", mkstream=True)

    async def send(data):
        await conn.xadd(name, {"data": data})

    async def receive():
        item = (await conn.xreadgroup("workers", "one", {name: ">"}, count=1))[0][1][0]

        async def ack():
            assert await conn.xack(name, "workers", item[0]) == 1

        return item[1][b"data"], ack

    return send, receive, conn.aclose


async def bench(adapter, n, size):
    send, receive, close = await adapter("b" + uuid4().hex)
    times = []
    try:
        for i in range(n + 50):
            body = i.to_bytes(8, "big") + bytes(size - 8)
            start = time.perf_counter_ns()
            await send(body)
            published = time.perf_counter_ns()
            data, ack = await receive()
            received = time.perf_counter_ns()
            if body != data:
                raise ValueError("unexpected payload or order")
            await ack()
            end = time.perf_counter_ns()
            if i >= 50:
                times.append(
                    (published - start, received - start, end - received, end - start)
                )
        print(
            adapter.__name__,
            size,
            n,
            "cycles/s",
            round(n * 1e9 / sum(row[3] for row in times), 2),
        )
        for key, col in zip(
            ("publish", "receive", "ack", "cycle"), zip(*times), strict=True
        ):
            print(
                key,
                *(
                    round(sorted(col)[math.ceil(q * n) - 1] / 1e6, 3)
                    for q in (0.50, 0.95, 0.99, 1)
                ),
                flush=True,
            )
    finally:
        await close()


async def main():
    for size in (1024, 262144):
        for adapter in (chaski, jetstream, streams):
            await asyncio.wait_for(
                bench(adapter, int(os.getenv("CHASKI_BENCH_N", "300")), size),
                timeout=180,
            )


if __name__ == "__main__":
    asyncio.run(main())
