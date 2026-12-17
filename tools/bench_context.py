"""Disposable, local HTTP round trips with synthetic data. Experimental encoding only."""

import base64
import hashlib
import json
import math
import os
import random
import tempfile
import time
from pathlib import Path

import zstandard as zstd
from check_sealed import HTTP, addr, run, vault_roles

N = int(os.getenv("CHASKI_BENCH_N", "30"))
LIMIT = 1024 * 1024
compressor = zstd.ZstdCompressor(level=1)
decoder = zstd.ZstdDecompressor()


def payload(kind, size):
    rng = random.Random(71)
    if kind == "binary":
        return {"blob": base64.b64encode(rng.randbytes(size * 3 // 4)).decode()}
    if kind == "tools":
        return {
            "calls": [
                {
                    "tool": "search_orders",
                    "score": rng.random(),
                    "order": rng.randint(1, 1000000),
                }
                for _ in range(size // 70)
            ]
        }
    sentence = "The agent must validate the invoice before issuing a refund. "
    return {
        "role": "system",
        "context": (sentence * (size // len(sentence) + 1))[:size],
    }


def pack(raw):
    return {
        "codec": "zstd",
        "size": len(raw),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "data": base64.b64encode(compressor.compress(raw)).decode(),
    }


def unpack(value):
    frame = base64.b64decode(value["data"], validate=True)
    if (
        not 0 < value["size"] <= LIMIT
        or zstd.frame_content_size(frame) != value["size"]
    ):
        raise ValueError("size mismatch")
    raw = decoder.decompress(frame, max_output_size=LIMIT, allow_extra_data=False)
    if hashlib.sha256(raw).hexdigest() != value["sha256"]:
        raise ValueError("digest mismatch")
    return json.loads(raw)


def measure(url, sid, recipient, reader, original, zipped, sealed):
    payloads = []
    for i in range(N + 3):
        event = dict(original, request=i)
        start = time.perf_counter_ns()
        inner = pack(json.dumps(event).encode()) if zipped else event
        packed = time.perf_counter_ns()
        body = (
            recipient.seal(sid, inner)
            if sealed
            else {"type": "test.context", "payload": inner}
        )
        encoded = json.dumps(body).encode()
        sent = time.perf_counter_ns()
        pub = HTTP.post(
            url, data=encoded, headers={"Content-Type": "application/json"}, timeout=15
        )
        pub.raise_for_status()
        seq = pub.json()["sequence"]
        published = time.perf_counter_ns()
        response = HTTP.get(url, params={"from_sequence": seq, "limit": 1}, timeout=15)
        response.raise_for_status()
        result = response.json()
        data = (result if isinstance(result, list) else result["events"])[0]
        received = time.perf_counter_ns()
        inner = reader.open(sid, data) if sealed else data["payload"]
        opened = time.perf_counter_ns()
        decoded = unpack(inner) if zipped else inner
        end = time.perf_counter_ns()
        if event != decoded:
            raise ValueError("round trip mismatch")
        if i >= 3:
            payloads.append(
                [
                    len(encoded),
                    packed - start,
                    sent - packed,
                    published - sent,
                    received - published,
                    opened - received,
                    end - opened,
                    end - start,
                ]
            )

    def percentile(values, q):
        return sorted(values)[math.ceil(q * N) - 1]

    cols = list(zip(*payloads))
    return [
        int(percentile(cols[0], 0.5)),
        *[round(percentile(col, 0.5) / 1e6, 3) for col in cols[1:]],
        round(percentile(cols[-1], 0.95) / 1e6, 3),
        round(max(cols[-1]) / 1e6, 3),
    ]


def main():
    if not 1 <= N <= 1000:
        raise ValueError("CHASKI_BENCH_N must be between 1 and 1000")
    binary = Path(
        os.environ.get("CHASKI_BIN", "target/release/chaski-server")
    ).resolve()
    http = addr()
    base = "http://" + http
    with (
        tempfile.TemporaryDirectory() as path,
        vault_roles(path) as (writer, reader, _),
        run(
            [binary],
            {
                "CHASKI_VERSION": "lightweight",
                "CHASKI_HTTP_ADDR": http,
                "CHASKI_GRPC_ADDR": addr(),
                "CHASKI_DATA_DIR": path,
            },
            path,
            base + "/healthz",
        ),
    ):
        recipient = writer.recipient()
        print(
            "kind,nominal_bytes,zstd,sealed,wire_bytes,pack_ms,encode_ms,post_ms,get_ms,open_ms,unpack_ms,total_p50_ms,total_p95_ms,max_ms",
            flush=True,
        )
        for kind, size in [
            ("prompt", 256),
            ("tools", 16384),
            ("prompt", 262144),
            ("binary", 262144),
            ("prompt", 786432),
        ]:
            event = payload(kind, size)
            for zipped, sealed in [
                (False, False),
                (True, False),
                (False, True),
                (True, True),
            ]:
                name = f"bench-{kind}-{size}-{int(zipped)}-{int(sealed)}"
                response = HTTP.post(
                    base + "/admin/v1/streams",
                    json={"name": name, "schemaless": True, "encrypted": sealed},
                    timeout=10,
                )
                response.raise_for_status()
                url = base + "/v1/namespaces/default/streams/" + name + "/events"
                row = measure(
                    url,
                    response.json()["stream_id"],
                    recipient,
                    reader,
                    event,
                    zipped,
                    sealed,
                )
                print(kind, size, int(zipped), int(sealed), *row, sep=",", flush=True)


if __name__ == "__main__":
    main()
