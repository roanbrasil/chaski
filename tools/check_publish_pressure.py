"""Manual contention probe. Run against a disposable server with CHASKI_BIN set."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from time import perf_counter, sleep
from urllib.request import urlopen

from bench_semantic import broker
from chaski import ChaskiClient, ChaskiError

with broker(Path(os.environ["CHASKI_BIN"]), "off", publish_limit=1) as conn:
    c = ChaskiClient(f"http://{conn.host}:{conn.port}")
    c._request(
        "POST",
        "/admin/v1/streams",
        {
            "namespace": "default",
            "name": "pressure",
            "schemaless": True,
            "sync_on_publish": True,
        },
    )
    gate = Barrier(24)

    def write(i):
        gate.wait(timeout=10)
        try:
            c.publish("pressure", "test", {"i": i}, event_id=str(i))
            return True
        except ChaskiError as e:
            assert e.status == 429, e.status
            return False

    with ThreadPoolExecutor(24) as pool:
        results = list(pool.map(write, range(24)))
    assert 0 < sum(results) < 24
    assert len(c.read_events("pressure")) == sum(results)
    for i, ok in enumerate(results):
        if not ok:
            assert not c.publish("pressure", "test", {"i": i}, event_id=str(i))[
                "deduplicated"
            ]
    assert len(c.read_events("pressure")) == 24
    print(sum(results), "accepted", results.count(False), "429, 24 after retry")

# Manual closed-loop comparison. Count attempts and backoff in user-visible latency.

trials = [(None, None, None), (5, None, None)]
if os.getenv("CHASKI_QUEUE_TRIAL"):
    trials += [(None, 500, 0), (None, 500, 100), (None, None, 100)]
cases = [
    (os.getenv("CHASKI_BENCH_WRITERS", ""), *trial) for trial in trials + trials[::-1]
]
if os.getenv("CHASKI_WRITER_TRIAL"):
    cases = [(n, None, None, None) for n in ("", "2", "2", "")]
for writers, target, queue, linger in cases:
    os.environ["CHASKI_BENCH_WRITERS"] = writers
    with broker(
        Path(os.environ["CHASKI_BIN"]),
        "off",
        publish_limit=16,
        target_ms=target,
        queue_us=queue,
        linger_us=linger,
    ) as conn:
        c = ChaskiClient(f"http://{conn.host}:{conn.port}")
        c._request(
            "POST",
            "/admin/v1/streams",
            {
                "namespace": "default",
                "name": "bench",
                "schemaless": True,
                "sync_on_publish": True,
            },
        )

        def send(i, c=c):
            start = perf_counter()
            for retry in range(200):
                try:
                    receipt = c.publish(
                        "bench", "test", {"s": "x" * 1024}, event_id=f"msg-{i}"
                    )
                    return (perf_counter() - start) * 1000, retry, receipt["sequence"]
                except ChaskiError as error:
                    if error.status != 429:
                        raise
                    sleep(min(0.001 * (2**retry), 0.05))
            raise TimeoutError(i)

        with ThreadPoolExecutor(16) as pool:
            start = perf_counter()
            values = list(pool.map(send, range(1000)))
            elapsed = perf_counter() - start
        assert sorted(v[2] for v in values) == list(range(1, 1001))
        latencies = sorted(v[0] for v in values)
        with urlopen(c.base_url + "/metrics", timeout=5) as res:
            counters = [
                s
                for s in res.read().decode().splitlines()
                if s.startswith(
                    (
                        "chaski_publish_limit ",
                        'chaski_storage_duration_microseconds_count{stage="commit"}',
                        'chaski_storage_duration_microseconds_count{stage="queue"}',
                    )
                )
            ]
        print(
            (int(writers or 0), target, queue, linger),
            round(1000 / elapsed),
            sum(v[1] for v in values),
            *(round(latencies[i], 2) for i in [949, 989, 999]),
            counters,
            flush=True,
        )
