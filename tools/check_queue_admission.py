"""Compare a fixed publish limit with one that follows the queue delay of the writers.

Runs a disposable broker (CHASKI_BIN) through normal load, overload and recovery, and checks that
every confirmed event is stored exactly once. Takes about a minute.
"""

import argparse
import http.client
import json
import os
import random
import re
import statistics
import threading
import time
from pathlib import Path

from bench_semantic import broker

# Many streams, so both writer lanes get about the same work in every run.
STREAMS = 32


class Phase:
    def __init__(self):
        self.lock = threading.Lock()
        self.calls, self.totals, self.refused, self.hints = [], [], 0, []


def write(address, phase, name, stream, stop):
    conn = http.client.HTTPConnection(*address, timeout=30)
    calls, totals, hints, n = [], [], [], 0
    path = f"/v1/namespaces/default/streams/s{stream % STREAMS}/events"
    while time.perf_counter() < stop:
        event = {"id": f"{name}-{n}", "type": "test", "payload": {"text": "x" * 1024}}
        n += 1
        first, attempt = time.perf_counter(), 0
        while True:
            start = time.perf_counter()
            conn.request("POST", path, json.dumps(event), {"content-type": "application/json"})
            answer = conn.getresponse()
            body = json.loads(answer.read())
            if answer.status != 429:
                break
            assert int(answer.headers["retry-after"]) * 1000 >= body["retry_after_ms"] >= 50
            hints.append(body["retry_after_ms"])
            wait = body["retry_after_ms"] * 2 ** min(attempt, 5) * random.uniform(0.5, 1.5)
            time.sleep(min(wait, 5000) / 1000)
            attempt += 1
        assert answer.status in (200, 201, 202), (answer.status, body)
        end = time.perf_counter()
        calls.append(end - start)
        totals.append(end - first)
    with phase.lock:
        phase.calls += calls
        phase.totals += totals
        phase.refused += len(hints)
        phase.hints += hints


def metrics(address):
    conn = http.client.HTTPConnection(*address, timeout=30)
    conn.request("GET", "/metrics")
    text = conn.getresponse().read().decode()

    def total(name):
        return sum(float(v) for v in re.findall(rf"^{name}(?:{{[^}}]*}})? (\S+)$", text, re.M))

    lane = "chaski_writer_lane_wait_microseconds"
    assert f'{lane}_count{{lane="0"}}' in text
    assert total("chaski_writer_lane_waiting") >= 0
    return total(f"{lane}_sum"), total(f"{lane}_count"), total("chaski_publish_limit")


def quantile(values, q):
    return statistics.quantiles(values, n=1000)[int(q * 1000) - 1] * 1000


def trial(label, seconds, limit, **options):
    with broker(Path(os.environ["CHASKI_BIN"]), "off", publish_limit=limit, **options) as conn:
        address = (conn.host, conn.port)
        for s in range(STREAMS):
            config = {"namespace": "default", "name": f"s{s}", "schemaless": True, "sync_on_publish": True}
            conn.request("POST", "/admin/v1/streams", json.dumps(config), {"content-type": "application/json"})
            answer = conn.getresponse()
            assert answer.status < 300, answer.read()
            answer.read()
        confirmed = 0
        for name, writers in (("normal", 4), ("overload", args.overload), ("recovery", 4)):
            phase, before = Phase(), metrics(address)
            stop = time.perf_counter() + seconds
            threads = [
                threading.Thread(target=write, args=(address, phase, f"{name}{i}-", i, stop))
                for i in range(writers)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            after = metrics(address)
            assert phase.totals, f"no event confirmed during {name}"
            confirmed += len(phase.totals)
            lane_ms = (after[0] - before[0]) / max(after[1] - before[1], 1) / 1000
            print(
                f"{label:8} {name:9} {len(phase.totals) / seconds:8.0f}/s  refused {phase.refused:6}"
                f"  call p50 {quantile(phase.calls, 0.5):6.1f} p99 {quantile(phase.calls, 0.99):6.1f}"
                f"  with retries p99 {quantile(phase.totals, 0.99):7.1f} max {max(phase.totals) * 1000:7.1f}"
                f"  lane wait {lane_ms:5.1f} ms  hint {max(phase.hints, default=0):4} ms  limit {after[2]:.0f}",
                flush=True,
            )
        conn.request("GET", "/admin/v1/streams")
        streams = json.loads(conn.getresponse().read())
        streams = streams.get("streams", streams) if isinstance(streams, dict) else streams
        stored = sum(s["total_messages"] for s in streams if s["name"].startswith("s"))
        assert stored == confirmed, (stored, confirmed)


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--seconds", type=float, default=4, help="length of each phase")
parser.add_argument("--limit", type=int, default=16, help="CHASKI_MAX_INFLIGHT_PUBLISH")
parser.add_argument("--overload", type=int, default=64, help="writers during overload")
parser.add_argument("--target-us", type=int, default=5000, help="CHASKI_QUEUE_TARGET_US")
args = parser.parse_args()
for adaptive in (False, True, True, False):
    options = {"queue_us": args.target_us} if adaptive else {}
    trial("queue" if adaptive else "fixed", args.seconds, args.limit, **options)
