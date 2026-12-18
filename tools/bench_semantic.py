"""Compare cached and uncached subscription previews on a disposable broker."""

import argparse
import contextlib
import http.client
import json
import math
import os
import socket
import subprocess
import tempfile
import time
from pathlib import Path


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextlib.contextmanager
def broker(binary, mode):
    with tempfile.TemporaryDirectory() as data:
        address = port()
        grpc = port()
        while grpc == address:
            grpc = port()
        config = {
            "CHASKI_HTTP_ADDR": f"127.0.0.1:{address}",
            "CHASKI_GRPC_ADDR": f"127.0.0.1:{grpc}",
            "CHASKI_DATA_DIR": data,
            "CHASKI_SEMANTIC_CACHE": mode,
        }
        proc = subprocess.Popen(
            [str(binary)], cwd=data, env=config, stdout=subprocess.DEVNULL
        )
        conn = http.client.HTTPConnection("127.0.0.1", address, timeout=10)
        try:
            for _ in range(200):
                if proc.poll() is not None:
                    raise RuntimeError("server exited")
                try:
                    conn.request("GET", "/healthz")
                    response = conn.getresponse()
                    response.read()
                    if response.status == 200:
                        break
                except OSError:
                    conn.close()
                time.sleep(0.05)
            else:
                raise RuntimeError("server readiness timeout")
            yield conn
        finally:
            conn.close()
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def post(conn, route, data):
    payload = json.dumps(data).encode()
    start = time.perf_counter_ns()
    conn.request("POST", route, payload, {"Content-Type": "application/json"})
    response = conn.getresponse()
    body = response.read()
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if not 200 <= response.status < 300:
        raise RuntimeError((route, response.status, body[:200]))
    return json.loads(body), elapsed


def check_toggle(conn, mode):
    def ask(text):
        request = {
            "model": "chaski-echo",
            "messages": [{"role": "user", "content": text}],
            "temperature": 0.3,
        }
        return post(conn, "/ai/v1/chat/completions", request)[0]["id"]

    first = ask("Explain Chaski event broker architecture")
    second = ask("Explain Chaski event broker architecture!")
    if (first == second) != (mode == "on"):
        raise RuntimeError("unexpected semantic cache behavior")


def run(conn, count, size):
    agents = "/admin/v1/agents"
    intent = "hotel coordinates changed"
    subscriptions = []
    for i in range(size):
        agent = f"geo-{i:03}"
        post(
            conn,
            agents,
            {"agent_id": agent, "namespace": "demo", "heartbeat_ttl_ms": 600000},
        )
        subscriptions.append(
            {
                "agent_id": agent,
                "interest": intent,
                "min_similarity": 0.8,
                "requires": {"province": "QC" if i % 2 == 0 else "ON"},
            }
        )
    request = {
        "namespace": "demo",
        "stream_id": "poi",
        "intent": intent,
        "attributes": {"province": "QC"},
        "subscriptions": subscriptions,
    }
    expected = [
        s["agent_id"] for s in subscriptions if s["requires"]["province"] == "QC"
    ]
    samples = {False: [], True: []}
    for i in range(count + 10):
        request["contract_version"] = str(i)
        for hit in (False, True):
            result, elapsed = post(conn, agents + "/subscriptions/preview", request)
            if result != {"dry_run": True, "candidates": expected, "cache_hit": hit}:
                raise RuntimeError("preview diverged from expected matches")
            if i >= 10:
                samples[hit].append(elapsed)
    for hit, values in samples.items():
        values.sort()
        q = [round(values[math.ceil(p * count) - 1], 3) for p in (0.5, 0.95, 0.99, 1)]
        print(size, count, hit, *q, sep=",")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary",
        type=Path,
        default=Path(os.getenv("CHASKI_BIN", "target/debug/chaski-server")),
    )
    parser.add_argument("--count", type=int, default=100)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    binary = args.binary.resolve(strict=True)
    with broker(binary, "off") as connection:
        check_toggle(connection, "off")
    print("subscriptions,n,hit,p50_ms,p95_ms,p99_ms,max_ms")
    with broker(binary, "on") as connection:
        check_toggle(connection, "on")
        for size in (10, 100):
            run(connection, args.count, size)
