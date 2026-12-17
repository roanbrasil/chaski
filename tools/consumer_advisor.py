"""Read-only local stream diagnostics. No third-party packages required."""

import argparse
import http.client
import json
import time
from urllib.parse import quote


def request(port, path, body=None, timeout=10):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(
            "GET" if body is None else "POST",
            path,
            None if body is None else json.dumps(body),
            {"Content-Type": "application/json"},
        )
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        return json.loads(response.read(4_194_304))
    finally:
        conn.close()


def sample(port, path, group):
    groups = request(port, path + "/consumers")["groups"]
    selected = next((g for g in groups if g["group"] == group), None)
    if selected is None:
        raise ValueError("Unknown consumer group")
    return (time.monotonic(), selected, request(port, path)["total_bytes"])


def analyze(before, after, horizon, capacity):
    start, first, old_bytes = before
    end, last, new_bytes = after
    elapsed = end - start
    rows = {}
    for key, lag in last["lag_by_partition"].items():
        old = first["lag_by_partition"].get(key)
        if old is None or any(
            last[field].get(key, 0) < first[field].get(key, 0)
            for field in ("committed_offsets", "end_offsets")
        ):
            rows[key] = {"lag": lag, "trend": "insufficient_history"}
            continue
        rate = (lag - old) / elapsed
        rows[key] = {
            "lag": lag,
            "offsets_per_second": round(rate, 3),
            "projected_lag": max(0, round(lag + rate * horizon)),
        }
    growth = (new_bytes - old_bytes) / elapsed
    return {
        "partitions": rows,
        "pending": last["in_flight_count"],
        "projection_seconds": horizon,
        "stream_bytes": new_bytes,
        "seconds_to_stream_budget": (
            None
            if capacity is None
            else 0
            if new_bytes >= capacity
            else round((capacity - new_bytes) / growth)
            if growth > 0
            else None
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stream")
    parser.add_argument("group")
    parser.add_argument("--namespace", default="default")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--seconds", type=float, default=10)
    parser.add_argument("--horizon", type=int, default=300)
    parser.add_argument("--budget-bytes", type=int)
    parser.add_argument("--model")
    parser.add_argument("--model-port", type=int, default=11434)
    args = parser.parse_args()
    if args.seconds <= 0 or args.horizon <= 0 or (args.budget_bytes or 1) < 0:
        parser.error("Use positive windows and budgets")
    path = "/admin/v1/streams/" + "/".join(
        quote(part, safe="") for part in [args.namespace, args.stream]
    )
    first = sample(args.port, path, args.group)
    time.sleep(args.seconds)
    result = analyze(
        first, sample(args.port, path, args.group), args.horizon, args.budget_bytes
    )
    if args.model:
        try:
            response = request(
                args.model_port,
                "/v1/chat/completions",
                {
                    "model": args.model,
                    "max_tokens": 200,
                    "temperature": 0,
                    "messages": [
                        {
                            "role": "system",
                            "content": "Summarize lag and capacity in two sentences. "
                            "Projections are linear estimates. Suggest one read-only check. "
                            "Do not infer a root cause or suggest changing offsets.",
                        },
                        {"role": "user", "content": json.dumps(result)},
                    ],
                },
                timeout=60,
            )
            result["model_advice"] = response["choices"][0]["message"]["content"]
        except (
            OSError,
            ValueError,
            KeyError,
            IndexError,
            TypeError,
            http.client.HTTPException,
        ):
            result["model_advice"] = None
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
