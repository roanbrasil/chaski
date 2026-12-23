"""Score scheduled publication attempts, including refused and failed requests."""

import argparse
import csv
import json
import math
from pathlib import Path


def score(rows, expected, deadline_ms, required):
    if (
        expected < 1
        or not 0 < required <= 1
        or not (math.isfinite(deadline_ms) and deadline_ms > 0)
    ):
        raise ValueError("invalid SLO parameters")
    arrivals = set()
    sequences = {}
    refused = 0
    on_time = set()
    times = []
    dispatch = []
    calls = []
    for row in rows:
        i, status, seq = (int(row[k]) for k in ("arrival", "status", "sequence"))
        elapsed = float(row["total_ms"])
        lag = float(row["dispatch_lag_ms"])
        if (
            i in arrivals
            or not 0 <= i < expected
            or not math.isfinite(elapsed)
            or not 0 <= lag <= elapsed
        ):
            raise ValueError("invalid arrival or timing")
        arrivals.add(i)
        dispatch.append(lag)
        if status == 202:
            stream = row.get("stream", "orders")
            if not stream:
                raise ValueError("missing stream")
            seen = sequences.setdefault(stream, set())
            if seq in seen or seq < 1:
                raise ValueError("invalid producer sequence")
            seen.add(seq)
            times.append(elapsed)
            calls.append(elapsed - lag)
            if elapsed <= deadline_ms:
                on_time.add(i)
        elif seq != 0:
            raise ValueError("failed request with success sequence")
        elif status == 429:
            refused += 1
    if len(arrivals) != expected or any(
        max(seen) != len(seen) for seen in sequences.values()
    ):
        raise ValueError("incomplete trace or gap in accepted sequences")

    timely = len(on_time)
    consecutive = longest = 0
    for i in range(expected):
        consecutive = 0 if i in on_time else consecutive + 1
        longest = max(longest, consecutive)

    for values in (times, dispatch, calls):
        values.sort()

    def percentile(values, per_mille=990):
        return values[(per_mille * len(values) - 1) // 1000] if values else None

    return {
        "offered": expected,
        "accepted": len(times),
        "refused": refused,
        "errors": expected - len(times) - refused,
        "timely": timely,
        "fraction": timely / expected,
        "deadline_ms": deadline_ms,
        "required": required,
        "p99_accepted_ms": percentile(times),
        "p999_accepted_ms": percentile(times, 999),
        "longest_miss_streak": longest,
        "max_accepted_ms": max(times, default=None),
        "p99_dispatch_lag_ms": percentile(dispatch),
        "p99_accepted_call_ms": percentile(calls),
        "pass": timely / expected >= required,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("traces", type=Path, nargs="+")
    parser.add_argument("--expected", type=int, required=True)
    parser.add_argument("--deadline-ms", type=float, required=True)
    parser.add_argument("--required", type=float, required=True)
    args = parser.parse_args()
    passed = True
    for path in args.traces:
        with path.open(newline="") as f:
            result = score(
                csv.DictReader(f), args.expected, args.deadline_ms, args.required
            )
        print(json.dumps({"trace": path.name, **result}))
        passed &= result["pass"]
    raise SystemExit(0 if passed else 1)
