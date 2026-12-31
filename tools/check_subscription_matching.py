"""Count false and missed recipients of semantic subscriptions on labelled examples.

Runs a disposable broker (CHASKI_BIN) in preview mode, so nothing is delivered. The examples are
few and synthetic. Replace them with your own (--cases) before you choose a threshold.
"""

import argparse
import json
import math
import os
from pathlib import Path

from bench_semantic import broker, post

# event, interest, whether the subscriber wants the event, group
CASES = [
    ("payment was approved for order 1001", "payment was approved for order", True, "same"),
    ("the payment for the order was approved", "payment was approved for order", True, "reordered"),
    ("hotel coordinates have changed", "hotel coordinates changed", True, "reworded"),
    ("coordenadas do hotel mudaram", "mudaram as coordenadas do hotel", True, "reordered"),
    ("the hotel is closed for good", "hotel permanently closed", True, "paraphrase"),
    ("payment was never approved for order", "payment was approved for order", False, "negation"),
    ("hotel isn't permanently closed", "hotel is permanently closed", False, "negation"),
    ("hotel n\u00e3o fechado em Montreal", "hotel fechado em Montreal", False, "negation"),
    ("l'h\u00f4tel n'est pas ferm\u00e9 aujourd'hui", "l'h\u00f4tel est ferm\u00e9 aujourd'hui", False, "negation"),
    ("order 1002 shipped to customer", "order 1001 shipped to customer", False, "number"),
    ("gate 21 changed at the airport", "gate 12 changed at the airport", False, "number"),
    ("restaurant opened downtown", "hotel permanently closed", False, "unrelated"),
    ("hotel in Montreal has opened", "hotel in Montreal has closed", False, "antonym"),
    ("payment was refused for order", "payment was approved for order", False, "antonym"),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", type=Path, help="JSON list of [event, interest, wanted, group]")
    parser.add_argument("--repeat", type=int, default=50, help="uncached previews per example")
    args = parser.parse_args()
    cases = json.loads(args.cases.read_text()) if args.cases else CASES
    agents, times, broken = "/admin/v1/agents", [], []
    with broker(Path(os.environ["CHASKI_BIN"]), "off") as conn:
        post(conn, agents, {"namespace": "labels", "agent_id": "a", "heartbeat_ttl_ms": 600000})
        for threshold in (0.6, 0.7, 0.8, 0.9):
            false, missed = [], []
            for event, interest, wanted, group in cases:
                request = {
                    "namespace": "labels",
                    "stream_id": "s",
                    "contract_version": str(threshold),
                    "intent": event,
                    "attributes": {},
                    "subscriptions": [
                        {"agent_id": "a", "interest": interest, "min_similarity": threshold}
                    ],
                }
                found = bool(post(conn, agents + "/subscriptions/preview", request)[0]["candidates"])
                if found and not wanted:
                    false.append(group)
                elif wanted and not found:
                    missed.append(group)
            unwanted = sum(not case[2] for case in cases)
            print(
                f"threshold {threshold}: false {len(false)}/{unwanted} {sorted(set(false))}"
                f"  missed {len(missed)}/{len(cases) - unwanted} {sorted(set(missed))}"
            )
            broken += [group for group in false if group in ("negation", "number")]
        for n in range(args.repeat * len(cases)):
            event, interest, _, _ = cases[n % len(cases)]
            request = {
                "namespace": "labels",
                "stream_id": "s",
                "contract_version": f"run-{n}",
                "intent": event,
                "attributes": {},
                "subscriptions": [
                    {"agent_id": f"agent-{i}", "interest": interest, "min_similarity": 0.8}
                    for i in range(100)
                ],
            }
            result, elapsed = post(conn, agents + "/subscriptions/preview", request)
            assert not result["cache_hit"]
            times.append(elapsed)
    times.sort()
    middle, tail = (times[math.ceil(len(times) * q) - 1] for q in (0.5, 0.99))
    print(f"100 subscriptions, not cached: p50 {middle:.3f} p99 {tail:.3f} ms, {len(times)} requests")
    if broken:
        raise SystemExit(f"matched despite a negation or another number: {broken}")


if __name__ == "__main__":
    main()
