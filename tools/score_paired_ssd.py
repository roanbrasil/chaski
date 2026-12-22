"""Recompute the paired deadline gate from raw CSVs. Incomplete runs fail."""

import argparse
import csv
from pathlib import Path

from check_write_slo import score
from paired_ssd import CASES


def compare(chaski, kafka):
    if len(chaski) != 2 or len(kafka) != 2:
        raise ValueError("Each broker needs two repeats")
    if any(r["accepted"] != r["offered"] for r in chaski + kafka):
        return "incomplete"
    if not all(r["pass"] for r in chaski):
        return "deadline missed"
    if all(
        max(r[m] for r in chaski) < min(r[m] for r in kafka)
        for m in ("p99_accepted_ms", "p999_accepted_ms")
    ) and min(r["fraction"] for r in chaski) >= max(r["fraction"] for r in kafka):
        return "candidate"
    return "no clear lead"


def report(root, cases):
    print(
        "| Case | Policy | Chaski p99 ms | Kafka p99 ms | Chaski timely | Kafka timely | Chaski gate |"
    )
    print("|---|---|---:|---:|---:|---:|---|")
    passed = True
    for case in cases:
        _, rate, _, seconds = CASES[case]
        for prefix, policy in (("a", "background"), ("b", "forced")):
            pairs = []
            times = []
            timely = []
            for system in ("chaski", "kafka"):
                repeats = []
                for n in (1, 2):
                    with (root / case / system / f"{prefix}{n}.csv").open(
                        newline=""
                    ) as f:
                        repeats.append(
                            score(csv.DictReader(f), rate * seconds, 100, 0.999)
                        )
                pairs.append(repeats)
                times.append(
                    " / ".join(
                        "–"
                        if r["p99_accepted_ms"] is None
                        else f"{r['p99_accepted_ms']:.2f}"
                        for r in repeats
                    )
                )
                timely.append(
                    f"{sum(r['timely'] for r in repeats)}/{2 * rate * seconds}"
                )
            result = compare(*pairs)
            passed &= result == "candidate"
            print("| " + " | ".join([case, policy, *times, *timely, result]) + " |")
    return passed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("cases", nargs="+", choices=CASES)
    args = parser.parse_args()
    raise SystemExit(0 if report(args.root, args.cases) else 1)
