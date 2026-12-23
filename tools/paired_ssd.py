"""Run paired standalone workloads. Each case requires a fresh output folder."""

import argparse
import csv
import json
import os
import subprocess
import sys
from pathlib import Path

from check_write_slo import score

IMAGE = "apache/kafka@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837"
# bytes, arrivals per second, maximum outstanding, seconds
CASES = {
    "serial": (1024, 60, 1, 5),
    "normal": (1024, 120, 16, 10),
    "busy": (1024, 480, 16, 10),
    "context": (65536, 120, 16, 5),
    "burst": (1024, 960, 64, 5),
}


def invoke(tool, *args):
    subprocess.run(
        [sys.executable, Path(__file__).with_name(tool), *map(str, args)],
        check=True,
        timeout=300,
    )


def run(root, ssd, case, first):
    payload, rate, clients, seconds = CASES[case]
    count = seconds * rate
    common = [
        "--rate",
        rate,
        "--count",
        count,
        "--clients",
        clients,
        "--payload",
        payload,
    ]
    folder = root / case
    folder.mkdir()
    for system in ["kafka", "chaski"] if first else ["chaski", "kafka"]:
        out = folder / system
        if system == "kafka":
            invoke(
                "trace_kafka_flush.py",
                "--image",
                IMAGE,
                "--ssd",
                ssd,
                "--output",
                out,
                *common,
            )
        else:
            out.mkdir()
            # a: both products at their default. b: both sync every message.
            # c: the restricted profile, which also syncs the audit entry. Kafka has no equivalent.
            for trial in ("a1", "b1", "b2", "a2", "c1"):
                invoke(
                    "trace_write_slo.py",
                    "--writers",
                    2,
                    "--sync",
                    "interval" if trial.startswith("a") else "always",
                    "--audit",
                    "required" if trial.startswith("c") else "background",
                    "--kill-after-publish",
                    "--verify-audit",
                    "--metrics",
                    out / f"{trial}.prom",
                    *common,
                    out / f"{trial}.csv",
                )
        for path in sorted(out.glob("*.csv")):
            with path.open() as f:
                result = score(csv.DictReader(f), count, 100, 0.999)
            with (root / "scores.jsonl").open("a") as f:
                print(
                    json.dumps(
                        dict(system=system, case=case, trial=path.stem, **result)
                    ),
                    file=f,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ssd", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("cases", choices=CASES, nargs="+")
    args = parser.parse_args()
    if not Path(os.environ.get("CHASKI_BIN", "")).is_file():
        parser.error("Set CHASKI_BIN to a release executable")
    args.output.mkdir()
    os.environ["TMPDIR"] = str(args.ssd.resolve(strict=True))
    for index, case in enumerate(args.cases):
        run(args.output, args.ssd.resolve(), case, index % 2 == 0)
