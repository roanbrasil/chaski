"""Compare numbers of writer lanes on independent streams, on one or more disks.

Every trial starts a disposable broker (CHASKI_BIN), publishes at a fixed rate, kills the broker,
and checks every accepted event and the audit chain after the restart. The order alternates
(1, 4, 4, 1 for `--lanes 1 4`), so a slow change of the host does not favor one side.

`call` is the time of the request alone. `lag` is how late the client sent it. If `lag` is not
small, the client was the limit, and the trial says nothing about the broker. `busy` is the share
of time in which tasks of the whole host waited for the CPU or the disk.
"""

import argparse
import csv
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from check_write_slo import score


def pressure():
    """Microseconds in which some task waited, since boot."""
    found = []
    for kind in ("cpu", "io"):
        line = Path(f"/proc/pressure/{kind}").read_text().splitlines()[0]
        found.append(int(line.rsplit("total=", 1)[1]))
    return found


def trial(disk, lanes, args, output):
    before, start = pressure(), time.monotonic()
    done = subprocess.run(
        [
            sys.executable,
            Path(__file__).with_name("trace_write_slo.py"),
            *("--writers", str(lanes)),
            *("--streams", str(args.streams)),
            *("--rate", str(args.rate)),
            *("--count", str(args.rate * args.seconds)),
            *("--clients", str(args.clients)),
            *("--audit", args.audit),
            "--kill-after-publish",
            "--verify-audit",
            output,
        ],
        env={**os.environ, "TMPDIR": str(disk)},
        capture_output=True,
        text=True,
        timeout=600,
    )
    if done.returncode:
        raise SystemExit(done.stdout + done.stderr)
    elapsed = (time.monotonic() - start) * 1e6
    busy = [(b - a) / elapsed for a, b in zip(before, pressure())]
    with output.open(newline="") as f:
        result = score(csv.DictReader(f), args.rate * args.seconds, 100, 0.999)
    print(
        f"{disk}  lanes {lanes}  accepted {result['accepted']}/{result['offered']}"
        f"  call p99 {result['p99_accepted_call_ms']:7.1f} ms"
        f"  with lag p99 {result['p99_accepted_ms']:7.1f} max {result['max_accepted_ms']:7.1f}"
        f"  lag p99 {result['p99_dispatch_lag_ms']:6.1f}"
        f"  busy cpu {busy[0]:4.0%} io {busy[1]:4.0%}"
        f"  | {'; '.join(done.stdout.split(chr(10))).strip('; ')}",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disks", type=Path, nargs="+", required=True, help="a directory on each")
    parser.add_argument("--lanes", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--rate", type=int, default=400, help="events per second")
    parser.add_argument("--streams", type=int, default=16)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--clients", type=int, default=32)
    parser.add_argument("--audit", choices=["required", "background"], default="background")
    args = parser.parse_args()
    if not Path(os.environ.get("CHASKI_BIN", "")).is_file():
        parser.error("Set CHASKI_BIN to a release executable")
    with tempfile.TemporaryDirectory() as traces:
        for disk in args.disks:
            for index, lanes in enumerate(args.lanes + args.lanes[::-1]):
                output = Path(traces) / f"{disk.name}-{index}.csv"
                trial(disk.resolve(strict=True), lanes, args, output)
                output.unlink()
