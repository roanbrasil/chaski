"""Integration smoke test using a disposable local broker and Chromium."""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request as req
from pathlib import Path

from playwright.sync_api import sync_playwright


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(s.getsockname()[1])


bin = Path(os.environ.get("CHASKI_BIN", "target/debug/chaski-server")).resolve()
addr = port()
base = "http://" + addr


def api(route, data=None):
    r = req.Request(
        base + route,
        data=json.dumps(data).encode() if data else None,
        headers={"Content-Type": "application/json"},
    )
    with req.urlopen(r, timeout=5) as response:
        return json.load(response)


with tempfile.TemporaryDirectory(dir="/tmp") as d:
    proc = subprocess.Popen(
        [bin],
        cwd=d,
        env={
            "CHASKI_HTTP_ADDR": addr,
            "CHASKI_GRPC_ADDR": port(),
            "CHASKI_DATA_DIR": d,
        },
        stdout=subprocess.DEVNULL,
    )
    try:
        for _ in range(150):
            try:
                api("/admin/v1/streams")
                break
            except OSError:
                time.sleep(0.1)
        for name in ["billing", "expiring", "compacted"]:
            api(
                "/admin/v1/streams",
                {
                    "name": name,
                    "retention_max_age_ms": 1000 if name == "expiring" else 0,
                    "compaction_enabled": name == "compacted",
                },
            )
            for i in range(2):
                api(
                    "/v1/namespaces/default/streams/" + name + "/events",
                    {
                        "id": str(i),
                        "type": "order.accepted",
                        "source": "agent://sales",
                        "partition_key": "k",
                        "payload": {"i": i},
                    },
                )
        path = "/admin/v1/streams/default/billing/consumers"
        api(path, dict(group="workers", partition=0, **{"from": "earliest"}))
        assert api(path)["groups"][0]["lag_by_partition"] == {"0": 2}
        for model_port in (1, 11434) if os.getenv("CHASKI_TEST_MODEL") else (1,):
            args = [
                sys.executable,
                str(Path(__file__).with_name("consumer_advisor.py")),
                "billing",
                "workers",
                "--port",
                addr.split(":")[1],
                "--seconds",
                "0.2",
                "--model",
                os.getenv("CHASKI_TEST_MODEL", "offline"),
                "--model-port",
                str(model_port),
            ]
            result = json.loads(subprocess.check_output(args, timeout=75))
            assert result["partitions"]["0"]["projected_lag"] == 2
            assert bool(result["model_advice"]) == (model_port == 11434)
            print("Advisor verified", model_port, flush=True)
        with sync_playwright() as p:
            b = p.chromium.launch(executable_path=os.getenv("CHROMIUM_BIN"))
            page = b.new_page(viewport={"width": 1400, "height": 900})
            page.set_default_timeout(5000)
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)))
            page.goto(base + "/ui")
            page.get_by_text("Streams & Live Tail", exact=True).first.click()
            page.get_by_text("Consumer Groups (0)", exact=True).first.click()
            page.get_by_text("P0 · 2 behind", exact=True).wait_for()

            api(path, dict(group="workers", partition=0, **{"from": "latest"}))
            page.get_by_text("P0 · 0 behind", exact=True).wait_for(timeout=10000)
            assert not errors, errors
            print("Chromium: lag 2 -> 0", flush=True)
            b.close()
        for _ in range(70):
            totals = {s["name"]: s["total_messages"] for s in api("/admin/v1/streams")}
            if totals["expiring"] == 0 and totals["compacted"] == 1:
                break
            time.sleep(1)
        print(totals, flush=True)
        assert (
            totals["billing"] == 2
            and totals["expiring"] == 0
            and totals["compacted"] == 1
        )
    finally:
        proc.kill()
        proc.wait()
