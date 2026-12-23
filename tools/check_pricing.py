"""Local AI pricing UI, accounting and restart smoke test."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

from check_schema_governance import HTTP, port
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
binary = Path(os.getenv("CHASKI_BIN", "target/debug/chaski-server")).resolve()


def check():
    import time

    with tempfile.TemporaryDirectory() as path:
        for restart in (False, True):
            addr = port()
            base = "http://" + addr
            env = {
                "CHASKI_DATA_DIR": path,
                "CHASKI_HTTP_ADDR": addr,
                "CHASKI_GRPC_ADDR": port(),
            }
            server = subprocess.Popen(
                [binary], env=env, cwd=path, stdout=subprocess.DEVNULL
            )
            try:
                for _ in range(150):
                    if server.poll() is not None:
                        raise RuntimeError("server exited")
                    try:
                        if HTTP.get(base + "/healthz", timeout=1).ok:
                            break
                    except OSError:
                        pass
                    time.sleep(0.1)
                else:
                    raise TimeoutError("broker")
                if restart:
                    rates = HTTP.get(base + "/admin/v1/ai/pricing", timeout=5).json()
                    assert rates["chaski-echo"] == {
                        "input_per_1m_usd_micros": 2500000,
                        "output_per_1m_usd_micros": 7500000,
                    }
                    break
                subprocess.run(
                    [
                        sys.executable,
                        ROOT / "examples/edaa-support-triage/run_triage_demo.py",
                    ],
                    env={**os.environ, "CHASKI_HTTP_URL": base},
                    check=True,
                )
                with sync_playwright() as p:
                    browser = p.chromium.launch(
                        executable_path=os.getenv("CHROMIUM_BIN")
                    )
                    page = browser.new_page()
                    page.set_default_timeout(6000)
                    page.goto(base + "/ui")
                    page.get_by_text("AI Gateway & Spend", exact=True).first.click()
                    page.get_by_label("Encoding · input").fill("2.5")
                    page.get_by_label("Decoding · output").fill("7.5")
                    page.get_by_text("Save chaski-echo", exact=True).click()
                    page.get_by_text("Saved for future requests.").wait_for()
                    page.get_by_label("Chat model").select_option("chaski-echo-alt")
                    assert page.get_by_label("Encoding · input").input_value() == "1"
                    page.get_by_label("Chat model").select_option("chaski-echo")
                    assert page.get_by_label("Decoding · output").input_value() == "7.5"
                    with page.expect_response("**/ai/v1/chat/completions") as call:
                        page.get_by_text("Send via /ai/v1/chat/completions").click()
                    usage = call.value.json()["usage"]
                    stats = HTTP.get(base + "/admin/v1/ai/stats", timeout=5).json()
                    assert (
                        stats["total_cost_usd_micros"]
                        == 38
                        + usage["prompt_tokens"] * 5 // 2
                        + usage["completion_tokens"] * 15 // 2
                    )
                    browser.close()
            finally:
                server.kill()
                server.wait()
    print("Pricing UI, accounting, model selection and restart passed")


if __name__ == "__main__":
    check()
