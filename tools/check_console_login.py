"""Check the console sign-in and live events in a headless browser, on a disposable broker.

Usage: CHASKI_BIN=target/debug/chaski-server python3 tools/check_console_login.py [screenshot-dir]
"""

import os
import secrets
import sys

from check_closed_broker import Broker, disposable
from playwright.sync_api import expect, sync_playwright


def check(shots):
    admin = secrets.token_hex(32)
    with disposable() as root, Broker(root, CHASKI_STREAM_ADMIN_TOKEN=admin).running() as broker:
        broker.call("POST", "/admin/v1/streams", {"name": "orders", "schemaless": True}, admin)
        operator = broker.call("POST", "/admin/v1/auth/keys", {
            "subject": "admin:operator", "kind": "admin", "namespaces": ["*"], "roles": ["admin"],
        }, admin)[1]["token"]
        origin = f"http://127.0.0.1:{broker.http}"
        with sync_playwright() as p:
            # CHROMIUM_BIN replaces the browser that Playwright downloads.
            browser = p.chromium.launch(executable_path=os.environ.get("CHROMIUM_BIN"))
            page = browser.new_page(viewport={"width": 1280, "height": 800})
            page.set_default_timeout(10000)
            leaked = []
            page.on("request", lambda r: leaked.append(r.url) if operator in r.url else None)
            page.goto(origin + "/ui")
            field = page.get_by_label("Administrator token or API key")
            field.wait_for()
            if shots:
                page.screenshot(path=f"{shots}/sign-in.png")
            field.fill("chk_ak_wrong")
            page.get_by_role("button", name="Sign in").click()
            page.get_by_role("alert").get_by_text("invalid").wait_for()
            field.fill(operator)
            page.get_by_role("button", name="Sign in").click()
            page.get_by_role("button", name="Sign out").wait_for()
            page.locator(".status-pill").get_by_text("Broker Online").wait_for()

            page.get_by_text("orders", exact=True).first.click()
            page.wait_for_timeout(1500)
            status, body = broker.call(
                "POST", "/v1/namespaces/default/streams/orders/events",
                {"type": "order.live", "partition_key": "p", "payload": {"n": 1}}, operator,
            )
            assert status == 202, body
            page.get_by_text("order.live").first.wait_for()
            if shots:
                page.screenshot(path=f"{shots}/signed-in.png")

            page.reload()
            page.locator(".status-pill").get_by_text("Broker Online").wait_for()
            page.get_by_role("button", name="Sign out").click()
            expect(field).to_be_visible()
            assert page.evaluate("Object.values(sessionStorage).concat(Object.values(localStorage))") == []
            assert not leaked, "the credential appeared in a URL"
            browser.close()
    print("console sign-in and live events passed")


if __name__ == "__main__":
    check(sys.argv[1] if len(sys.argv) > 1 else None)
