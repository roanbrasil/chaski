"""Exercise the read-only console through a disposable local Caddy mTLS proxy."""

import base64
import http.client
import os
import secrets
import shutil
import ssl
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

from bench_semantic import port

CONFIG = Path(__file__).resolve().parents[1] / "deploy/caddy/Caddyfile"


def check(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, capture_output=True, check=True)

    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
    openssl(
        "req",
        "-new",
        "-x509",
        *key,
        "-days",
        "1",
        "-subj",
        "/CN=Local fixture CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-keyout",
        "ca.key",
        "-out",
        "operators.crt",
    )
    for name, usage in [("server", "serverAuth"), ("operator", "clientAuth")]:
        openssl(
            "req",
            "-new",
            *key,
            "-subj",
            "/CN=" + name,
            "-keyout",
            name + ".key",
            "-out",
            name + ".csr",
        )
        (root / "ext").write_text(
            "basicConstraints=CA:FALSE\nextendedKeyUsage="
            + usage
            + "\nsubjectAltName=DNS:localhost\n"
        )
        openssl(
            "x509",
            "-req",
            "-in",
            name + ".csr",
            "-CA",
            "operators.crt",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            "ext",
            "-out",
            name + ".crt",
        )
    ports = set()
    while len(ports) < 3:
        ports.add(port())
    http_port, grpc_port, proxy = ports
    token = secrets.token_hex(32)
    secret = {"CHASKI_STREAM_ADMIN_TOKEN": token}
    broker = {
        **secret,
        "CHASKI_MASTER_KEK_B64": base64.b64encode(secrets.token_bytes(32)).decode(),
        "CHASKI_SECURITY_PROFILE": "restricted",
        "CHASKI_HTTP_ADDR": f"127.0.0.1:{http_port}",
        "CHASKI_GRPC_ADDR": f"127.0.0.1:{grpc_port}",
        "CHASKI_DATA_DIR": str(root / "data"),
    }
    gateway = {
        **secret,
        "HOME": str(root),
        "CONSOLE_PORT": str(proxy),
        "BROKER_PORT": str(http_port),
        "CERT_DIR": str(root),
    }
    context = ssl.create_default_context(cafile=str(root / "operators.crt"))
    client = ssl.create_default_context(cafile=str(root / "operators.crt"))
    client.load_cert_chain(root / "operator.crt", root / "operator.key")

    def request(ctx, method, path):
        conn = http.client.HTTPSConnection("localhost", proxy, timeout=4, context=ctx)
        try:
            conn.request(method, path)
            resp = conn.getresponse()
            data = resp.read()
            assert token.encode() not in data
            return resp.status, data
        finally:
            conn.close()

    with ExitStack() as stack:
        log = stack.enter_context(tempfile.TemporaryFile())
        for args, env in [
            ([Path(os.environ["CHASKI_BIN"]).resolve()], broker),
            (
                [
                    shutil.which(os.environ.get("CADDY", "caddy")),
                    "run",
                    "--config",
                    CONFIG,
                ],
                gateway,
            ),
        ]:
            proc = stack.enter_context(
                subprocess.Popen(args, env=env, cwd=root, stdout=log, stderr=log)
            )
            stack.callback(proc.kill)
        for _ in range(600):
            if proc.poll() is not None:
                log.seek(0)
                raise RuntimeError(
                    log.read().decode().replace(token, "[redacted]")[-500:]
                )
            try:
                if request(client, "GET", "/readyz")[0] == 200:
                    break
            except ConnectionRefusedError:
                pass
            time.sleep(0.05)
        else:
            log.seek(0)
            raise TimeoutError("broker and proxy readiness")
        try:
            request(context, "GET", "/ui")
        except (ssl.SSLError, http.client.RemoteDisconnected, ConnectionResetError):
            pass
        else:
            raise AssertionError("operator certificate required")
        status, body = request(client, "GET", "/ui")
        assert status == 200 and b"<html" in body
        assert request(client, "GET", "/admin/v1/streams")[0] == 200
        assert request(client, "POST", "/admin/v1/streams")[0] == 403
        assert request(client, "GET", "/admin/v1/auth/keys")[0] == 403
        if os.getenv("CHROMIUM_BIN"):
            from playwright.sync_api import sync_playwright

            origin = f"https://localhost:{proxy}"
            with sync_playwright() as pw:
                browser = pw.chromium.launch(executable_path=os.environ["CHROMIUM_BIN"])
                ctx = browser.new_context(
                    ignore_https_errors=True,
                    client_certificates=[
                        {
                            "origin": origin,
                            "certPath": str(root / "operator.crt"),
                            "keyPath": str(root / "operator.key"),
                        }
                    ],
                )
                page = ctx.new_page()
                page.set_default_timeout(12000)
                page.goto(origin + "/ui")
                page.locator(".status-pill").get_by_text("Broker Online").wait_for()
                assert token not in page.content()
                assert token not in str(ctx.storage_state())
                ctx.close()
                browser.close()
            print("Browser showed Broker Online with operator certificate")
        print(
            "Verified mutual TLS, console HTML, stream listing and read-only boundaries"
        )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
