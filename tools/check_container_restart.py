"""Check an already pulled Chaski image with isolated ports and disposable volumes."""

import argparse
import base64
import json
import os
import secrets
import subprocess
import time
import urllib.error
import urllib.request
import uuid


def docker(*args, env=None):
    return subprocess.check_output(
        ["docker", *args], text=True, timeout=45, env=env
    ).strip()


def exercise_full_disk(container, api):
    """Fill only a verified, bounded tmpfs and check recovery with the original event ID."""
    root = "/var/lib/chaski"
    filler = root + "/check-fill"
    kind, blocks = docker("exec", container, "stat", "-f", "-c", "%T %b", root).split()
    if kind != "tmpfs" or int(blocks) > 16384:
        raise RuntimeError("Expected a bounded disposable tmpfs")
    path = "/v1/namespaces/default/streams/canary/events"
    first = {
        "id": str(uuid.uuid4()),
        "source": "agent://canary",
        "type": "test",
        "payload": {"ok": True},
    }
    api(path, first)
    event = dict(
        first, id=str(uuid.uuid4()), payload={"blob": secrets.token_hex(32768)}
    )
    try:
        fill = subprocess.run(
            [
                "docker",
                "exec",
                container,
                "dd",
                "if=/dev/zero",
                "of=" + filler,
                "bs=4096",
                "count=16385",
            ],
            check=False,
            capture_output=True,
            timeout=30,
        )
        if (
            fill.returncode != 1
            or docker("exec", container, "stat", "-f", "-c", "%a", root) != "0"
        ):
            raise RuntimeError("Could not verify full volume")
        try:
            api(path, event)
        except urllib.error.HTTPError as exc:
            if exc.code != 507 or exc.headers.get("Retry-After") != "5":
                raise
            print("Full volume refused publish with HTTP", exc.code, flush=True)
        else:
            raise RuntimeError("Unexpected successful publish on exhausted storage")
    finally:
        docker("exec", container, "rm", "-f", filler)
    if api(path, event)["sequence"] != 2:
        raise RuntimeError("Rejected append consumed a sequence")
    try:
        rows = api(path)["events"]
    except urllib.error.HTTPError as exc:
        detail = json.load(exc).get("error", "")
        raise RuntimeError(
            f"History failed after retry HTTP {exc.code}: {detail[:240]}"
        ) from exc
    if [(r["id"], r["payload"]) for r in rows] != [
        (r["id"], r["payload"]) for r in (first, event)
    ]:
        raise RuntimeError("Missing, corrupt or duplicate canary after recovery")
    print("Recovered both events after restoring space", flush=True)


def check(image, profile, full_disk=False):
    admin = secrets.token_hex(32)
    env = dict(
        os.environ,
        CHASKI_STREAM_ADMIN_TOKEN=admin,
        CHASKI_MASTER_KEK_B64=base64.b64encode(secrets.token_bytes(32)).decode(),
    )
    mount = (
        ["--tmpfs", "/var/lib/chaski:rw,noexec,nosuid,size=64m,uid=10001"]
        if full_disk
        else []
    )
    container = docker(
        "create",
        "--pull=never",
        "--cap-drop=ALL",
        "-e",
        "CHASKI_DATA_DIR=/var/lib/chaski",
        "-e",
        "CHASKI_HTTP_ADDR=0.0.0.0:8080",
        "-p",
        "127.0.0.1::8080",
        "-e",
        "CHASKI_STREAM_ADMIN_TOKEN",
        "-e",
        "CHASKI_MASTER_KEK_B64",
        "-e",
        "CHASKI_VERSION=" + profile,
        *mount,
        image,
        env=env,
    )
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        event_id = str(uuid.uuid4())
        events = "/v1/namespaces/default/streams/canary/events"

        grants = {}

        def api(route, data=None, authenticated=True):
            body = json.dumps(data).encode() if data is not None else None
            request = urllib.request.Request(
                base + route, body, headers={"Content-Type": "application/json"}
            )
            if authenticated:
                token = admin
                if route == events:
                    token = grants["producer" if data is not None else "consumer"]
                request.add_header("Authorization", "Bearer " + token)
            with opener.open(request, timeout=3) as response:
                return json.load(response)

        for phase in ["full-disk"] if full_disk else ["write", "recover"]:
            docker("start", container)
            print(profile, phase, flush=True)
            base = "http://" + docker("port", container, "8080/tcp")
            deadline = time.monotonic() + 30
            while True:
                try:
                    if api("/readyz")["status"] == "ok":
                        break
                except OSError:
                    pass
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"{profile} {phase}: readiness timeout")
                time.sleep(0.2)
            if api("/healthz", authenticated=False)["status"] != "ok":
                raise RuntimeError("Health check failed")
            try:
                api("/admin/v1/overview", authenticated=False)
            except urllib.error.HTTPError as error:
                if error.code != 401:
                    raise
            else:
                raise RuntimeError("Anonymous administration unexpectedly allowed")
            if api("/admin/v1/overview")["profile"] != profile:
                raise RuntimeError("Unexpected profile")
            if phase != "recover":
                stream = api(
                    "/admin/v1/streams",
                    {
                        "name": "canary",
                        "namespace": "default",
                        "schemaless": True,
                        "sync_on_publish": True,
                    },
                )
                for role in ("producer", "consumer"):
                    grants[role] = api(
                        "/admin/v1/streams/default/canary/access",
                        {
                            "stream_id": stream["stream_id"],
                            "role": role,
                            "principal": "canary",
                            "group": "canary" if role == "consumer" else "",
                            "ttl_seconds": 600,
                        },
                    )["token"]
            if full_disk:
                exercise_full_disk(container, api)
                return
            if phase == "write":
                api(
                    events,
                    {
                        "id": event_id,
                        "source": "agent://canary",
                        "type": "canary.created",
                        "payload": {"ok": True},
                    },
                )
                docker("kill", container)
                docker("wait", container)
            else:
                rows = api(events)["events"]
                if [(e["id"], e["payload"]) for e in rows] != [
                    (event_id, {"ok": True})
                ]:
                    raise RuntimeError(
                        f"{profile}: expected one matching persisted event"
                    )
                print(f"{profile}: readiness and recovery passed", flush=True)
    finally:
        docker("rm", "-fv", container)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="Local Chaski image, preferably pinned by digest")
    parser.add_argument(
        "--full-disk",
        action="store_true",
        help="Exercise ENOSPC in a separate bounded tmpfs instead of restart",
    )
    args = parser.parse_args()
    failures = []
    for version in ["default", "lightweight"]:
        try:
            check(args.image, version, args.full_disk)
        except (
            OSError,
            RuntimeError,
            subprocess.SubprocessError,
            ValueError,
            KeyError,
        ) as exc:
            failures.append(f"{version}: {exc}")
    if failures:
        raise SystemExit("\n".join(failures))
