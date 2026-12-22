"""Check an already pulled Chaski image with isolated ports and disposable volumes."""

import argparse
import json
import subprocess
import time
import urllib.request
import uuid


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=45).strip()


def check(image, profile):
    container = docker(
        "create", "--pull=never", "--cap-drop=ALL",
        "-e", "CHASKI_DATA_DIR=/var/lib/chaski", "-e", "CHASKI_HTTP_ADDR=0.0.0.0:8080",
        "-p", "127.0.0.1::8080", "-e", "CHASKI_ALLOW_INSECURE_LISTEN=true", "-e", "CHASKI_VERSION=" + profile, image,
    )
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        event_id = str(uuid.uuid4())
        events = "/v1/namespaces/default/streams/canary/events"

        def api(route, data=None):
            body = json.dumps(data).encode() if data is not None else None
            request = urllib.request.Request(
                base + route, body, headers={"Content-Type": "application/json"}
            )
            with opener.open(request, timeout=3) as response:
                return json.load(response)

        for phase in ["write", "recover"]:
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
            if api("/admin/v1/overview")["profile"] != profile:
                raise RuntimeError("Unexpected profile")
            if phase == "write":
                api("/admin/v1/streams", {"name": "canary", "sync_on_publish": True})
                api(events, {"id": event_id, "source": "agent://canary",
                             "type": "canary.created", "payload": {"ok": True}})
                docker("kill", container)
                docker("wait", container)
            else:
                rows = api(events)["events"]
                if [(e["id"], e["payload"]) for e in rows] != [(event_id, {"ok": True})]:
                    raise RuntimeError(f"{profile}: expected one matching persisted event")
                print(f"{profile}: readiness and recovery passed", flush=True)
    finally:
        docker("rm", "-fv", container)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="Local Chaski image, preferably pinned by digest")
    args = parser.parse_args()
    for version in ["default", "lightweight"]:
        check(args.image, version)
