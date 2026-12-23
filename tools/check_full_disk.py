"""Fill a small private volume, then check writes, recovery and restarts on the same volume.

Runs in its own mount namespace (Linux, unprivileged where user namespaces are allowed), so the
volume disappears with the process. The container check covers the published image instead.

Usage: CHASKI_BIN=target/debug/chaski-server python3 tools/check_full_disk.py
"""

import os
import subprocess
import sys
from contextlib import contextmanager

from check_closed_broker import Broker, disposable

EVENTS = "/v1/namespaces/default/streams/orders/events"


def fill(path):
    """Leave no free block. Returns the filler to delete."""
    filler = path / "filler"
    with open(filler, "wb", buffering=0) as f:
        for size in (65536, 4096, 1):
            try:
                while True:
                    f.write(b"\0" * size)
            except OSError:
                pass
    assert os.statvfs(path).f_bavail == 0
    return filler


@contextmanager
def small_volume():
    with disposable() as root:
        data = root / "data"
        data.mkdir()
        subprocess.run(["mount", "-t", "tmpfs", "-o", "size=24m", "chaski", data], check=True)
        try:
            yield root, data
        finally:
            subprocess.run(["umount", data], check=True)


def check(profile):
    with small_volume() as (root, data):
        broker = Broker(root, CHASKI_VERSION=profile)
        stored = []

        def publish(name, size=20):
            body = {"id": name, "type": "t", "payload": {"blob": name[0] * size}}
            status = broker.call("POST", EVENTS, body)[0]
            if status == 202 and name not in stored:
                stored.append(name)
            return status

        def history():
            status, body = broker.call("GET", EVENTS + "?limit=1000")
            assert status == 200, body
            ids = [e["id"] for e in body["events"]]
            assert ids == stored, (ids, stored)

        # The lightweight profile has no webhooks.
        extensions = profile == "default"

        def webhook(name):
            return broker.call("POST", "/admin/v1/webhooks", {
                "id": name, "target_url": "https://example.com/hook", "source_stream": "orders",
            })[0]

        def webhooks():
            return set() if not extensions else {w["id"] for w in broker.call("GET", "/admin/v1/webhooks")[1]["webhooks"]}

        with broker.running():
            stream = {"name": "orders", "schemaless": True, "sync_on_publish": True}
            assert broker.call("POST", "/admin/v1/streams", stream)[0] == 201
            assert publish("a-before") == 202
            assert not extensions or webhook("before") == 201
            filler = fill(data)
            refused = [publish(f"b-full-{n}", 40000) for n in range(3)]
            assert all(s >= 500 for s in refused), refused
            accepted = {"before"} if extensions else set()
            accepted |= {f"full-{n}" for n in range(3) if webhook(f"full-{n}") == 201}
            assert webhooks() == accepted, "a refused webhook is listed"
            history()

            filler.unlink()
            assert publish("b-full-0", 40000) == 202, "retry after space returned"
            assert publish("c-after") == 202
            history()
            broker.process.kill()

        with broker.running():
            history()
            assert webhooks() == accepted, "webhooks changed across the restart"
            filler = fill(data)
            publish("d-full", 40000)
            broker.process.kill()

        # The volume is still full: the broker must either serve its history or refuse to start.
        try:
            with broker.running():
                history()
                print(f"{profile}: starts on a full volume")
        except AssertionError as error:
            print(f"{profile}: refuses to start on a full volume: {str(error)[-300:]}")
        filler.unlink()
        with broker.running():
            history()
            assert publish("e-last") == 202
            history()
    print(f"{profile}: full-disk recovery passed")


if __name__ == "__main__":
    if os.geteuid() != 0:
        os.execvp("unshare", ["unshare", "-rm", sys.executable, *sys.argv])
    subprocess.run(["mount", "--make-rprivate", "/"], check=True)
    for version in ("default", "lightweight"):
        check(version)
