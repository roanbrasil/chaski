"""Probe a disposable follower on an SSH-accessible Docker host. Never contacts a running broker."""

import json
import secrets
import shlex
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from bench_semantic import port


def probe(host, image):
    with tempfile.TemporaryDirectory() as tmp:
        socket = str(Path(tmp) / "master")
        args = [
            "ssh",
            "-oBatchMode=yes",
            "-oConnectTimeout=10",
            "-oStrictHostKeyChecking=yes",
            "-S",
            socket,
        ]
        subprocess.run([*args, "-MfN", host], check=True)
        name = "chaski-recovery-" + secrets.token_hex(8)

        def remote(*cmd):
            return subprocess.check_output(
                [*args, host, shlex.join(cmd)], text=True, timeout=60
            ).strip()

        local = port()
        raft_secret = secrets.token_hex(32)

        def call(path, body=None):
            data = None if body is None else json.dumps(body).encode()
            with urllib.request.urlopen(
                urllib.request.Request(
                    f"http://127.0.0.1:{local}" + path,
                    data,
                    {"Content-Type": "application/json", "X-Chaski-Raft-Token": raft_secret},
                ),
                timeout=5,
            ) as r:
                return json.load(r)

        def status():
            for _ in range(80):
                try:
                    return call("/admin/v1/cluster/status")
                except OSError:
                    time.sleep(0.25)
            raise TimeoutError("no follower")

        try:
            remote(
                "docker",
                "create",
                "--pull=never",
                "--name",
                name,
                "-p",
                "127.0.0.1::8080",
                "-e",
                "CHASKI_HTTP_ADDR=0.0.0.0:8080",
                "-e",
                "CHASKI_DATA_DIR=/tmp/check",
                "-e",
                "CHASKI_ALLOW_INSECURE_LISTEN=true",
                "-e",
                "CHASKI_RAFT_SHARED_SECRET=" + raft_secret,
                # A node without peers would elect itself. Nobody answers at this address.
                "-e",
                "CHASKI_CLUSTER_PEERS=2=http://127.0.0.1:9",
                "-e",
                "CHASKI_CLUSTER_QUORUM=true",
                image,
            )
            if len(sys.argv) == 4:
                remote("docker", "cp", sys.argv[3], name + ":/usr/local/bin/chaski")

            def start():
                remote("docker", "start", name)
                target = int(remote("docker", "port", name, "8080/tcp").split(":")[-1])
                spec = f"127.0.0.1:{local}:127.0.0.1:{target}"
                subprocess.run([*args, "-O", "forward", "-L", spec, host], check=True)
                return spec

            spec = start()
            initial = status()
            assert initial["log_len"] == 0
            term = initial["current_term"] + 1
            # The leader of the term, "committed" by its majority.
            vote = {"leader_id": {"term": term, "voted_for": 2}, "committed": True}

            def log_id(i):
                return {"leader_id": term if i else 0, "index": i}

            for i in range(1, 33):
                entry = {
                    "index": i,
                    "term": term,
                    "command": {
                        "AppendBatch": {
                            "stream": {"namespace": "test", "name": "probe"},
                            "partition": 0,
                            "fsync": {"mode": "always"},
                            "records": [
                                {
                                    "key": [],
                                    "headers": [],
                                    "payload": [i],
                                    "timestamp_ns": i,
                                }
                            ],
                        }
                    },
                }
                reply = call(
                    "/internal/raft/v2/append",
                    {
                        "request": {
                            "vote": vote,
                            "prev_log_id": log_id(i - 1),
                            "entries": [entry],
                            "leader_commit": log_id(i),
                        }
                    },
                )
                assert reply["success"]
            before = status()
            assert before["last_applied"] == 32
            remote("docker", "kill", name)
            subprocess.run([*args, "-O", "cancel", "-L", spec, host], check=True)
            start()
            after = status()
            print(json.dumps({"before": before, "after": after}))
            if (
                after["last_applied"] < 32
                or after["commit_index"] < 32
                or after["current_term"] < term
            ):
                raise RuntimeError("consensus state lost across process death")
        except Exception:
            print(remote("docker", "logs", "--tail", "20", name), file=sys.stderr)
            raise
        finally:
            try:
                remote("docker", "rm", "-fv", name)
            finally:
                subprocess.run([*args, "-O", "exit", host], check=False)


if __name__ == "__main__":
    probe(sys.argv[1], sys.argv[2])
