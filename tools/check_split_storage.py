"""Check process death, replay, missing and mismatched volumes on disposable roots."""

import os
import subprocess
import tempfile
import time
from pathlib import Path

from bench_semantic import port
from chaski import ChaskiClient

binary = Path(os.environ["CHASKI_BIN"]).resolve()


def check(profile, data, metadata, other):
    http = port()
    grpc = port()
    while grpc == http:
        grpc = port()
    cfg = {
        "CHASKI_DATA_DIR": str(data),
        "CHASKI_METADATA_DIR": str(metadata),
        "CHASKI_VERSION": profile,
        "CHASKI_GRPC_ADDR": f"127.0.0.1:{grpc}",
        "CHASKI_HTTP_ADDR": f"127.0.0.1:{http}",
    }
    client = ChaskiClient(f"http://127.0.0.1:{http}", timeout=2)

    def invoke(env, *, init=False, success=False):
        run = subprocess.run(
            [binary, *(["--init-split-storage"] if init else [])],
            env=env,
            capture_output=True,
            check=False,
            timeout=10,
            cwd=data.parent,
        )
        assert (run.returncode == 0) == success, run.stderr[-500:]

    def migrate(success):
        result = subprocess.run(
            [binary, "--migrate-split-storage", str(source)],
            check=False,
            env=target,
            capture_output=True,
            timeout=10,
        )
        assert (result.returncode == 0) == success, result.stderr[-500:]

    def publish(retry, legacy=False):
        with subprocess.Popen(
            [binary], env=cfg, cwd=data.parent, stdout=subprocess.DEVNULL
        ) as proc:
            try:
                for _ in range(200):
                    assert proc.poll() is None
                    try:
                        client.healthz()
                        break
                    except (OSError, RuntimeError):
                        time.sleep(0.05)
                else:
                    raise TimeoutError("server failed to start")
                if not retry:
                    client._request(
                        "POST",
                        "/admin/v1/streams",
                        {
                            "name": "orders",
                            "namespace": "default",
                            "schemaless": True,
                            "sync_on_publish": True,
                        },
                    )
                receipt = client.publish(
                    "orders", "Created", {"order": 42}, event_id="one"
                )
                assert receipt["sequence"] == 1 and receipt["deduplicated"] == retry
                assert len(client.read_events("orders")) == 1
                if legacy:
                    migrate(False)
            finally:
                if legacy:
                    proc.terminate()
                else:
                    proc.kill()

    invoke(cfg)
    invoke(cfg, init=True, success=True)
    invoke(cfg, init=True)
    publish(False)
    invoke({k: v for k, v in cfg.items() if k != "CHASKI_METADATA_DIR"})
    invoke({**cfg, "CHASKI_METADATA_DIR": str(other)})
    db = next(metadata.glob("*.redb"))
    hidden = db.with_suffix(".hidden")
    db.rename(hidden)
    invoke(cfg)
    assert not db.exists()
    extra = data.parent / "second-data"
    extra.mkdir()
    second = {**cfg, "CHASKI_DATA_DIR": str(extra), "CHASKI_METADATA_DIR": str(other)}
    invoke(second, init=True, success=True)
    invoke({**cfg, "CHASKI_METADATA_DIR": str(other)})
    unrelated = next(other.glob("*.redb"))
    unrelated.rename(db)
    invoke(cfg)
    db.rename(unrelated)
    hidden.rename(db)
    assert not (data / "meta.redb").exists()
    publish(True)
    source = data.parent / "legacy"
    new = data.parent / "new"
    meta = data.parent / "new-meta"
    new.mkdir()
    meta.mkdir()
    target = dict(cfg, CHASKI_DATA_DIR=str(new), CHASKI_METADATA_DIR=str(meta))
    cfg.pop("CHASKI_METADATA_DIR")
    cfg["CHASKI_DATA_DIR"] = str(source)
    publish(False, legacy=True)
    original = (source / "meta.redb").read_bytes()
    migrate(True)
    migrate(False)
    assert original == (source / "meta.redb").read_bytes()
    cfg = target
    publish(True)
    print(profile, "restart, deduplication and missing volume checks passed")


for version in ("default", "lightweight"):
    with tempfile.TemporaryDirectory() as root:
        dirs = [Path(root) / s for s in ("data", "meta", "other")]
        for directory in dirs:
            directory.mkdir()
        check(version, *dirs)
