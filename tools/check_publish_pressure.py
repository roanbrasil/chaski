"""Manual contention probe. Run against a disposable server with CHASKI_BIN set."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from bench_semantic import broker
from chaski import ChaskiClient, ChaskiError

with broker(Path(os.environ["CHASKI_BIN"]), "off", publish_limit=1) as conn:
    c = ChaskiClient(f"http://{conn.host}:{conn.port}")
    c._request(
        "POST",
        "/admin/v1/streams",
        {
            "namespace": "default",
            "name": "pressure",
            "schemaless": True,
            "sync_on_publish": True,
        },
    )
    gate = Barrier(24)

    def write(i):
        gate.wait(timeout=10)
        try:
            c.publish("pressure", "test", {"i": i}, event_id=str(i))
            return True
        except ChaskiError as e:
            assert e.status == 429, e.status
            return False

    with ThreadPoolExecutor(24) as pool:
        results = list(pool.map(write, range(24)))
    assert 0 < sum(results) < 24
    assert len(c.read_events("pressure")) == sum(results)
    for i, ok in enumerate(results):
        if not ok:
            assert not c.publish("pressure", "test", {"i": i}, event_id=str(i))[
                "deduplicated"
            ]
    assert len(c.read_events("pressure")) == 24
    print(sum(results), "accepted", results.count(False), "429, 24 after retry")
