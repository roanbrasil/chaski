"""Measure prompt tokens on a disposable Chaski instance (optional tiktoken)."""

import argparse
import json
from pathlib import Path

import tiktoken
from bench_semantic import broker, post


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--encoding", default="cl100k_base")
    args = parser.parse_args()
    encoding = tiktoken.get_encoding(args.encoding)
    with broker(args.binary.resolve(), "on") as conn:
        for index in range(10):
            post(
                conn,
                "/v1/db/nodes",
                {
                    "id": str(index),
                    "label": "Montréal",
                    "content": f"hotel {index} não fechou. " + "restaurant " * 40,
                },
            )
        query = {"query": "hotel", "top_k": 10, "max_tokens": 300}
        full, _ = post(conn, "/v1/db/rag", query)
        compact, _ = post(conn, "/v1/db/rag?compact=true", query)
        assert "subgraph" in full and "subgraph" not in compact
        assert 0 < compact["omitted_nodes"] < 10
        assert len(compact["context_text"].encode()) <= 1200
        for line in compact["context_text"].splitlines():
            assert "não fechou" in json.loads(line)[3]
        for label, value in [
            ("full_response", json.dumps(full, ensure_ascii=False, separators=(",", ":"))),
            ("default_context", full["context_text"]),
            ("compact_context", compact["context_text"]),
        ]:
            print(label, len(encoding.encode(value)), args.encoding)


if __name__ == "__main__":
    main()
