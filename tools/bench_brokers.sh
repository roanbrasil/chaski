#!/bin/bash
# Run from the repository root after building a release chaski-server.
set -euo pipefail
lab=$(mktemp -d)
ids=()
cleanup() {
  for id in "${ids[@]}"; do docker rm -fv "$id" >/dev/null || true; done
  rm -rf "$lab"
}
trap cleanup EXIT
python3 -m grpc_tools.protoc -Icrates/chaski-proto/proto/chaski/v1 --python_out="$lab" --grpc_python_out="$lab" broker.proto
printf 'jetstream { store_dir: "/data", sync_interval: always }\n' >"$lab/server.conf"
chmod 644 "$lab/server.conf"
deploy/package-binary.sh "${CHASKI_BIN:-target/release/chaski-server}" chaski-bench:local "${PLATFORM:-linux/amd64}"
ids+=("$(docker run -d -p 127.0.0.1:39861:50051 -e CHASKI_GRPC_ADDR=0.0.0.0:50051 -e CHASKI_DATA_DIR=/var/lib/chaski -e CHASKI_VERSION=lightweight --entrypoint /usr/local/bin/chaski chaski-bench:local)")
ids+=("$(docker run -d -p 127.0.0.1:39862:4222 -v /data -v "$lab/server.conf:/server.conf:ro" "${NATS_IMAGE:-nats:2.15.3}" -c /server.conf)")
ids+=("$(docker run -d -p 127.0.0.1:39863:6379 -v /data "${REDIS_IMAGE:-redis:7.4.8-alpine}" redis-server --appendonly yes --appendfsync always --save '')")
sleep 3
for id in "${ids[@]}"; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$id")" != true ]; then docker logs "$id"; exit 1; fi
done
PYTHONPATH="$lab:${PYTHONPATH:-}" python3 tools/bench_brokers.py
