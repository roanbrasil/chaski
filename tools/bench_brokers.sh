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
ids+=("$(docker run -d -p 127.0.0.1:39861:50051 -e CHASKI_GRPC_ADDR=0.0.0.0:50051 -e CHASKI_DATA_DIR=/var/lib/chaski -e CHASKI_VERSION=lightweight -e CHASKI_ALLOW_INSECURE_LISTEN=true --entrypoint /usr/local/bin/chaski chaski-bench:local)")
ids+=("$(docker create -p 127.0.0.1:39862:4222 -v /data "${NATS_IMAGE:-nats:2.15.3}" -c /server.conf)")
docker cp "$lab/server.conf" "${ids[1]}:/server.conf"
docker start "${ids[1]}" >/dev/null
if [[ ${CHASKI_BENCH_EXTENDED:-0} == 1 ]]; then
 ids+=("$(docker run -d -p 127.0.0.1:9092:9092 "${KAFKA_IMAGE:-apache/kafka:4.1.1}")")
 ids+=("$(docker run -d -p 127.0.0.1:6650:6650 -e PULSAR_MEM="-Xms256m -Xmx512m -XX:MaxDirectMemorySize=512m" "${PULSAR_IMAGE:-apachepulsar/pulsar:4.0.6}" bin/pulsar standalone -nss -nfw --advertised-address 127.0.0.1)")
 sleep 35
else
ids+=("$(docker run -d -p 127.0.0.1:39863:6379 -v /data "${REDIS_IMAGE:-redis:7.4.8-alpine}" redis-server --appendonly yes --appendfsync always --save '')")
fi
sleep 3
for id in "${ids[@]}"; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$id")" != true ]; then docker logs "$id"; exit 1; fi
done
PYTHONPATH="$lab:${PYTHONPATH:-}" python3 tools/bench_brokers.py
