#!/bin/sh
# Alternate process order to expose host interference. Creates four new streams.
set -eu
: "${LATENCY:=target/release/examples/latency}"
: "${FULL:=http://127.0.0.1:50051}"
: "${LIGHT:=http://127.0.0.1:50191}"
: "${COUNT:=300}"
: "${BYTES:=1024}"
for profile in lightweight default default lightweight; do
  endpoint=$FULL
  if [ "$profile" = lightweight ]; then endpoint=$LIGHT; fi
  printf '%s profile=%s\n' "$(date -u +%FT%TZ)" "$profile"
  if [ -r /proc/pressure/io ]; then cat /proc/pressure/io; fi
  "$LATENCY" "$endpoint" "$COUNT" "$BYTES"
done
