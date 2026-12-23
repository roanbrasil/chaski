# Multi-stage production Dockerfile for the single-binary Chaski event broker.
FROM rust:1.100-slim-bookworm AS builder

WORKDIR /src
COPY . .
RUN apt-get update && apt-get install -y --no-install-recommends build-essential cmake && rm -rf /var/lib/apt/lists/*
RUN cargo build --locked --release -p chaski-cli --bin chaski

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m chaski \
    && mkdir -p /var/lib/chaski \
    && chown -R chaski:chaski /var/lib/chaski

COPY --from=builder /src/target/release/chaski /usr/local/bin/chaski

USER chaski
EXPOSE 50051 8080
VOLUME ["/var/lib/chaski"]

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/chaski"]
CMD ["server", "--data-dir", "/var/lib/chaski", "--grpc-addr", "0.0.0.0:50051", "--http-addr", "0.0.0.0:8080"]
