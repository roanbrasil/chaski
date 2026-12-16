# ChaskiDB HNSW v2 & Warm-Boot Benchmarks

Reproducible benchmarks for **ChaskiDB**'s pure-Rust **HNSW v2** vector index (Algorithm 4 Diversity Pruning + pre-normalized Cosine + SQ8 `i8` scalar quantization + two-stage `f32` rescoring) and `redb`-persisted HNSW checkpoints (`POST /v1/db/checkpoint` & graceful shutdown auto-checkpoint).

## Reproducing Locally

```bash
cargo test --release -p chaski-db --test hnsw_persistence_and_bench -- --nocapture
```

## Measured Results (`--release`, single-threaded)

| Metric | Configuration | Measured Result |
| :--- | :--- | :--- |
| **Dataset** | `N = 2,000` normalized vectors, `dim = 128` | Deterministic PRNG |
| **Index Parameters** | `M = 16`, `ef_construction = 64`, `ef_search = 64`, `Cosine` + `SQ8` | Pure Rust (zero external C/SIMD deps) |
| **Query Latency (`p50`)** | 100 random queries, `top_k = 10` | **`208.9 µs` (`0.21 ms`)** |
| **Query Throughput** | Single-threaded sequential | **`3,011 QPS`** |
| **Accuracy (`Recall@10`)** | Verified against exact brute-force `f32` Cosine scan | **`96.2%`** |
| **Warm Boot (`redb` HNSW Checkpoint)** | `300` vectors (`64-dim`) restored from `chaskidb_hnsw` table | **`10.51 ms`** (zero graph rebuild) |

## How HNSW Persistence Works

1. `ChaskiDb::checkpoint_hnsw()` (exposed at `POST /v1/db/checkpoint` and invoked automatically on graceful server shutdown) persists each namespace's complete HNSW graph layers, pre-normalized unit vectors, and SQ8 quantized vectors into the `chaskidb_hnsw` table inside `chaskidb.redb`.
2. On startup, `ChaskiDb::open()` loads `chaskidb_hnsw` first and only incrementally inserts any delta nodes written after the last checkpoint — eliminating $O(N \log N)$ graph reconstruction on restart.
