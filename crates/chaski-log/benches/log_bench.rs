//! Criterion benchmarks for `chaski-log` append and read performance.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use chaski_log::{EmbeddedLogStore, FsyncPolicy, LogRecord, LogStore, StreamId};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tempfile::tempdir;

fn make_payload(size: usize) -> LogRecord {
    LogRecord {
        key: Bytes::from_static(b"agent-1"),
        headers: Bytes::from_static(b"cloudevents-header-placeholder"),
        payload: Bytes::from(vec![b'x'; size]),
        timestamp_ns: 1_700_000_000_000_000_000,
        ttl_ms: 0,
        deliver_at_ns: 0,
    }
}

fn bench_append(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let mut group = c.benchmark_group("log_append_1kb");
    group.throughput(Throughput::Elements(1));

    for (name, policy) in [
        ("fsync_os", FsyncPolicy::Os),
        ("fsync_always", FsyncPolicy::Always),
    ] {
        let dir = tempdir().unwrap();
        let store = EmbeddedLogStore::open(dir.path()).unwrap();
        let stream = StreamId::new("default", name);
        let rec = make_payload(1024);

        group.bench_with_input(BenchmarkId::from_parameter(name), &policy, |b, &pol| {
            b.to_async(&rt).iter(|| {
                let r = rec.clone();
                let s = stream.clone();
                let st = &store;
                async move {
                    let _ = st.append(&s, 0, pol, vec![r]).await.unwrap();
                }
            });
        });
    }
    group.finish();
}

fn bench_read_batch(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let dir = tempdir().unwrap();
    let store = EmbeddedLogStore::open(dir.path()).unwrap();
    let stream = StreamId::new("default", "read_bench");
    let batch: Vec<LogRecord> = (0..1000).map(|_| make_payload(1024)).collect();
    rt.block_on(async {
        store
            .append(&stream, 0, FsyncPolicy::Os, batch)
            .await
            .unwrap();
    });

    let mut group = c.benchmark_group("log_read_100x1kb");
    group.throughput(Throughput::Elements(100));
    group.bench_function("sequential_100", |b| {
        b.to_async(&rt).iter(|| async {
            let recs = store.read(&stream, 0, 500, 100, usize::MAX).await.unwrap();
            assert_eq!(recs.len(), 100);
        });
    });
    group.finish();
}

criterion_group!(benches, bench_append, bench_read_batch);
criterion_main!(benches);
