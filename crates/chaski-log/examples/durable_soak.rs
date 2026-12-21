//! Batched, synchronous storage soak with full verification after reopen.
use bytes::Bytes;
use chaski_log::{EmbeddedLogStore, FsyncPolicy, LogRecord, LogStore, StreamId};
use std::time::Instant;

const TOTAL: u64 = 2_000_000;
const BATCH: u64 = 64;
fn payload(n: u64) -> Bytes {
    let mut data = vec![0; 1024];
    data[..8].copy_from_slice(&n.to_le_bytes());
    data.into()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let stream = StreamId::new("soak", "events");
    let store = EmbeddedLogStore::open(dir.path())?;
    let mut times = Vec::new();
    let start = Instant::now();
    for i in 0..TOTAL / BATCH {
        let first = i * BATCH + 1;
        let data = (first..first + BATCH)
            .map(|n| LogRecord {
                key: Bytes::new(),
                headers: Bytes::new(),
                payload: payload(n),
                timestamp_ns: 1,
                ttl_ms: 0,
                deliver_at_ns: 0,
            })
            .collect();
        let now = Instant::now();
        let receipt = store.append(&stream, 0, FsyncPolicy::Always, data).await?;
        times.push(now.elapsed().as_micros());
        anyhow::ensure!(
            receipt.first_sequence == first && receipt.last_sequence == first + BATCH - 1
        );
    }
    let elapsed = start.elapsed();
    drop(store);
    times.sort_unstable();
    println!(
        "{TOTAL} records in {elapsed:?} batch p50/p95/p99/p99.9/max us {:?}",
        [500, 950, 990, 999, 1000].map(|p| times[(times.len() * p).div_ceil(1000) - 1])
    );
    let store = EmbeddedLogStore::open(dir.path())?;
    let mut next = 1;
    while next <= TOTAL {
        let records = store.read(&stream, 0, next, 512, 1024 * 1024).await?;
        anyhow::ensure!(!records.is_empty(), "missing sequence {next}");
        for r in records {
            anyhow::ensure!(
                r.sequence == next && r.payload == payload(next),
                "bad sequence {next}"
            );
            next += 1;
        }
    }
    anyhow::ensure!(
        next == TOTAL + 1 && store.partition_stats(&stream, 0).await?.next_sequence == next
    );
    println!("Verified {TOTAL} sequences and payloads after reopen");
    Ok(())
}
