//! Process-kill (`SIGKILL`) crash-recovery integration test.
//!
//! Spawns a child copy of this test binary that continuously appends records
//! with `FsyncPolicy::Always` and prints each acknowledged sequence to stdout.
//! The parent kills the child mid-write with `SIGKILL`, then reopens the log
//! and asserts that every acknowledged sequence is present and uncorrupted.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

use bytes::Bytes;
use chaski_log::{EmbeddedLogStore, FsyncPolicy, LogRecord, LogStore, StreamId};
use tempfile::tempdir;

const WORKER_ENV: &str = "CHASKI_CRASH_TEST_DATA_DIR";

#[test]
fn sigkill_mid_write_preserves_all_acked_records() {
    if let Ok(data_dir) = std::env::var(WORKER_ENV) {
        run_child_writer(&data_dir);
        return;
    }

    let dir = tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();

    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("sigkill_mid_write_preserves_all_acked_records")
        .arg("--nocapture")
        .env(WORKER_ENV, dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let stdout = child.stdout.take().unwrap();
    let reader = BufReader::new(stdout);

    let mut last_acked = 0u64;
    for line in reader.lines() {
        let line = line.unwrap();
        if let Some(seq_str) = line.strip_prefix("ACK:")
            && let Ok(seq) = seq_str.trim().parse::<u64>()
        {
            last_acked = seq;
            if last_acked >= 40 {
                // Hard kill (`SIGKILL` on Unix) mid-write!
                let _ = child.kill();
                break;
            }
        }
    }
    let _ = child.wait();
    assert!(
        last_acked >= 40,
        "child should have acked at least 40 records before SIGKILL"
    );

    // Reopen log and verify zero corruption and every acked sequence is present.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = EmbeddedLogStore::open(dir.path()).unwrap();
        let stream = StreamId::new("default", "sigkill");
        let records = store.read(&stream, 0, 1, 10_000, usize::MAX).await.unwrap();
        assert!(
            records.len() as u64 >= last_acked,
            "expected at least {last_acked} recovered records, got {}",
            records.len()
        );
        for (idx, rec) in records.iter().enumerate() {
            let expected_seq = (idx + 1) as u64;
            assert_eq!(rec.sequence, expected_seq);
            assert_eq!(
                rec.payload,
                Bytes::from(format!("durable-payload-{expected_seq}"))
            );
            assert_eq!(rec.key, Bytes::from_static(b"k"));
            assert_eq!(rec.headers, Bytes::from_static(b"hdr"));
        }
    });
}

fn run_child_writer(data_dir: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = EmbeddedLogStore::open(data_dir).unwrap();
        let stream = StreamId::new("default", "sigkill");
        for i in 1..=10_000u64 {
            let rec = LogRecord {
                key: Bytes::from_static(b"k"),
                headers: Bytes::from_static(b"hdr"),
                payload: Bytes::from(format!("durable-payload-{i}")),
                timestamp_ns: i64::try_from(i).unwrap_or(0) * 1_000,
                ttl_ms: 0,
                deliver_at_ns: 0,
            };
            let receipt = store
                .append(&stream, 0, FsyncPolicy::Always, vec![rec])
                .await
                .unwrap();
            println!("ACK:{}", receipt.first_sequence);
        }
    });
}
