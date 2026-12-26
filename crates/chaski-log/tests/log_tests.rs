//! Unit and property-based tests for `chaski-log`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use chaski_log::{
    EmbeddedLogStore, FsyncPolicy, LocalSequencer, LogRecord, LogStore, MetaStore, SegmentOptions,
    StreamConfig, StreamId,
};
use proptest::prelude::*;
use tempfile::tempdir;

fn make_record(key: &str, payload: &str, ts_ns: i64) -> LogRecord {
    LogRecord {
        key: Bytes::from(key.to_owned()),
        headers: Bytes::from_static(b"hdr"),
        payload: Bytes::from(payload.to_owned()),
        timestamp_ns: ts_ns,
        ttl_ms: 0,
        deliver_at_ns: 0,
    }
}

#[tokio::test]
async fn append_read_replay_and_reopen() {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "events");

    {
        let store = EmbeddedLogStore::open_with_options(
            dir.path(),
            SegmentOptions {
                max_segment_bytes: 512,
                index_interval_bytes: 128,
                ..SegmentOptions::default()
            },
            Arc::new(LocalSequencer::new()),
        )
        .unwrap();

        for i in 0..50i64 {
            let rec = make_record(
                &format!("k{}", i % 5),
                &format!("payload-{i}"),
                1_000 + i * 10,
            );
            let receipt = store
                .append(&stream, 0, FsyncPolicy::Always, vec![rec])
                .await
                .unwrap();
            assert_eq!(receipt.first_sequence, (i + 1).cast_unsigned());
        }

        let all = store.read(&stream, 0, 1, 100, usize::MAX).await.unwrap();
        assert_eq!(all.len(), 50);
        assert_eq!(all[0].sequence, 1);
        assert_eq!(all[49].sequence, 50);

        // Replay from sequence 25
        let tail = store.read(&stream, 0, 25, 100, usize::MAX).await.unwrap();
        assert_eq!(tail.len(), 26);
        assert_eq!(tail[0].sequence, 25);

        // Replay from timestamp
        let by_ts = store
            .read_by_timestamp(&stream, 0, 1_300, 100)
            .await
            .unwrap();
        assert_eq!(by_ts.len(), 20);
        assert_eq!(by_ts[0].timestamp_ns, 1_300);
    }

    // Reopen from disk and verify continuity
    let reopened = EmbeddedLogStore::open(dir.path()).unwrap();
    let stats = reopened.partition_stats(&stream, 0).await.unwrap();
    assert_eq!(stats.message_count, 50);
    assert_eq!(stats.next_sequence, 51);

    let receipt = reopened
        .append(
            &stream,
            0,
            FsyncPolicy::Always,
            vec![make_record("k0", "after-reopen", 2_000)],
        )
        .await
        .unwrap();
    assert_eq!(receipt.first_sequence, 51);
}

#[tokio::test]
async fn retention_and_key_compaction() {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "compacted");
    let store = EmbeddedLogStore::open_with_options(
        dir.path(),
        SegmentOptions {
            max_segment_bytes: 256,
            index_interval_bytes: 64,
            ..SegmentOptions::default()
        },
        Arc::new(LocalSequencer::new()),
    )
    .unwrap();

    // Write multiple versions of keys + tombstone for "k2"
    let inputs = vec![
        make_record("k1", "v1", 100),
        make_record("k2", "v1", 200),
        make_record("k1", "v2", 300),
        make_record("k3", "v1", 400),
        make_record("k2", "", 500), // tombstone
        make_record("k1", "v3", 600),
    ];
    for rec in inputs {
        store
            .append(&stream, 0, FsyncPolicy::Always, vec![rec])
            .await
            .unwrap();
    }

    let cstats = store.compact_by_key(&stream, 0).await.unwrap();
    assert_eq!(cstats.records_removed, 4);

    let remaining = store.read(&stream, 0, 1, 100, usize::MAX).await.unwrap();
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[0].key, Bytes::from_static(b"k3"));
    assert_eq!(remaining[0].payload, Bytes::from_static(b"v1"));
    assert_eq!(remaining[1].key, Bytes::from_static(b"k1"));
    assert_eq!(remaining[1].payload, Bytes::from_static(b"v3"));
}

#[tokio::test]
async fn torn_trailing_write_is_safely_truncated_on_recovery() {
    let dir = tempdir().unwrap();
    let stream = StreamId::new("default", "crash");

    {
        let store = EmbeddedLogStore::open(dir.path()).unwrap();
        for i in 1..=10i64 {
            store
                .append(
                    &stream,
                    0,
                    FsyncPolicy::Always,
                    vec![make_record("k", &format!("msg-{i}"), i * 100)],
                )
                .await
                .unwrap();
        }
    }

    // Simulate a torn write by appending garbage bytes to the active segment file.
    let seg_path = dir
        .path()
        .join("streams/default/crash/p0000/00000000000000000001.seg");
    let mut f = OpenOptions::new().append(true).open(&seg_path).unwrap();
    f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03])
        .unwrap();
    f.sync_data().unwrap();
    drop(f);

    // Reopen must recover all 10 valid records and truncate the torn tail.
    let reopened = EmbeddedLogStore::open(dir.path()).unwrap();
    let records = reopened.read(&stream, 0, 1, 100, usize::MAX).await.unwrap();
    assert_eq!(records.len(), 10);
    assert_eq!(records[9].payload, Bytes::from_static(b"msg-10"));

    // Subsequent appends continue cleanly at sequence 11.
    let r = reopened
        .append(
            &stream,
            0,
            FsyncPolicy::Always,
            vec![make_record("k", "msg-11", 1100)],
        )
        .await
        .unwrap();
    assert_eq!(r.first_sequence, 11);
}

#[test]
fn meta_store_roundtrip() {
    let dir = tempdir().unwrap();
    let meta = MetaStore::open(&dir.path().join("meta.redb")).unwrap();
    let cfg = StreamConfig::new("default", "orders");
    let created = meta.create_stream(cfg.clone(), 42).unwrap();
    assert_eq!(created.config, cfg);

    let fetched = meta.get_stream(&cfg.id()).unwrap().unwrap();
    assert_eq!(fetched.created_at_ns, 42);

    meta.set_cursor(&cfg.id(), "workers", 0, 99).unwrap();
    assert_eq!(meta.get_cursor(&cfg.id(), "workers", 0).unwrap(), Some(99));
}

proptest! {
    #[test]
    fn prop_log_preserves_order_and_compaction_matches_model(
        ops in prop::collection::vec((0u8..8, prop::collection::vec(any::<u8>(), 0..32)), 1..40)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let dir = tempdir().unwrap();
            let stream = StreamId::new("default", "prop");
            let store = EmbeddedLogStore::open_with_options(
                dir.path(),
                SegmentOptions {
                    max_segment_bytes: 384,
                    index_interval_bytes: 64,
                    ..SegmentOptions::default()
                },
                Arc::new(LocalSequencer::new()),
            ).unwrap();

            let mut expected_latest: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
            for (idx, (k_idx, payload)) in ops.iter().enumerate() {
                let key = format!("k{k_idx}").into_bytes();
                if payload.is_empty() {
                    expected_latest.remove(&key);
                } else {
                    expected_latest.insert(key.clone(), payload.clone());
                }

                let rec = LogRecord {
                    key: Bytes::from(key),
                    headers: Bytes::new(),
                    payload: Bytes::from(payload.clone()),
                    timestamp_ns: (i64::try_from(idx).unwrap_or(0) + 1) * 1000,
                    ttl_ms: 0,
                    deliver_at_ns: 0,
                };
                let receipt = store.append(&stream, 0, FsyncPolicy::Os, vec![rec]).await.unwrap();
                prop_assert_eq!(receipt.first_sequence, (idx + 1) as u64);
            }

            let all = store.read(&stream, 0, 1, 1000, usize::MAX).await.unwrap();
            prop_assert_eq!(all.len(), ops.len());
            for (i, rec) in all.iter().enumerate() {
                prop_assert_eq!(rec.sequence, (i + 1) as u64);
            }

            let _ = store.compact_by_key(&stream, 0).await.unwrap();
            let compacted = store.read(&stream, 0, 1, 1000, usize::MAX).await.unwrap();
            let mut actual: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
            for rec in compacted {
                actual.insert(rec.key.to_vec(), rec.payload.to_vec());
            }
            prop_assert_eq!(actual, expected_latest);
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn clean_idle_tails_without_reusing_offsets_after_restart() {
    for mode in ["age", "size", "tombstone"] {
        let dir = tempdir().unwrap();
        let id = StreamId::new("demo", mode);
        let store = EmbeddedLogStore::open(dir.path()).unwrap();
        store
            .append(
                &id,
                0,
                FsyncPolicy::Always,
                vec![make_record("x", "value", 1), make_record("x", "", 2)],
            )
            .await
            .unwrap();
        match mode {
            "age" => store
                .enforce_retention(&id, 0, 10_000_000, 1, 0)
                .await
                .unwrap(),
            "size" => store
                .enforce_retention(&id, 0, 10_000_000, 0, 64)
                .await
                .unwrap(),
            _ => store.compact_by_key(&id, 0).await.unwrap(),
        };
        drop(store);
        let store = EmbeddedLogStore::open(dir.path()).unwrap();
        assert_eq!(
            store.partition_stats(&id, 0).await.unwrap().message_count,
            0
        );
        let receipt = store
            .append(
                &id,
                0,
                FsyncPolicy::Always,
                vec![make_record("x", "new", 3)],
            )
            .await
            .unwrap();
        assert_eq!(receipt.first_sequence, 3);
    }
}

#[test]
fn interrupted_swap_recovers_original_partition() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("p0000");
    let mut log = chaski_log::PartitionLog::open(path.clone(), SegmentOptions::default()).unwrap();
    log.append_batch(
        0,
        1,
        FsyncPolicy::Always,
        &[make_record("x", "original", 1)],
    )
    .unwrap();
    drop(log);
    std::fs::write(path.join(".chaski-backup"), []).unwrap();
    std::fs::rename(&path, path.with_extension("chaski-previous")).unwrap();
    let log = chaski_log::PartitionLog::open(path, SegmentOptions::default()).unwrap();
    assert_eq!(log.read(1, 1, 1024).unwrap()[0].payload, "original");
}

#[test]
fn crc_damage_is_not_a_torn_tail() {
    use chaski_log::PartitionLog;
    let tmp = tempdir().unwrap();
    let open = || PartitionLog::open(tmp.path().to_path_buf(), SegmentOptions::default());
    let mut log = open().unwrap();
    log.append_batch(
        0,
        1,
        FsyncPolicy::Always,
        &[make_record("k", "a", 1), make_record("k", "b", 2)],
    )
    .unwrap();
    drop(log);
    let path = tmp.path().join("00000000000000000001.seg");
    let mut data = std::fs::read(&path).unwrap();
    data[36] ^= 1;
    std::fs::write(&path, &data).unwrap();
    assert!(matches!(open(), Err(chaski_log::LogError::Corruption(_))));
    assert_eq!(std::fs::read(path).unwrap(), data);
}

/// A read does not hold its partition, so files can go and new events can come meanwhile.
#[test]
fn a_read_that_has_begun_keeps_its_events() {
    let tmp = tempdir().unwrap();
    let options = SegmentOptions {
        max_segment_bytes: 4096,
        ..SegmentOptions::default()
    };
    let mut log = chaski_log::PartitionLog::open(tmp.path().join("p"), options).unwrap();
    let append = |log: &mut chaski_log::PartitionLog, from: u64, count: u64| {
        for n in from..from + count {
            let record = make_record("same", &format!("payload-{n}"), 1);
            log.append_batch(0, n, FsyncPolicy::Os, &[record]).unwrap();
        }
    };
    append(&mut log, 1, 500);
    let sequences = |part: chaski_log::segment::PendingRead, from| {
        let mut found = Vec::new();
        part.run(from, 1000, usize::MAX, &mut found, &mut 0)
            .unwrap();
        found.iter().map(|r| r.sequence).collect::<Vec<_>>()
    };

    let active = log.begin_read(500).unwrap().unwrap();
    append(&mut log, 501, 3);
    assert_eq!(sequences(active, 500), [500]);

    let compacted = log.begin_read(1).unwrap().unwrap();
    let last = compacted.last_sequence;
    assert!(last < 500, "the test needs several segments");
    log.compact_by_key().unwrap();
    assert_eq!(sequences(compacted, 1), (1..=last).collect::<Vec<_>>());

    append(&mut log, 504, 500);
    let deleted = log.begin_read(504).unwrap().unwrap();
    let last = deleted.last_sequence;
    log.enforce_retention(i64::MAX, 0, 1).unwrap();
    let left = log.read(1, 1, usize::MAX).unwrap();
    assert!(left.first().is_none_or(|r| r.sequence > last));
    assert_eq!(sequences(deleted, 504), (504..=last).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_during_publishing_have_no_gaps() {
    let dir = tempdir().unwrap();
    let options = SegmentOptions {
        max_segment_bytes: 8192,
        ..SegmentOptions::default()
    };
    let store =
        EmbeddedLogStore::open_with_options(dir.path(), options, Arc::new(LocalSequencer::new()));
    let store = Arc::new(store.unwrap());
    let id = StreamId::new("default", "busy");
    let writer = {
        let (store, id) = (Arc::clone(&store), id.clone());
        tokio::spawn(async move {
            for n in 0..4000 {
                let record = make_record("k", &format!("payload-{n}"), 1);
                let stored = store.append(&id, 0, FsyncPolicy::Os, vec![record]);
                stored.await.unwrap();
            }
        })
    };
    let mut next = 1;
    while next <= 4000 {
        let records = store.read(&id, 0, next, 700, 20_000).await.unwrap();
        for record in &records {
            assert_eq!(record.sequence, next);
            next += 1;
        }
        tokio::task::yield_now().await;
    }
    writer.await.unwrap();
}
