# Persist consumer inbox claims and counters transactionally across restarts

## Operation

The HTTP server creates `inbox.redb` in its data directory. Preserve this directory on a writable volume. Group, source and event ID are stored as separate key components. Counters and claims commit together. HTTP 503 indicates a storage failure. Retry with the same identity. Expired entries are ignored, reclaimed on startup and periodically during writes.

Check GET `/admin/v1/inbox/{consumer_group}/stats` after restart. Active keys exclude expired entries. Reading stats scans the table. The standalone in-memory InboxStore remains available.

## Verification

```sh
cargo test -p chaski-core && cargo test -p chaski-server --test outbox_inbox_api
cargo clippy -p chaski-core -p chaski-server --lib -- -D warnings
```

The targeted local suites passed 14 tests.

## Recovery and scope

Stop the server before copying the database. Older versions ignore this file. Reconcile in-flight work before downgrading. A local claim does not guarantee completion of a downstream effect or replicate across cluster nodes.
