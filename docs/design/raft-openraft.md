# Consensus with openraft

Status: implemented. Consensus (election, replication, commit, log purge) comes from
[openraft](https://docs.rs/openraft/0.10.2) 0.10.2. Chaski keeps the parts that connect it to the
rest of the broker, all in `crates/chaski-log/src/raft/`:

| File | Role |
|---|---|
| `journal.rs` | openraft's log storage: vote, entries and purge point in `consensus.redb` |
| `machine.rs` | openraft's state machine: applies entries to `EmbeddedLogStore` and the `ApplyHook` |
| `network.rs` | openraft's network over `RaftTransport` (HTTP in the server, in memory in tests) |
| `node.rs` | `RaftNode`, the interface the broker and the server use |

## What a proposal waits for

1. The leader appends the entry to its journal and sends it to the members at the same time.
2. A member counts towards the majority once its journal commit returned.
3. The leader applies the entry after the majority holds it and its own journal does too.
4. The caller gets the receipt, or `Repeated` or `Conflict` if the deduplication key was known.

Entries waiting for the journal share one commit. A group smaller than the one before it waits up to
0.3 ms for more entries, so a lone writer never waits. A leader serves requests only after it applied the
entry that opened its term, so it has applied everything that earlier leaders acknowledged.

## Differences from the previous engine

- A new leader always adds an empty entry. In a new cluster the first command has index 2, not 1.
- An election needs the consent of members that no longer hear from a leader. `POST
  /admin/v1/cluster/elect` therefore does not depose a leader that sends heartbeats. It returns
  `elected: false` after a wait. On the node that already leads, it returns `elected: true` and keeps
  the term.
- A member that was cut off asks before it raises the term, so it does not disturb a working leader
  when it comes back.
- A leader that has not heard from a majority within the election timeout refuses writes before it
  appends them.
- If applying an entry or writing the journal fails, the node stops taking part in consensus until
  it is restarted. The others elect a leader.
- Control kinds that begin with `raft.` are reserved.

## Upgrade

**There is no rolling upgrade.** Peer calls moved to `/internal/raft/v2/{vote,append}`. A member of an
earlier version answers 404 there, and the other way around, so the two never form a majority together.
Stop all members, then start them all on the new version.

**A log written by an earlier version is refused.** The node reports an error and changes nothing in
the file. This affects brokers in quorum mode and programs that used `RaftNode` with a data directory.
There is no conversion. Either keep the earlier version, or start the cluster on empty data
directories and publish the events again.

**Standalone brokers need no action.** Their journal holds a term and a vote but no entries. Both move
to the new tables at the first start. Going back to an earlier version restarts the count of terms.

## No snapshot transfer

The state behind the log spans the segments, the metadata store and every store that an `ApplyHook`
handler feeds. No code exports all of it consistently, so there is no snapshot to send.

- By default nothing is purged, so the journal file grows with the history. Memory does not: each node keeps the latest 64 MiB of entries and reads older ones from the file.
- `RaftTiming::retain_entries` turns on automatic purging. The leader tells the members the lowest
  index that all of them hold (`safe_index`). Each node drops applied entries up to there, minus the
  number to retain, in batches of at least that number. A member that is down holds this back. The
  work runs in the background, one purge at a time. The broker leaves the option off, because a
  member that loses its data directory after a purge cannot be brought back.
- `RaftNode::compact_through` purges on request. A leader refuses while any member lacks the entries.
  Nothing in the broker calls it.
- openraft purges only what a snapshot covers. `compact_through` creates a marker for that, without
  data, which never leaves the node. The network refuses to send it, and a member that needs purged
  entries stays behind with a warning in the leader's log.
- A member that lost its data directory also lost its vote, so openraft does not take it back on its
  own: the leader that knew its entries keeps it out. After the next election the new leader sends it
  the whole log, if nothing was purged. Do this only while all other members are up and hold every
  acknowledged entry. Builds with debug assertions stop the old leader instead.

The member list is fixed at start. Changing it needs a new cluster.

## Commit latency before and after

`examples/raft_commit_bench.rs`: three nodes with journals in one process, 1 KiB records, one per
proposal. Seven runs of each engine, alternating, on a shared machine with a load average of 35 to 100
(2026-12-24). Medians of the runs:

| writers | commits/s before | after | p50 before | after | p99 before | after |
|---|---|---|---|---|---|---|
| 1 | 87 | 118 | 11.0 ms | 8.0 ms | 23.3 ms | 20.6 ms |
| 16 | 781 | 661 | 19.5 ms | 23.9 ms | 32.7 ms | 38.7 ms |
| 64 | 2718 | 2414 | 23.2 ms | 26.5 ms | 34.5 ms | 37.2 ms |

The load makes the absolute numbers useless as a capacity figure.

Concurrent writers were slower because each disk sync carried fewer commits: 2.5 instead of 3.0 with
16 writers. The first caller to come back started a sync alone. The short wait described above fixes
that. Measured again with it, in memory and with every `fsync` replaced by a 5 ms sleep, so that the
disk does not vary (medians of 5 alternating runs, 2026-12-24):

| writers | commits/s before | after | p50 before | after | p99 before | after |
|---|---|---|---|---|---|---|
| 1 | 133 | 163 | 6.5 ms | 5.5 ms | 15.6 ms | 11.3 ms |
| 16 | 1624 | 1618 | 9.9 ms | 10.0 ms | 22.0 ms | 18.1 ms |
| 64 | 5854 | 5838 | 10.7 ms | 10.8 ms | 27.1 ms | 21.7 ms |

## Tests

- `raft/storage_tests.rs` runs openraft's log storage suite against the journal, once with entries in
  memory and once with entries read from the file. It leaves out the cases for membership changes and
  snapshot installation.
- `tests/raft_quorum_tests.rs` and `tests/raft_tests.rs` hold the behaviour tests of the previous engine.
- `tests/raft_journal_tests.rs` covers journals of the previous engine and storage faults.
