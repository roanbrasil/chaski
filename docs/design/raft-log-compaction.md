# Raft log compaction and snapshot transfer

> **Superseded.** This describes the engine Chaski had before openraft. Its measurements and the
> reasoning about snapshots are kept for reference. For the current state see
> [Consensus with openraft](raft-openraft.md).

Status: steps 1 and 2 implemented (#246, and the compaction PR stacked on it); 3 to 5 are proposals. Items marked **[medido]** were measured on this code; **[código]** were read in
`crates/chaski-log/src/raft.rs` and `raft/{durable,snapshot}.rs`; **[proposta]** are design choices.

## What the code does today

- **[código]** `RaftState::log` is a `Vec<Arc<RaftEntry>>` holding every entry since index 1,
  payloads included. Nothing removes entries from it.
- **[código]** `RaftNode::checkpoint` moves up to 256 applied entries from the JSON journal to
  binary pages. It changes the on-disk format only; the in-memory log keeps the entries
  ("Retains in-memory commands for follower catch-up").
- **[código]** A lagging or new follower catches up because `sync_peer` resends from
  `next_index`, down to index 1, in batches of `max_batch_entries`. Test:
  `lagging_follower_catches_up_in_bounded_batches`.
- **[código]** Entries are addressed by position (`index - 1`) in `term_at`, `handle_append_entries`,
  `sync_peer`, `apply_entries`, `persist`, `flush_leader` and `restore_applied`.

## Measurement

`memory_of_the_log_grows_with_the_entries_it_keeps` (ignored test in `raft_quorum_tests.rs`),
three nodes in one process, one 1 KiB record per entry, no fsync:

| entries | `log_len` | RSS growth |
|---|---|---|
| 4 000 | 4 000 | 7 MiB |
| 8 000 | 8 000 | 13 MiB |
| 12 000 | 12 000 | 19 MiB |
| 16 000 | 16 000 | 27 MiB |
| 20 000 | 20 000 | 32 MiB |

**[medido]** Growth is linear (about 1.6 KiB of RSS per 1 KiB entry) and `log_len` equals the
number of entries written: nothing is released. In this test the three nodes share the same
`Bytes` buffers, so a real cluster, where each machine holds its own copy, would grow at least
as fast per node. This is a lower bound for one node, not a prediction for production.

## Why snapshots alone are not enough

Dropping applied entries from memory is not safe by itself, because recovery rebuilds state from
the log:

- **[código]** `restore_applied` recomputes the dedup table (`seen`) and each partition's next
  sequence by walking the whole log. With a compacted prefix, a retried append whose key lives
  in the dropped prefix would be stored twice, and sequence cursors would restart at 1.
- **[código]** `snapshot::restore` requires pages to start at index 1 and be contiguous.
- **[código]** A leader that has dropped entries cannot serve a peer whose `next_index` is below
  its base. Today that case does not exist.

## Proposal

1. **[proposta]** Add `base_index` and `base_term` to `RaftState`; replace positional
   addressing by one helper, `pos(index) = index - base_index - 1`.
2. **[proposta]** Persist, with the snapshot, the state that the dropped prefix contributed:
   the dedup table and the next sequence of every `(stream, partition)`. Recovery starts from
   this state and replays only entries above `base_index`.
3. **[proposta]** Compact only up to `min(last_applied, durable_index, safe_index)` where
   `safe_index` is the lowest `match_index` over all members, sent by the leader in
   `AppendEntries` (new field with `#[serde(default)]`, so old peers keep working). A dead peer
   holds compaction back, so the in-memory log is bounded only while the cluster is healthy.
4. **[proposta]** Gate it behind `RaftTiming::retain_entries: Option<u64>`, default `None`
   (today's behaviour), so a wiped node can still rejoin by replay until step 5 exists.
5. **[proposta]** `InstallSnapshot` RPC for a peer behind `base_index`: the broker's stores are
   the state machine, so the snapshot is a stream of `(dedup table, sequences, base term)` plus
   the segment files up to `base_index`. Needs a separate design for the segment transfer.

## Status of steps 3 and 4

Implemented: `RaftTiming::retain_entries` (default `None`, so nothing changes unless set) and
`AppendEntriesRequest::safe_index` (`#[serde(default)]`, `0` from a leader that does not send it).

- **[código]** The leader sends the lowest `match_index` over its peers (`0` while any peer has not
  answered since the election). After each commit a node drops entries up to
  `min(safe_index, last_applied) - retain_entries`, and only when at least `retain_entries`
  entries go at once, so a journal write removes a batch. The log can hold up to about twice
  `retain_entries` entries.
- **[código]** A peer that is down or has never answered keeps `safe_index` at `0`, so no node
  compacts. This is the intended trade: the memory bound holds only while the cluster is healthy.
- **[código]** Compaction runs inside the append path while the node's state is locked, as
  `compact_through` already did. It is best effort: a failure leaves the log as it is.
- **[proposta]** Not measured: the latency that a compaction write adds to an `AppendEntries`
  reply. Measure it before enabling the option in a latency-sensitive deployment.
- **Still open (step 5):** a member that loses its journal after a compaction cannot be caught up,
  because the leader no longer has the entries it would replay. Do not set `retain_entries` where
  members can be wiped until `InstallSnapshot` exists.

## Order and tests

Steps 1 and 2 first, with `retain_entries = None` proving no behaviour change, then 3 and 4
with tests for: restart after compaction keeps dedup keys and sequences, a retried append
after compaction is stored once, a follower that lags behind `safe_index` blocks compaction,
and a wiped follower is still caught up while `retain_entries` is unset. Step 5 last.
