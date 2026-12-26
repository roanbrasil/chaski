# Cluster snapshots

A quorum member can write everything it applied, up to one position of the Raft log, into a package while the cluster serves requests. A member started from the package continues from that position. Use it to start a whole cluster again, or to replace a member that lost its disk.

This is for clusters started with `CHASKI_CLUSTER_QUORUM=true`. For a standalone broker, follow the [offline recovery drill](runtime.md#offline-recovery-drill). `chaski snapshot` is another command: it exports the events of one stream.

## What a package holds

| Included | Left out |
|---|---|
| Events, streams, deduplication receipts | Data keys of personal fields |
| Consumer cursors, leases and acknowledgement receipts | A master key that Chaski generated |
| API keys (as hashes), access rules, policies and stream grants | Whatever else [stays on one node](enterprise-readiness.md) |
| Schemas, action ledger, replicated key-value entries | Configuration and environment variables |
| Webhooks, schedules, pipes, AI Gateway keys and other registrations | |

**A package cannot decrypt personal fields.** Their data keys never leave the member that made them, so that crypto shredding destroys the only copy. If every member is replaced, fields that were encrypted before are unreadable, unless the original data directories still exist.

**A package is as sensitive as the data directory.** It holds every event, and registrations with their secrets, which are readable if no master key is configured. Only its owner can read it. The hashes in it detect damage, not a deliberate change.

## Create one

Ask any member, as an administrator:

```sh
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://member-2:8080/admin/v1/cluster/snapshot
```

The answer comes when the package is complete on disk:

```json
{"name":"00000000000000000071-1798290000000",
 "path":"/data/quorum-server-v1/quorum-v1/snapshots/00000000000000000071-1798290000000",
 "node_id":2,"index":71,"term":1,"files":9,"bytes":52194,"paused_ms":3.1}
```

- **Prefer a follower.** The member applies no entries for `paused_ms`. On the leader, every writer waits that long.
- **Copy the package to another disk or host.** It shares the closed segments with the live data through hard links, so it does not survive the loss of the disk.
- **Remove old packages yourself.** Chaski never does, and a package keeps its segments on disk. Deleting the directory does not affect the broker.

## Copy one from another member

```sh
export CHASKI_ADMIN_TOKEN=...
chaski cluster-snapshot fetch --from https://member-2:8080 --out /backup
```

The member writes a new snapshot and sends it. `--name` copies one that exists.

If the connection breaks, the command tries again and goes on from the last byte it has. It gives up after ten attempts in a row without progress. **Run the same command again to continue.** The package appears in `/backup` under its name only when every file matches the manifest. Until then its data is in a directory that starts with `.fetching-`.

The credential and the events cross the network, so use HTTPS or a private network between the hosts.

## Check one

```sh
chaski cluster-snapshot verify /backup/00000000000000000071-1798290000000
```

This reads every file and compares it with the manifest. It fails on a changed, missing or additional file.

## Restore a whole cluster

Everything written after the snapshot is lost. Producers that kept their event IDs can send those events again: events in the snapshot are recognised as duplicates.

1. Put the package on the host of every member.
2. Stop every member. Give each an empty data directory, and keep the old ones.
3. On each member, restore **the same package**, with the `CHASKI_CLUSTER_NODE_ID` and `CHASKI_CLUSTER_PEERS` that the server uses:

    ```sh
    chaski cluster-snapshot restore /backup/00000000000000000071-1798290000000 --data-dir /data
    ```

4. Start every member with the same Chaski version and the same master key as before.

The command refuses a damaged package, a cluster with other member IDs, and a directory that already holds a quorum member. It changes nothing then.

An enforcing cluster that relied on a generated master key refuses new personal fields after the restore, until you set `CHASKI_MASTER_KEK_FILE` or `CHASKI_MASTER_KEK_B64`.

## Replace one member

A member that lost its disk may have been one of the few that held an acknowledged event. Until the others hold everything, losing or restarting one of them **can lose acknowledged events**.

1. Keep the lost member stopped and all others running.
2. Ask the leader for `GET /admin/v1/cluster/status`. Continue only when `match_index` of **every running member** is at least `commit_index`. From then on, the running members hold all acknowledged events.
3. Copy a new snapshot from a running member to the new disk with `chaski cluster-snapshot fetch`.
4. Restore it there with the ID of the lost member, as described above, and start the member.
5. Restart the leader, once `match_index` still passes the check of step 2 for the members that were never lost. The old leader remembers what the lost disk held and does not send it again. The leader elected next does.
6. Wait until `last_applied` of the replaced member reaches `commit_index` of the leader. Only then can the cluster lose another member.

## Limits

- A member takes a snapshot only through `restore`, before it starts. A member that is behind and needs entries that were removed from the log does not fetch one by itself.
- Nothing removes old log entries by itself, so a package does not make the log smaller.
- Automated tests cover members in one process, not separate hosts.
