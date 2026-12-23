# Stream forks

A fork is a private copy of a stream that starts with its history. An agent can
try a plan on it, or replay a decision from an earlier point, while consumers
of the source see nothing. The result is then promoted to the source, or thrown
away.

```sh
# 1. Fork "orders" for one hour. Add "at_sequence" to branch from an earlier event.
curl -X POST localhost:8080/admin/v1/streams/default/orders/forks \
  -H 'content-type: application/json' -d '{"name": "try-discount", "ttl_seconds": 3600}'

# 2. Let the agent publish to "try-discount" as to any other stream.

# 3. Add its new events to "orders".
curl -X POST localhost:8080/admin/v1/streams/default/try-discount/promote
```

Before the promotion, compare the two streams with `chaski_eval_compare` or
`/admin/v1/evals/compare`. MCP clients use `chaski_fork_stream` and
`chaski_promote_fork`. There, a fork lives for one hour unless the call says
otherwise.

## What a fork contains

- All events up to the fork point, with their sequences and IDs. Publishing an
  inherited ID again is recognized as a duplicate while the source exists.
- The configuration of the source, its schemas and its personal data rules.
- No consumer groups and no scheduled events.

Closed log segments are shared on disk through hard links. Only the last
segment is copied, at most about 64 MiB per partition. Deleting the source or
applying its retention does not affect the fork.

## Promotion

- A promotion adds all new events of the fork in one append, in order.
- It is refused with 409 if the source received other events since the fork
  point. Fork again and repeat the work on the current state.
- Repeating it adds only what is missing. If the machine stops during a
  promotion, some of the events may be stored. Promote again to complete it.
- It is limited to 1,000 events and 16 MiB, and to streams with one partition.

A promotion covers events only. It cannot undo a tool call the agent made in
the meantime. Keep such calls behind an approval or a saga.

## Permissions

| Operation | On the source | On the fork |
|---|---|---|
| Fork | `subscribe` | `create_stream` |
| Promote | `publish`, for each event type | `subscribe` |

With enforcement on, agents cannot create streams, so they cannot fork either.
Allow it by name:

```json
{"rule": {"id": "agents-may-fork", "effect": "allow", "subjects": ["agent:*"],
  "actions": ["create_stream"], "namespaces": ["*"], "streams": ["try-*"],
  "event_types": ["*"]}}
```

A rule that hides the source by name does not cover its forks. Give forks a
common prefix and write rules for it.

Encrypted, internal (`_...`) and quorum streams cannot be forked.

## Related research

The operations follow
[AgileLog (SOSP 2026)](https://arxiv.org/abs/2604.14590), which adds forks and
promotion to a shared log for agents. Chaski implements the isolated kind of
fork. A fork that keeps following its source is not supported.
