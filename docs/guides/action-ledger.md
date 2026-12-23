# Action ledger

An agent asks a payment service for a refund, then crashes before it writes
down the answer. Did the refund happen? Deduplicating the event does not help:
skipping it can lose the refund, and running it again can pay twice. The action
ledger keeps that doubt visible until someone has checked.

```sh
# 1. Ask before the action. The intent is on disk before the answer arrives.
curl -X POST localhost:8080/admin/v1/actions/default \
  -H 'content-type: application/json' \
  -d '{"action_id": "refund-order-1042", "tool": "payments.refund",
       "arguments": {"order": 1042, "cents": 500}}'
# {"decision": "execute", "token": "...", "action": {...}}

# 2. Run the refund, then report it with the token.
curl -X POST localhost:8080/admin/v1/actions/default/refund-order-1042/finish \
  -H 'content-type: application/json' \
  -d '{"token": "...", "happened": true, "result": {"refund_id": "r-9"}}'
```

## Decisions

| `decision` | Meaning | What to do |
|---|---|---|
| `execute` | You hold the action | Run it, then call `finish` |
| `wait` | Someone else is running it | Ask again later |
| `use_result` | It happened | Use `action.result` |
| `check` | Its executor never reported | Look in the external system, then call `resolve` |

An action becomes uncertain when `lease_seconds` (60 by default) pass without a
report. List such actions with `GET /admin/v1/actions/default?status=uncertain`.
After the check, settle the action:

```sh
curl -X POST localhost:8080/admin/v1/actions/default/refund-order-1042/resolve \
  -H 'content-type: application/json' \
  -d '{"happened": false, "result": "no refund at the bank"}'
```

With `"happened": false`, the next request may execute it.

## Rules

- Use one `action_id` per business action and the same one in every retry.
  Using it for another tool or other arguments gives 409.
- Report `"happened": false` only if the action certainly did not happen. After
  a timeout, report nothing: the action becomes uncertain by itself.
- Choose a lease longer than the action can take. A check during a slow
  action can miss an effect that arrives later.
- Set `"idempotent": true` only if the external system itself ignores a repeated
  `action_id`. An expired action then runs again without a check.
- Finished actions are kept for 30 days (`retention_seconds`). After that, the
  same ID counts as new. Uncertain actions are kept until settled.
- Arguments are stored only as a hash. Results are stored as sent, up to
  64 KiB, so leave personal data out of them.

## Permissions

With enforcement on, policies treat a request as publishing to the stream
`_actions`, with the tool as the event type. Settling uses the event type
`action.resolved`. To leave that decision to people, deny it to agents:

```json
{"rule": {"id": "humans-settle", "effect": "deny", "subjects": ["agent:*"],
          "actions": ["publish"], "namespaces": ["*"],
          "streams": ["_actions"], "event_types": ["action.resolved"]}}
```

## Limits

The ledger cannot stop an agent that acts without asking. It belongs to one
broker and is not replicated: in a cluster, send all requests for a namespace to
the same node. Each change waits for one disk sync.

MCP clients use `chaski_action_begin`, `chaski_action_finish` and
`chaski_action_resolve`. The Python client has `begin_action`, `finish_action`
and `resolve_action`.
