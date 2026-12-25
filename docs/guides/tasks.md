# Agent tasks

A task sent over A2A (`POST /a2a/v1/message:send`) or `POST /admin/v1/tasks` goes to a registered agent that offers the skill and has a free slot.

## Receive work

The agent reads the stream `agent.<agent_id>.tasks` in its namespace, with a consumer group. The broker creates the stream with the first task. In the stream name, `/`, `\` and `%` in the agent ID are written `%2F`, `%5C` and `%25`.

| Event type | Meaning |
|---|---|
| `chaski.task.assigned` | New work. The payload has `task_id`, `capability`, `input` and `deadline_ns`. |
| `chaski.task.steered` | A further message or a steering signal, in `signal`. |
| `chaski.task.approved` | A person approved an action. `approval` has its name, arguments and ID. |
| `chaski.task.denied` | A person refused the action, or nobody decided in time. The task has failed. |
| `chaski.task.canceled` | Stop. The payload has the `reason`. |

Delivery is at least once, so use `task_id` to recognize a repetition.

## Report the outcome

```bash
curl -X POST "$CHASKI/admin/v1/tasks/$TASK_ID/transition" \
  -H "Authorization: Bearer $AGENT_KEY" -H 'Content-Type: application/json' \
  -d '{"state": "COMPLETED", "result": {"ok": true}}'
```

Use `REJECTED` to refuse the task, `FAILED` with an `error` when it went wrong, and `INPUT_REQUIRED` to ask the caller for more. On a closed broker the key must have the subject `agent:<agent_id>` of the assigned agent.

The first final state wins. It frees the slot and sends one final event to A2A subscribers and push webhooks. A later transition gets 409.

An agent may report the outcome as soon as it receives the task.

## Actions that need approval

When a sandbox policy holds back an MCP `tools/call`, the answer has the status `hitl_approval_required` and an `approval_id`, and nothing runs. After a person approves it, the agent repeats the call with the same arguments, and the tool runs once. The next identical call asks again.

- The approval belongs to one agent, tool and set of arguments. Repeating the call before the decision returns the same request.
- With the header `x-chaski-task-id`, the approval is attached to that task. Without it, the broker creates a task for the call, which ends with the result of the tool.
- The decision has a deadline of five minutes. A task created for the call has five more minutes to run it.
- The approval is recorded as used before the tool runs. If the broker dies in between, the action may not have happened, and has to be approved again. For actions with external effects, use the [action ledger](action-ledger.md).
- Clients that send `MCP-Protocol-Version` get this answer as a tool error with HTTP 200, others with HTTP 202.

## Send again safely

Give each A2A message a `messageId`. Sending the same message again returns the same task. Set `taskId` to add a message to a task that has not finished.

## Restarts and limits

- Every change is appended to `_sys.tasks` in the namespace of the task, then takes effect. Tasks and approvals are rebuilt from it at startup. If the broker died before it could tell the agent about the last change, it does so then. The history contains task inputs and approval arguments, so restrict who may read it.
- The history follows the background disk sync, like other streams. A process crash loses nothing. A power loss can lose the last few milliseconds.
- A task with a history record that this version cannot read is left out at startup, with an error in the log.
- Push webhook settings are not stored. Set them again after a restart.
- Versions before this one keep tasks in memory only. After a rollback they do not show these tasks, which return with the next upgrade.
- Agents are not stored. They register again after a restart, and report running work with `in_flight` in their heartbeat.
- A task that no agent could take stays `SUBMITTED`. It is not assigned later, so set a deadline. An A2A stream for it closes after that first status.
- The history is not compacted or expired. In a cluster, a new leader does not load the tasks of the previous one until it restarts.

[Agent features: what works and what is missing](agent-scope.md) lists the limits of memory, routing and observability.
