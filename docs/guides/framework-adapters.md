# Framework Adapters (LangGraph, CrewAI, OpenAI & Claude Agents)

Chaski acts as the durable **event-driven substrate, shared GraphRAG memory, and Zero-Trust guardrail layer** underneath any agent framework. Ready-to-use adapters live in `examples/adapters/`.

## LangGraph (`langgraph_chaski_adapter.py`)

Use `ChaskiLangGraphAdapter` to retrieve Hybrid GraphRAG context from `ChaskiDB`, persist graph node transitions onto durable streams, and feed lessons back into episodic memory:

```python
from examples.adapters.langgraph_chaski_adapter import ChaskiLangGraphAdapter

chaski = ChaskiLangGraphAdapter("http://127.0.0.1:8080", agent_id="agent:triage-graph")
ctx = chaski.retrieve_context("enterprise PIX refund SLA", top_k=3)
chaski.emit_state_transition("thread-42", "classify", {"priority": "P1"})
chaski.record_lesson(5, "Always check idempotency key before retrying PIX payout.")
```

## CrewAI (`crewai_chaski_adapter.py`)

Use `ChaskiCrewAdapter` for shared `ChaskiDB` knowledge across crew roles, prioritized task handoff with anti-starvation aging, and SLA Goal Watchdogs:

```python
from examples.adapters.crewai_chaski_adapter import ChaskiCrewAdapter

crew_bus = ChaskiCrewAdapter("http://127.0.0.1:8080")
crew_bus.watch_crew_goal("Deliver Q4 risk audit", deadline_ms=120_000)
crew_bus.share_knowledge("finding-1", "Q4 Variance", "FX exposure rose 3.2% in LatAm.")
crew_bus.handoff_task({"task": "draft_summary", "ref": "finding-1"}, priority=8)
```

## OpenAI Agents SDK & Claude Agent SDK (`openai_agents_mcp_adapter.py`)

Point any MCP-compatible agent at `http://127.0.0.1:8080/mcp` with `x-chaski-agent-id` to get automatic **Policy-as-Code Tool Sandboxing** (`403` deny) and **Action-Bound Auto-HITL Escalation** (`202` `hitl_approval_required`):

```python
from examples.adapters.openai_agents_mcp_adapter import ChaskiMcpAgentAdapter

mcp = ChaskiMcpAgentAdapter("http://127.0.0.1:8080", agent_id="agent:billing-v1")
tools = mcp.list_tools()  # 21 native tools + upstream proxies
status, res = mcp.call_tool("chaski.publish_event", {"stream": "payouts", "amount_usd": 1200.0})
# status == 202 -> {"result": {"status": "hitl_approval_required", "approval_id": "..."}}
```
