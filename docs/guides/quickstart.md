# Quickstart & SDKs

Launch a full Chaski node locally with zero external dependencies, then interact with it via **Python**, **TypeScript**, or **curl**.

## 1. Run the Broker

```bash
cargo run --release -p chaski-cli -- server \
  --data-dir ./chaski-data \
  --http-addr 127.0.0.1:8080 \
  --grpc-addr 127.0.0.1:9090
```

Built-in endpoints immediately available:

- **Web Console**: `http://127.0.0.1:8080/ui`
- **Interactive OpenAPI 3.1 Docs**: `http://127.0.0.1:8080/docs` (API reference)
- **AsyncAPI 3.0**: `http://127.0.0.1:8080/asyncapi.json`
- **LLMAPI / `llms.txt` / `AGENTS.md`**: `/llmapi.json`, `/llms.txt`, `/AGENTS.md`
- **CSA/OWASP AgBOM**: `http://127.0.0.1:8080/agbom.json`
- **Prometheus Metrics**: `http://127.0.0.1:8080/metrics`

---

## 2. Publish & Consume Events

=== "Python SDK"

    ```python
    from chaski import ChaskiClient

    client = ChaskiClient("http://127.0.0.1:8080")
    client.create_stream("orders", partitions=2)

    client.publish(
        "orders",
        "order.created",
        {"order_id": "ord-42", "amount": 250.0},
        partition_key="ord-42",
    )

    events = client.read_events("orders", limit=10)
    print(events)
    ```

=== "TypeScript SDK"

    ```ts
    import { ChaskiClient } from "@chaski/sdk";

    const client = new ChaskiClient({ baseUrl: "http://127.0.0.1:8080" });
    await client.createStream("orders", { partitions: 2 });

    await client.publish(
      "orders",
      "order.created",
      { order_id: "ord-42", amount: 250.0 },
      { partitionKey: "ord-42" },
    );

    const { events } = await client.readEvents("orders", { limit: 10 });
    console.log(events);
    ```

=== "curl"

    ```bash
    curl -X POST http://127.0.0.1:8080/admin/v1/streams \
      -H "Content-Type: application/json" \
      -d '{"namespace":"default","name":"orders","partitions":2,"schemaless":true}'

    curl -X POST http://127.0.0.1:8080/v1/namespaces/default/streams/orders/events \
      -H "Content-Type: application/json" \
      -d '{"event_type":"order.created","partition_key":"ord-42","payload":{"order_id":"ord-42","amount":250}}'
    ```

---

### Try again without duplicates

A connection can break after the event was stored but before the answer arrived. The broker stores an event ID once per stream. The SDKs make an ID before they send the event, and every error has it. Use it to publish the same event again:

=== "Python SDK"

    ```python
    try:
        client.publish("orders", "order.created", order)
    except Exception as error:
        client.publish("orders", "order.created", order, event_id=error.event_id)
    ```

=== "TypeScript SDK"

    ```ts
    import type { PublishError } from "@chaski/sdk";

    try {
      await client.publish("orders", "order.created", order);
    } catch (error) {
      await client.publish("orders", "order.created", order, { id: (error as PublishError).eventId });
    }
    ```

If the program itself can stop between the attempts, make the ID from the fact, such as `order-42-created`. An agent that starts again then arrives at the same ID. The same ID with another payload is refused with status 409.

### Read a whole stream

One request returns at most 500 events. To read on, follow the cursor. The SDKs do it for you:

=== "Python SDK"

    ```python
    for event in client.iter_events("orders"):
        print(event["id"])
    ```

=== "TypeScript SDK"

    ```ts
    for await (const event of client.iterEvents("orders")) {
      console.log(event.id);
    }
    ```

=== "curl"

    ```bash
    curl "http://127.0.0.1:8080/v1/namespaces/default/streams/orders/events?limit=500"
    # {"events":[...],"next_cursor":"0:12,1:5","has_more":true}
    curl "http://127.0.0.1:8080/v1/namespaces/default/streams/orders/events?limit=500&cursor=0:12,1:5"
    ```

Go on while `has_more` is true, even after an empty page: its events may have expired. After the last page, the same cursor returns the events published later. Do not compute `from_sequence` from a page. Sequences count within each partition, so events would be missed or repeated.

The events of one partition come in the order of the log, even if their times are not in that order. The partitions of a page are mixed by time.

## 3. Native MCP & A2A Discovery

Chaski exposes **25 native MCP tools** over stateless Streamable HTTP (`/mcp`) and an **A2A v1.0 Agent Card** (`/.well-known/agent-card.json`):

```bash
# List native MCP tools
curl -X POST http://127.0.0.1:8080/mcp \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'

# Fetch A2A v1.0 Agent Card
curl http://127.0.0.1:8080/.well-known/agent-card.json
```

### Protocol versions

| Protocol | Version | How a client selects it |
|---|---|---|
| MCP | `2026-07-28` | `MCP-Protocol-Version` header or `io.modelcontextprotocol/protocolVersion` in `_meta` |
| MCP | `2025-11-25` | `initialize`, then the `MCP-Protocol-Version` header |
| A2A | `1.0` | `A2A-Version` header |
| A2A | `0.3` | `A2A-Version` header |

A request that names no version is accepted. MCP requests in another version are refused with HTTP 400 and JSON-RPC error `-32022`, which lists the supported versions. `initialize` never fails on the version: it answers with `2025-11-25`, and the client decides whether to continue. A2A requests in another version are refused with JSON-RPC error `-32009` on `/a2a`, and with HTTP 400 and the reason `VERSION_NOT_SUPPORTED` on every `/a2a/v1/*` route.
