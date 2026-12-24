import test from "node:test";
import assert from "node:assert/strict";
import { ChaskiClient } from "../dist/index.js";

const baseUrl = process.env.CHASKI_HTTP_ENDPOINT;

test("TypeScript SDK end-to-end against live Chaski server", { skip: !baseUrl }, async () => {
  const client = new ChaskiClient({ baseUrl, agentId: "ts-e2e-agent" });

  const health = await client.healthz();
  assert.equal(health.status, "ok");

  await client.createStream("ts-sdk-events", { schemaless: true });
  const pub = await client.publish("ts-sdk-events", "ts.ping", { hello: "chaski" }, { taskId: "ts-t1" });
  assert.equal(pub.sequence, 1);

  const evs = await client.readEvents("ts-sdk-events");
  assert.equal(evs.events.length, 1);

  const mcp = await client.mcpRpc("server/discover");
  assert.equal(mcp.result.supportedVersions[0], "2026-07-28");

  const card = await client.a2aAgentCard();
  assert.equal(card.protocolVersion, "1.0");

  const topo = await client.topology();
  assert.ok(topo.nodes.some((n) => n.id === "broker:chaski"));
});
