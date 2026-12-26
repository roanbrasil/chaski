import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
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

  await client.createStream("ts-sdk-pages", { schemaless: true, partitions: 4 });
  for (let i = 0; i < 25; i++) {
    await client.publish("ts-sdk-pages", "ts.page", { i }, { partitionKey: `k${i}` });
  }
  const seen = [];
  for await (const e of client.iterEvents("ts-sdk-pages", { pageSize: 4 })) seen.push(e.payload.i);
  assert.deepEqual(seen.sort((a, b) => a - b), Array.from({ length: 25 }, (_, i) => i));

  const mcp = await client.mcpRpc("server/discover");
  assert.equal(mcp.result.supportedVersions[0], "2026-07-28");

  const card = await client.a2aAgentCard();
  assert.equal(card.protocolVersion, "1.0");

  const topo = await client.topology();
  assert.ok(topo.nodes.some((n) => n.id === "broker:chaski"));
});

test("a failed publication names the ID for the next attempt", async (t) => {
  const sent = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    sent.push(JSON.parse(body).id);
    // The first answer is lost on the way, the later ones are errors.
    if (sent.length === 1) return req.socket.destroy();
    res.writeHead(503).end();
  });
  await new Promise((ready) => server.listen(0, "127.0.0.1", ready));
  t.after(() => server.close());
  const client = new ChaskiClient({ baseUrl: `http://127.0.0.1:${server.address().port}` });
  const failure = (opts) => client.publish("orders", "order.created", {}, opts).then(assert.fail, (e) => e);

  const lost = await failure();
  const refused = await failure({ id: lost.eventId });
  const other = await failure();
  assert.match(sent[0], /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  assert.deepEqual(sent, [refused.eventId, lost.eventId, other.eventId]);
  assert.equal(refused.status, 503);
  assert.notEqual(other.eventId, lost.eventId);
});
