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

/** Answers each call with the next status of `answers`; the last one stays. */
async function member(t, answers, leader) {
  const calls = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    calls.push(body ? JSON.parse(body).id : undefined);
    const status = answers.length > 1 ? answers.shift() : answers[0];
    res.writeHead(status, status === 503 && leader ? { "chaski-leader": leader } : {}).end("{}");
  });
  await new Promise((ready) => server.listen(0, "127.0.0.1", ready));
  const close = () => new Promise((done) => (server.close(done), server.closeAllConnections()));
  t.after(close);
  return { url: `http://127.0.0.1:${server.address().port}`, calls, close };
}

async function gone(t) {
  const { url, close } = await member(t, [200]);
  await close();
  return url;
}

test("a publication goes to the leader that a member names", async (t) => {
  const leader = await member(t, [202]);
  const other = await member(t, [503]);
  const first = await member(t, [503], `${leader.url}/`);
  const client = new ChaskiClient({ baseUrl: [first.url, other.url, leader.url] });
  await client.publish("orders", "order.created", {}, { id: "e1" });
  await client.publish("orders", "order.created", {}, { id: "e2" });
  assert.deepEqual([first.calls, other.calls, leader.calls], [["e1"], [], ["e1", "e2"]]);
});

test("a publication waits for a new leader and keeps its ID", async (t) => {
  const only = await member(t, [503, 503, 202]);
  const client = new ChaskiClient({ baseUrl: [await gone(t), only.url] });
  await client.publish("orders", "order.created", {});
  assert.equal(only.calls.length, 3);
  assert.equal(new Set(only.calls).size, 1);
});

test("the attempts have a limit", async (t) => {
  const only = await member(t, [503]);
  const client = new ChaskiClient({ baseUrl: [only.url, await gone(t)], retryMs: 500 });
  const failed = await client.publish("orders", "order.created", {}, { id: "e1" }).then(assert.fail, (e) => e);
  assert.equal(failed.eventId, "e1");
  assert.ok(only.calls.length > 1 && only.calls.length < 20, String(only.calls.length));
});

test("a member that does not answer is left after the time limit", async (t) => {
  const silent = createServer(() => {});
  await new Promise((ready) => silent.listen(0, "127.0.0.1", ready));
  t.after(() => (silent.close(), silent.closeAllConnections()));
  const second = await member(t, [202]);
  const baseUrl = [`http://127.0.0.1:${silent.address().port}`, second.url];
  await new ChaskiClient({ baseUrl, timeoutMs: 200 }).publish("orders", "order.created", {});
  assert.equal(second.calls.length, 1);
});

test("other changes are not sent twice", async (t) => {
  const leader = await member(t, [200]);
  const first = await member(t, [503], leader.url);
  const client = new ChaskiClient({ baseUrl: [await gone(t), first.url, leader.url] });
  // The first address was never reached, so the call goes on to the second one.
  await assert.rejects(client.createStream("orders"), { status: 503, leader: leader.url });
  assert.deepEqual([first.calls.length, leader.calls.length], [1, 0]);
  await client.createStream("orders");
  assert.deepEqual([first.calls.length, leader.calls.length], [1, 1]);
});

test("the key goes only to the listed addresses", async (t) => {
  const stranger = await member(t, [202]);
  const second = await member(t, [202]);
  const first = await member(t, [503], stranger.url);
  await new ChaskiClient({ baseUrl: [first.url, second.url], apiKey: "secret" }).publish("orders", "a", {});
  assert.deepEqual([stranger.calls.length, second.calls.length], [0, 1]);
});

test("one address fails at once, as before", async (t) => {
  const only = await member(t, [503]);
  await assert.rejects(new ChaskiClient({ baseUrl: only.url }).publish("orders", "a", {}), { status: 503 });
  assert.equal(only.calls.length, 1);
  assert.throws(() => new ChaskiClient({ baseUrl: [] }));
});
