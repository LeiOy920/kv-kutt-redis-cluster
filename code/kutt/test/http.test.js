const { test, before, after } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const express = require("express");
const { once } = require("node:events");
const { defaults, createFakeBus, createFakeClock } = require("../../contracts");
const { createRuntime } = require("../server/kv/runtime");
const { paths, auth } = defaults;
const db = require("./sqlite");
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "kutt-t1-"));
Object.assign(process.env, { KV_RESULTS_DIR: dir, KV_ADMIN_TOKEN: "admin-test", KV_INTERNAL_TOKEN: "peer-test" });
const app = require("../server/server");
const runtime = require("../server/kv");
const admin = { [auth.adminHeader]: process.env.KV_ADMIN_TOKEN };
const internal = { [auth.internalHeader]: process.env.KV_INTERNAL_TOKEN };
let http, server;

async function listen(app) {
  const server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const base = "http://127.0.0.1:" + server.address().port;
  async function request(url, method = "GET", body, headers) {
    return fetch(base + url, {
      method, redirect: "manual", headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify(body)
    });
  }
  return { server, request };
}

before(async () => {
  await db.migrate.latest(require("../knexfile").migrations);
  ({ server, request: http } = await listen(app));
});
after(async () => {
  server?.close();
  await runtime.close();
  await db.destroy();
  fs.rmSync(dir, { recursive: true, force: true });
});

test("Kutt mounts metrics and guarded control routes before custom homepage and wildcard", async () => {
  const snapshot = await (await http(paths.metrics)).json();
  assert.equal(snapshot.instanceId, "A");
  const config = await (await http(paths.config)).json();
  assert.deepEqual(config, defaults.config);
  assert.equal((await http(paths.config, "PUT", config)).status, 403);
  assert.equal((await http(paths.config, "PUT", {}, admin)).status, 400);
  assert.equal((await http(paths.config, "PUT", config, admin)).status, 200);
  assert.equal((await http(paths.config, "PUT", config, admin)).status, 409);
  for (const url of [paths.hot, paths.routes]) {
    assert.equal((await http(url)).status, 403);
    assert.deepEqual((await (await http(url, "GET", undefined, internal)).json()).items, []);
  }
  assert.equal((await http(paths.invalidate, "POST", {}, internal)).status, 400);
  const event = require("../../contracts/fixtures/commit-rename.json");
  assert.equal((await http(paths.invalidate, "POST", event, internal)).status, 200);
  assert.equal((await http("/nonexistent")).headers.get("location"), "/404");
  const previous = (await (await http(paths.metrics)).json()).totals.since;
  assert.equal((await http(paths.reset, "POST", {}, internal)).status, 200);
  const current = await (await http(paths.metrics)).json();
  assert.ok(current.totals.since > previous);
  assert.equal(current.requests, 0);
});

test("normal authenticated Kutt edit propagates preallocated event ID and commit versions", async () => {
  const [user] = await db("users").insert({
    email: "http@example.org", password: "test", apikey: "test-key", verified: true
  }, "*");
  const [link] = await db("links").insert({ address: "before", target: "https://example.org", user_id: user.id }, "*");
  const response = await http("/api/v2/links/" + link.uuid, "PATCH", { address: "after" },
    { "x-api-key": user.apikey, [auth.eventIdHeader]: "E6-id" });
  assert.equal(response.status, 200);
  const event = JSON.parse(Buffer.from(response.headers.get("X-KV-Commit"), "base64url"));
  assert.equal(event.eventId, "E6-id");
  assert.equal(event.op, "rename");
  assert.deepEqual(event.keys.map(v => v.key), ["link:default:before", "link:default:after"]);
  assert.equal((await http(paths.reset, "POST", {}, internal)).status, 200);
  assert.equal((await runtime.sql.readLinkWithVersion(null, "after")).version, 1);
});

test("E4 files contain only the active interval, reject traversal and prevent overwrites", async () => {
  const run = { action: "start", runId: "E4-r1", experiment: "E4" };
  for (const runId of ["../escape", "a/b", "..\\escape", "E:drive", "a.b", ""]) {
    assert.equal((await http(paths.run, "POST", { ...run, runId }, internal)).status, 400);
  }
  const config = runtime.getConfig();
  await runtime.applyConfig({ ...config, replicas: "fixed", fixedKeys: ["link:default:window"], fixedCount: 1 });
  await db("links").insert({ address: "window", target: "https://example.org/secret" });
  for (let i = 0; i < 4; i++) await http("/window");
  assert.equal((await http(paths.run, "POST", run, internal)).status, 200);
  await runtime.tick();
  await http("/window");
  await http("/window");
  assert.equal((await http(paths.run, "POST", { ...run, action: "stop" }, internal)).status, 200);
  await http("/window");
  const file = name => fs.readFileSync(path.join(dir, run.runId, name), "utf8");
  assert.equal(file("sources-A.csv"), "key,original,copy\nlink:default:window,1,1\n");
  const events = file("events-A.jsonl");
  assert.equal(JSON.parse(events).action, "create");
  assert.ok(!events.includes("secret"));
  assert.notEqual((await http(paths.run, "POST", run, internal)).status, 200);
});

test("experiment mode is required even without configured tokens", async t => {
  const local = createRuntime({ env: {} });
  const app = express();
  local.register(app);
  const { server, request } = await listen(app);
  t.after(async () => { server.close(); await local.close(); });
  assert.equal((await request(paths.config, "PUT", defaults.config, admin)).status, 403);
  assert.equal((await request(paths.dropNext, "POST", { eventId: "one" }, internal)).status, 403);
});

test("drop-next on B skips exactly the armed notification and reconnects after a switch", async t => {
  const bus = createFakeBus(), clock = createFakeClock(20000);
  const entry = require("../../contracts/fixtures/entry.json");
  const config = { ...defaults.config, cache: "lru" };
  const local = createRuntime({
    env: { KV_INSTANCE_ID: "B", KV_EXPERIMENT_MODE: "1", KV_INTERNAL_TOKEN: "peer-test" },
    config, deps: { bus, clock, readLinkWithVersion: async () => entry }
  });
  const app = express();
  app.use(express.json());
  local.register(app);
  const { server, request } = await listen(app);
  t.after(async () => { server.close(); await local.close(); });
  await local.start();
  await local.applyConfig(config);
  await local.resolve({ address: "abc" });
  const event = { eventId: "drop", op: "update", source: "A", committedAt: 20000,
    keys: [{ key: entry.key, version: 8 }] };
  assert.equal((await request(paths.dropNext, "POST", event)).status, 403);
  assert.equal((await request(paths.dropNext, "POST", { eventId: event.eventId }, internal)).status, 200);
  await bus.publish(event);
  assert.equal(local.getSnapshot().l1.size, 1);
  await bus.publish({ ...event, eventId: "next" });
  assert.equal(local.getSnapshot().l1.size, 0);
});

test("B uses the authenticated HTTP peer to fetch routes and withdraw A's replicas on commit", async t => {
  const entry = require("../../contracts/fixtures/entry.json");
  const { createCluster } = require("../../contracts");
  const clock = createFakeClock(40000);
  const cluster = createCluster({ deps: { clock } });
  const config = { ...defaults.config, replicas: "fixed", fixedKeys: [entry.key], fixedCount: 1 };
  const env = { KV_EXPERIMENT_MODE: "1", KV_INTERNAL_TOKEN: "internal-test" };
  const deps = { clock, cluster, readLinkWithVersion: async () => entry };
  const a = createRuntime({ config, deps, env });
  const app = express();
  app.use(express.json());
  a.register(app);
  const { server } = await listen(app);
  const b = createRuntime({ config, deps, env: {
    ...env, KV_INSTANCE_ID: "B", KV_PEER_URL: "http://127.0.0.1:" + server.address().port
  } });
  t.after(async () => { server.close(); await b.close(); await a.close(); });
  await cluster.writeIfFresh(entry.key, entry, 60000);
  await a.tick();
  await b.tick();
  const physical = b.routes().items[0].copies[0].key;
  assert.ok(await cluster.read(physical));
  clock.advance(3001);
  await b.resolve({ address: "abc" });
  assert.deepEqual(b.routes().items, []);
  await b.afterCommit("delete", [{ key: entry.key, version: 8 }]);
  assert.deepEqual(b.pending(), []);
  assert.deepEqual(a.routes().items, []);
  assert.equal(await cluster.read(physical), null);
  assert.equal(await cluster.read(entry.key), null);
});

test("B logs detector transitions without exporting the target or non-E4 counts", async t => {
  const entry = require("../../contracts/fixtures/entry.json");
  const clock = createFakeClock(20000);
  const local = createRuntime({
    config: { ...defaults.config, detector: "sliding" },
    env: { KV_EXPERIMENT_MODE: "1", KV_INSTANCE_ID: "B", KV_RESULTS_DIR: dir },
    deps: { clock, readLinkWithVersion: async () => entry }
  });
  const app = express();
  app.use(express.json());
  local.register(app);
  const { server, request } = await listen(app);
  t.after(async () => { server.close(); await local.close(); });
  const run = { runId: "E7-r1", experiment: "E7" };
  assert.equal((await request(paths.run, "POST", { ...run, action: "start" })).status, 200);
  for (let i = 0; i < 100; i++) await local.resolve({ address: "abc" });
  clock.advance(1000);
  await local.tick();
  assert.equal((await request(paths.run, "POST", { ...run, action: "stop" })).status, 200);
  const data = fs.readFileSync(path.join(dir, run.runId, "events-B.jsonl"), "utf8");
  assert.equal(JSON.parse(data).event, "enter");
  assert.ok(!data.includes(entry.link.target));
  assert.equal(fs.existsSync(path.join(dir, run.runId, "sources-B.csv")), false);
});
