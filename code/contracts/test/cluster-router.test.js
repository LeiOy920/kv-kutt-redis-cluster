const test = require("node:test");
const assert = require("node:assert/strict");
const { createFakeClock, createFakeSlotTable, createCluster, createRouter, defaults } = require("..");
const entry = require("../fixtures/entry.json");
const { key } = entry;

test("three masters cover every slot exactly once, with replica metrics", async () => {
  const slotTable = createFakeSlotTable();
  const cluster = createCluster({ deps: { slotTable } });
  let next = 0;
  for (const { start, end } of slotTable.ranges) {
    assert.equal(start, next);
    next = end + 1;
  }
  assert.equal(next, 16384);
  for (const { key, ...owner } of slotTable.samples) assert.deepEqual(await cluster.getSlotOwner(key), owner);
  assert.equal((await cluster.getSlotOwner("123456789")).slot, 0x31c3);
  assert.deepEqual(await cluster.getSlotOwner("a{tag}"), await cluster.getSlotOwner("{tag}b"));
  const masters = await cluster.getMasterNodes();
  assert.deepEqual(masters.map(m => m.nodeId), ["m1", "m2", "m3"]);
  const nodes = await cluster.collectClusterMetrics();
  assert.equal(nodes.length, 6);
  assert.ok(nodes.every(n => n.usedBytes === null && n.readQps === null));
  for (const master of masters) assert.ok(nodes.some(n => n.masterId === master.nodeId));
  await cluster.close();
});

test("version comparison and write are atomic, even across delayed reads and duplicate invalidations", async () => {
  const cluster = createCluster();
  assert.equal(await cluster.read(key), null);
  assert.ok(await cluster.writeIfFresh(key, entry, 10000));
  const paused = await cluster.read(key);
  paused.link.target = "https://example.org/changed";
  assert.deepEqual(await cluster.read(key), entry);
  const fresh = { ...entry, version: 8 };
  assert.deepEqual(await Promise.all([
    cluster.invalidate(key, 8), cluster.writeIfFresh(key, paused, 10000),
    cluster.writeIfFresh(key, fresh, 10000), cluster.invalidate(key, 8), cluster.invalidate(key, 5)
  ]), [true, false, true, false, false]);
  assert.deepEqual(await cluster.read(key), fresh);
  assert.ok(await cluster.invalidate(key, 9));
  assert.equal(await cluster.read(key), null);
  assert.equal(await cluster.writeIfFresh(key, fresh, 10000), false);
  await cluster.close();
});

test("cluster TTL, business expiration, version guard and public-only admission", async () => {
  const clock = createFakeClock(100);
  const cluster = createCluster({ deps: { clock } });
  for (const field of [{ password: "protected" }, { banned: true }]) {
    assert.equal(await cluster.writeIfFresh(key, { ...entry, link: { ...entry.link, ...field } }, 50), false);
  }
  assert.ok(await cluster.writeIfFresh(key, { ...entry, expiresAt: 110 }, 5000));
  clock.advance(10);
  assert.equal(await cluster.read(key), null);
  assert.equal(await cluster.writeIfFresh(key, { ...entry, expiresAt: 110 }, 50), false);
  assert.ok(await cluster.writeIfFresh(key, entry, 90000));
  clock.advance(defaults.cluster.maxTtlMs);
  assert.equal(await cluster.read(key), null);
  assert.equal(await cluster.writeIfFresh(key, { ...entry, version: 6 }, 50), false);
  await cluster.close();
});

test("reconcile creates independent masters, preserves business keys and remaining TTL", async () => {
  const clock = createFakeClock();
  const cluster = createCluster({ deps: { clock } });
  const router = createRouter({ deps: { clock, cluster } });
  assert.deepEqual(await router.reconcile(key, 2), { key, copies: [], level: 0 });
  await cluster.writeIfFresh(key, entry, 10000);
  clock.advance(5000);
  const route = await router.reconcile(key, 2);
  const owner = await cluster.getSlotOwner(key);
  assert.equal(route.level, 2);
  assert.equal(new Set([owner.nodeId, ...route.copies.map(c => c.nodeId)]).size, 3);
  assert.deepEqual(await router.reconcile(key, 2), route);
  for (const copy of route.copies) {
    assert.equal((await cluster.getSlotOwner(copy.key)).nodeId, copy.nodeId);
    assert.deepEqual(await cluster.read(copy.key), entry);
  }
  await router.reconcile(key, 1);
  assert.equal(await cluster.read(route.copies[1].key), null);
  assert.deepEqual(await cluster.read(route.copies[0].key), entry);
  assert.deepEqual(await router.reconcile(key, 2), route);
  clock.set(10000);
  for (const copy of route.copies) assert.equal(await cluster.read(copy.key), null);
  assert.equal((await router.reconcile(key, 0)).level, 0);
  assert.deepEqual(router.routeRead(key), [key]);
  await router.close();
  await cluster.close();
});

test("no publication on failed writes or insufficient masters", async () => {
  const cluster = createCluster();
  await cluster.writeIfFresh(key, entry, 5000);
  cluster.writeIfFresh = async () => false;
  const router = createRouter({ deps: { cluster } });
  assert.equal((await router.reconcile(key, 2)).level, 0);
  let calls = 0;
  cluster.getSlotOwner = async () => { calls++; return { nodeId: "m1", slot: 0 }; };
  assert.equal((await router.reconcile(key, 1)).level, 0);
  assert.equal(calls, 65);
  await router.close();
  await cluster.close();
});

test("route snapshots, primary fallback, latency feedback and cooldown", async () => {
  const clock = createFakeClock();
  const router = createRouter({ deps: { clock, random: () => 0.99 } });
  const items = structuredClone(require("../fixtures/metrics.json").routes);
  const copy = items[0].copies[0].key;
  router.setRoutes(items);
  items[0].copies.length = 0;
  assert.deepEqual(router.routeRead(key), [key]);
  assert.deepEqual(router.routeRead(key), [copy, key]);
  assert.deepEqual(router.routeRead(key, "random"), [copy, key]);
  assert.deepEqual(router.routeRead(key, "latency"), [key]);
  router.recordRead(key, 10, true);
  assert.deepEqual(router.routeRead(key, "latency"), [copy, key]);
  router.recordRead(copy, 1, true);
  assert.deepEqual(router.routeRead(key, "latency"), [copy, key]);
  router.recordRead(copy, 0, false);
  assert.deepEqual(router.routeRead(key, "random"), [key]);
  clock.advance(3000);
  assert.deepEqual(router.routeRead(key, "random"), [copy, key]);
  router.setRoutes([]);
  assert.deepEqual(router.routeRead(key), [key]);
  await router.close();
});

test("same-key operations serialize and failed invalidations are retried after withdrawal", async () => {
  const cluster = createCluster();
  const router = createRouter({ deps: { cluster } });
  await cluster.writeIfFresh(key, entry, 10000);
  const invalidate = cluster.invalidate;
  cluster.invalidate = async () => { throw new Error("unavailable"); };
  const [route, failed] = await Promise.all([router.reconcile(key, 1), router.invalidateReplicas(key, 8)]);
  const copy = route.copies[0].key;
  assert.deepEqual(failed, { removed: 0, failedKeys: [copy] });
  assert.deepEqual(router.routeRead(key), [key]);
  cluster.invalidate = invalidate;
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.equal(await cluster.read(copy), null);
  assert.equal(await cluster.writeIfFresh(copy, entry, 5000), false);
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 0, failedKeys: [] });
  await router.close();
  await cluster.close();
});
