const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createRouter } = require("..");
const { createCluster, createFakeClock, buildLinkKey, defaults } = require("../../../contracts");
const entry = require("../../../contracts/fixtures/entry.json");
const { key } = entry;

async function setup(t) {
  const clock = createFakeClock(1000);
  const cluster = createCluster({ deps: { clock } });
  const router = createRouter({ deps: { cluster, clock, random: () => 0.99 } });
  t.after(() => router.close());
  await cluster.writeIfFresh(key, entry, 10000);
  return { clock, cluster, router };
}

test("0→1→2→2→1→0 spans distinct masters, avoids redundant writes and permits reheating", async t => {
  const { router, cluster, clock } = await setup(t);
  clock.advance(3000);
  const write = t.mock.method(cluster, "writeIfFresh");
  const owner = await cluster.getSlotOwner(key);
  let old = [];
  for (const level of [0, 1, 2, 2, 1, 0]) {
    const route = await router.reconcile(key, level);
    assert.equal(route.level, level);
    assert.equal(route.copies.length, level);
    const nodes = new Set([owner.nodeId]);
    for (const copy of route.copies) {
      assert.equal((await cluster.getSlotOwner(copy.key)).nodeId, copy.nodeId);
      nodes.add(copy.nodeId);
      assert.deepEqual(await cluster.read(copy.key), entry);
      assert.equal(cluster.remainingTtlMs(copy.key), 7000);
    }
    assert.equal(nodes.size, level + 1);
    for (const copy of old.slice(level)) assert.equal(await cluster.read(copy.key), null);
    old = route.copies;
  }
  assert.equal(write.mock.callCount(), 2);
  const { copies } = await router.reconcile(key, 2);
  clock.advance(7000);
  for (const copy of copies) assert.equal(await cluster.read(copy.key), null);
  assert.equal((await router.reconcile(key, 2)).level, 0);
});

test("repair a missing copy and move a collocated one after slot migration", async t => {
  const { router, cluster } = await setup(t);
  const route = await router.reconcile(key, 2);
  const first = route.copies[0].key;
  cluster.discardCopy(first);
  assert.deepEqual(await router.reconcile(key, 2), route);
  assert.deepEqual(await cluster.read(first), entry);
  const lookup = cluster.getSlotOwner;
  cluster.getSlotOwner = k => lookup(k === first ? key : k);
  const moved = await router.reconcile(key, 2);
  assert.equal(moved.level, 2);
  assert.equal(await cluster.read(first), null);
  assert.equal(new Set([(await lookup(key)).nodeId, ...moved.copies.map(c => c.nodeId)]).size, 3);
});

test("bounded salt search degrades to one or zero copies and rejected writes stay hidden", async t => {
  const { router, cluster } = await setup(t);
  let calls = 0;
  cluster.getSlotOwner = async k => {
    calls++;
    return { nodeId: k === key ? "m1" : "m2" };
  };
  assert.equal((await router.reconcile(key, 2)).level, 1);
  assert.equal(calls, 2 + defaults.router.saltAttempts);
  cluster.getSlotOwner = async () => ({ nodeId: "m1" });
  assert.equal((await router.reconcile(key, 2)).level, 0);
  cluster.getSlotOwner = async k => ({ nodeId: k === key ? "m1" : "m2" });
  cluster.writeIfFresh = async () => false;
  assert.equal((await router.reconcile(key, 1)).level, 0);
  assert.deepEqual(router.routeRead(key), [key]);
});

test("paused v7 write cannot publish after v8, even with another creation already queued", async t => {
  const { cluster, router } = await setup(t);
  const started = Promise.withResolvers(), resume = Promise.withResolvers();
  const write = cluster.writeIfFresh;
  cluster.writeIfFresh = async (...args) => {
    started.resolve(args[0]);
    await resume.promise;
    return write(...args);
  };
  const create = router.reconcile(key, 2);
  const physical = await started.promise;
  const queued = router.reconcile(key, 1);
  const invalidate = router.invalidateReplicas(key, 8);
  resume.resolve();
  assert.equal((await create).level, 0);
  assert.equal((await queued).level, 0);
  assert.deepEqual(await invalidate, { removed: 1, failedKeys: [] });
  assert.equal(await cluster.read(physical), null);
  assert.equal((await router.reconcile(key, 2)).level, 0);
  assert.deepEqual(router.routeRead(key, "random"), [key]);
  await write(key, { ...entry, version: 8 }, 1000);
  assert.equal((await router.reconcile(key, 2)).level, 2);
});

test("a changed source during placement cancels publication before notification arrives", async t => {
  const { cluster, router } = await setup(t);
  const write = cluster.writeIfFresh;
  cluster.writeIfFresh = async (...args) => {
    await write(key, { ...entry, version: 8 }, 5000);
    return write(...args);
  };
  assert.equal((await router.reconcile(key, 1)).level, 0);
  assert.deepEqual(router.routeRead(key, "random"), [key]);
});

test("withdraw synchronously and retry only failed keys using the highest version", async t => {
  const { cluster, router } = await setup(t);
  const { copies } = await router.reconcile(key, 2);
  const bad = copies[1].key;
  const invalidate = cluster.invalidate;
  cluster.invalidate = async (k, v) => {
    assert.deepEqual(router.routeRead(key, "random"), [key]);
    if (k === bad) throw Error("timeout");
    return invalidate(k, v);
  };
  const pending = router.invalidateReplicas(key, 9);
  assert.deepEqual(router.routeRead(key, "random"), [key]);
  assert.deepEqual(await pending, { removed: 1, failedKeys: [bad] });
  cluster.invalidate = invalidate;
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.equal(await cluster.writeIfFresh(bad, { ...entry, version: 8 }, 1000), false);
  assert.deepEqual(await router.invalidateReplicas(key, 9), { removed: 0, failedKeys: [] });
});

test("real adapter surface: cap lifetime at business expiry and invalidate retired copies", async t => {
  const { cluster, router, clock } = await setup(t);
  const ttl = cluster.remainingTtlMs;
  delete cluster.remainingTtlMs;
  delete cluster.discardCopy;
  await cluster.writeIfFresh(key, { ...entry, expiresAt: clock.now() + 900 }, 5000);
  const { copies } = await router.reconcile(key, 1);
  const physical = copies[0].key;
  assert.equal(ttl(physical), 900);
  await router.reconcile(key, 0);
  assert.deepEqual(router.routeRead(key), [key]);
  await router.invalidateReplicas(key, 8);
  assert.equal(await cluster.read(physical), null);
});

test("independent keys progress during slow I/O, same-key tasks recover from rejection, close drains", async t => {
  const { cluster, router } = await setup(t);
  const other = buildLinkKey(null, "other");
  const pause = Promise.withResolvers();
  const read = cluster.read;
  cluster.read = k => k === key ? pause.promise : read(k);
  const blocked = router.reconcile(key, 2);
  const next = router.reconcile(key, 0);
  assert.equal((await router.reconcile(other, 1)).level, 0);
  const closing = router.close();
  pause.reject(Error("unavailable"));
  await assert.rejects(blocked, /unavailable/);
  assert.equal((await next).level, 0);
  await closing;
  await assert.rejects(router.reconcile(key, 1), { code: "UNAVAILABLE" });
});

test("an older notification cannot erase a fresh copy or lose its address for a later delete", async t => {
  const { cluster, router } = await setup(t);
  const { copies } = await router.reconcile(key, 1);
  const physical = copies[0].key;
  assert.equal((await router.invalidateReplicas(key, 6)).removed, 0);
  assert.deepEqual(await cluster.read(physical), entry);
  assert.equal((await router.invalidateReplicas(key, 8)).removed, 1);
  assert.equal(await cluster.read(physical), null);
});

test("one unreachable master does not prevent the healthy copy from serving", async t => {
  const { cluster, router } = await setup(t);
  const { copies } = await router.reconcile(key, 2);
  const read = cluster.read;
  cluster.read = async k => {
    if (k === copies[0].key) throw Object.assign(Error("offline"), { code: "TIMEOUT" });
    return read(k);
  };
  assert.deepEqual((await router.reconcile(key, 2)).copies, [copies[1]]);
  assert.deepEqual(router.routeRead(key, "random"), [copies[1].key, key]);
  cluster.read = read;
  assert.equal((await router.reconcile(key, 2)).level, 2);
});

test("reject malformed input without removing active routes", async t => {
  const { router } = await setup(t);
  await router.reconcile(key, 1);
  await assert.rejects(router.reconcile(key, 3), { code: "INVALID" });
  await assert.rejects(router.invalidateReplicas(key, -1), { code: "INVALID" });
  assert.equal(router.routeRead(key, "random").length, 2);
});
