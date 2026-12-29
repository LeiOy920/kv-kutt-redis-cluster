const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createRouter } = require("..");
const { createCluster, createFakeClock, buildLinkKey, defaults } = require("../../../contracts");
const entry = require("../../../contracts/fixtures/entry.json");
const { key } = entry;

function deferred() {
  let resolve, reject;
  const promise = new Promise((ok, fail) => { resolve = ok; reject = fail; });
  return { promise, resolve, reject };
}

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

test("recreating the same physical copy on the leader preserves its cooldown", async t => {
  const { router, clock } = await setup(t);
  const { copies } = await router.reconcile(key, 1);
  const physical = copies[0].key;
  router.recordRead(physical, 50, false);
  await router.reconcile(key, 0);
  clock.advance(1000);
  assert.deepEqual((await router.reconcile(key, 1)).copies, copies);
  assert.deepEqual(router.routeRead(key, "random"), [key]);
  clock.advance(defaults.router.cooldownMs - 1000);
  assert.deepEqual(router.routeRead(key, "random"), [physical, key]);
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
  const started = deferred(), resume = deferred();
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

test("a timed-out v7 write cannot resurrect a retired copy after v8 even with B's stale route", async t => {
  const { router, cluster, clock } = await setup(t);
  const b = createRouter({ deps: { clock, random: () => 0.99 } });
  t.after(() => b.close());
  const write = cluster.writeIfFresh;
  let completeLateWrite;
  cluster.writeIfFresh = async (...args) => {
    completeLateWrite = () => write(...args);
    throw Object.assign(Error("reply lost"), { code: "TIMEOUT" });
  };
  assert.equal((await router.reconcile(key, 1)).level, 0);
  cluster.writeIfFresh = write;
  clock.advance(1000);
  const route = await router.reconcile(key, 1);
  b.setRoutes([route]);
  const physical = route.copies[0].key;
  clock.advance(1000);
  await router.reconcile(key, 0);
  assert.equal(await cluster.read(physical), null);
  await cluster.invalidate(key, 8);
  await router.invalidateReplicas(key, 8);
  assert.equal(await completeLateWrite(), false);
  assert.deepEqual(b.routeRead(key, "random"), [physical, key]);
  assert.equal(await cluster.read(physical), null);
});

test("an older commit on an empty copy cannot hide a pending v7 write from v8", async t => {
  const { router, cluster } = await setup(t);
  const write = cluster.writeIfFresh;
  let late;
  cluster.writeIfFresh = async (...args) => {
    late = () => write(...args);
    throw Object.assign(Error("unknown outcome"), { code: "UNAVAILABLE" });
  };
  assert.equal((await router.reconcile(key, 1)).level, 0);
  await router.invalidateReplicas(key, 6);
  await router.invalidateReplicas(key, 8);
  assert.equal(await late(), false);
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

test("async TTL caps both copies at the primary deadline including lookup latency", async t => {
  const { router, cluster, clock } = await setup(t);
  clock.advance(9000);
  const ttl = cluster.remainingTtlMs;
  cluster.remainingTtlMs = async k => {
    assert.equal(k, key);
    const remaining = ttl(k);
    clock.advance(20);
    return remaining;
  };
  const { copies } = await router.reconcile(key, 2);
  assert.equal(copies.length, 2);
  for (const copy of copies) assert.equal(ttl(copy.key), ttl(key));
  clock.advance(ttl(key));
  for (const copy of copies) assert.equal(await cluster.read(copy.key), null);
});

test("expired TTL and invalidation during the TTL lookup both prevent writes", async t => {
  const { router, cluster } = await setup(t);
  const write = t.mock.method(cluster, "writeIfFresh");
  cluster.remainingTtlMs = async () => 0;
  assert.equal((await router.reconcile(key, 1)).level, 0);
  let invalidation;
  cluster.remainingTtlMs = async () => {
    invalidation = router.invalidateReplicas(key, 8);
    return 1000;
  };
  assert.equal((await router.reconcile(key, 1)).level, 0);
  assert.ok(invalidation);
  await invalidation;
  assert.equal(write.mock.callCount(), 0);
});

test("retiring a v7 copy cannot delete a concurrent v8, which remains tracked for v9", async t => {
  const { router, cluster } = await setup(t);
  const { copies: [copy] } = await router.reconcile(key, 1);
  const fresh = { ...entry, version: 8 };
  await cluster.writeIfFresh(copy.key, fresh, 5000);
  const discard = cluster.discardCopy;
  cluster.discardCopy = async (k, version) => discard(k, version);
  assert.equal((await router.reconcile(key, 0)).level, 0);
  assert.deepEqual(await cluster.read(copy.key), fresh);
  assert.deepEqual(await router.invalidateReplicas(key, 9), { removed: 1, failedKeys: [] });
  assert.equal(await cluster.read(copy.key), null);
});

test("a discard timeout leaves only the failed copy for retry, without restoring routes", async t => {
  const { router, cluster } = await setup(t);
  const { copies: [first, second] } = await router.reconcile(key, 2);
  const discard = cluster.discardCopy;
  const attempts = [];
  cluster.discardCopy = async (k, version) => {
    attempts.push([k, version]);
    assert.deepEqual(router.routeRead(key, "random"), [key]);
    if (attempts.length === 1) throw Object.assign(Error("timeout"), { code: "TIMEOUT" });
    return discard(k, version);
  };
  assert.equal((await router.reconcile(key, 0)).level, 0);
  assert.deepEqual(await cluster.read(first.key), entry);
  assert.equal(await cluster.read(second.key), null);
  await router.reconcile(key, 0);
  assert.deepEqual(attempts, [[first.key, 7], [second.key, 7], [first.key, 7]]);
  assert.equal(await cluster.read(first.key), null);
  assert.equal((await router.reconcile(key, 2)).level, 2);
});

async function advance(t, clock, ms) {
  clock.advance(ms);
  t.mock.timers.tick(ms);
  await new Promise(resolve => setImmediate(resolve));
}

test("a cold key retries only the failed discard without another controller tick", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { router, cluster, clock } = await setup(t);
  const { copies: [first, second] } = await router.reconcile(key, 2);
  const discard = cluster.discardCopy;
  const attempts = [];
  cluster.discardCopy = async (physical, version) => {
    attempts.push([physical, version]);
    if (attempts.length === 1) throw Object.assign(Error("timeout"), { code: "TIMEOUT" });
    return discard(physical, version);
  };
  await router.reconcile(key, 0);
  await advance(t, clock, 249);
  assert.equal(attempts.length, 2);
  await advance(t, clock, 1);
  assert.deepEqual(attempts, [[first.key, 7], [second.key, 7], [first.key, 7]]);
  assert.equal(await cluster.read(first.key), null);
  assert.deepEqual(router.routeRead(key), [key]);
  await advance(t, clock, 5000);
  assert.equal(attempts.length, 3);
});

test("discard retries back off and stop, but a later invalidation still fences the key", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { router, cluster, clock } = await setup(t);
  const { copies: [copy] } = await router.reconcile(key, 1);
  const attempts = [];
  cluster.discardCopy = async () => {
    attempts.push(clock.now());
    throw Object.assign(Error("offline"), { code: "UNAVAILABLE" });
  };
  await router.reconcile(key, 0);
  for (const delay of [250, 500, 1000, 4000]) await advance(t, clock, delay);
  assert.deepEqual(attempts, [1000, 1250, 1750, 2750]);
  await router.invalidateReplicas(key, 8);
  assert.equal(await cluster.writeIfFresh(copy.key, entry, 5000), false);
});

test("reheating and closing cancel pending discards, including same-version copies", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { router, cluster, clock } = await setup(t);
  const { copies: [copy] } = await router.reconcile(key, 1);
  const discard = cluster.discardCopy;
  let attempts = 0;
  cluster.discardCopy = async (...args) => {
    attempts++;
    if (attempts === 1 || attempts === 2) throw Object.assign(Error("timeout"), { code: "TIMEOUT" });
    return discard(...args);
  };
  await router.reconcile(key, 0);
  assert.equal((await router.reconcile(key, 1)).level, 1);
  await advance(t, clock, 500);
  assert.equal(attempts, 1);
  assert.deepEqual(await cluster.read(copy.key), entry);
  await router.reconcile(key, 0);
  await router.close();
  await advance(t, clock, 500);
  assert.equal(attempts, 2);
});

test("a retry queued behind a slow reheat cannot discard the replacement", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { router, cluster, clock } = await setup(t);
  const { copies: [copy] } = await router.reconcile(key, 1);
  const discard = cluster.discardCopy;
  cluster.discardCopy = async () => { throw Object.assign(Error("timeout"), { code: "TIMEOUT" }); };
  await router.reconcile(key, 0);
  cluster.discardCopy = discard;
  const write = cluster.writeIfFresh;
  const started = deferred(), resume = deferred();
  cluster.writeIfFresh = async (...args) => {
    const result = await write(...args);
    started.resolve();
    await resume.promise;
    return result;
  };
  const reheat = router.reconcile(key, 1);
  await started.promise;
  await advance(t, clock, 250);
  resume.resolve();
  assert.equal((await reheat).level, 1);
  await advance(t, clock, 1);
  assert.deepEqual(await cluster.read(copy.key), entry);
});

test("close waits for a running retry and does not enqueue another one", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { router, cluster, clock } = await setup(t);
  const paused = deferred();
  let attempts = 0;
  await router.reconcile(key, 1);
  cluster.discardCopy = async () => {
    if (++attempts === 2) await paused.promise;
    throw Object.assign(Error("timeout"), { code: "TIMEOUT" });
  };
  await router.reconcile(key, 0);
  await advance(t, clock, 250);
  assert.equal(attempts, 2);
  let closed = false;
  const done = router.close().then(() => { closed = true; });
  await advance(t, clock, 1);
  assert.equal(closed, false);
  paused.resolve();
  await done;
  await advance(t, clock, 1000);
  assert.equal(attempts, 2);
});

test("an unavailable discard can still be invalidated by a later commit", async t => {
  const { router, cluster } = await setup(t);
  const { copies: [copy] } = await router.reconcile(key, 1);
  cluster.discardCopy = async () => { throw Object.assign(Error("offline"), { code: "UNAVAILABLE" }); };
  assert.equal((await router.reconcile(key, 0)).level, 0);
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.equal(await cluster.read(copy.key), null);
});

test("legacy adapter: cap lifetime at business expiry and invalidate retired copies", async t => {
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
  const pause = deferred();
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

for (const address of ["k009001", "k005001", "k000001"]) {
  for (const failedIndex of [0, 1]) {
    test(`${address}: preserve the other master when copy ${failedIndex + 1} is unreachable`, async t => {
      const { cluster, router } = await setup(t);
      const id = buildLinkKey(null, address);
      await cluster.writeIfFresh(id, { ...entry, key: id, link: { ...entry.link, address } }, 10000);
      const { copies } = await router.reconcile(id, 2);
      const bad = copies[failedIndex], good = copies[1 - failedIndex];
      const attempts = [];
      const { read, writeIfFresh } = cluster;
      const guard = fn => async (k, ...rest) => {
        if ((await cluster.getSlotOwner(k)).nodeId === bad.nodeId) {
          attempts.push(k);
          throw Object.assign(Error("offline"), { code: "UNAVAILABLE" });
        }
        return fn(k, ...rest);
      };
      cluster.read = guard(read);
      cluster.writeIfFresh = guard(writeIfFresh);
      assert.deepEqual((await router.reconcile(id, 2)).copies, [good]);
      assert.deepEqual(attempts, [bad.key]);
      assert.equal((await read(good.key)).version, entry.version);
      assert.deepEqual((await router.reconcile(id, 1)).copies, [good]);
      cluster.read = read;
      cluster.writeIfFresh = writeIfFresh;
      const restored = await router.reconcile(id, 2);
      assert.equal(restored.level, 2);
      assert.ok(restored.copies.some(c => c.key === good.key));
    });
  }
}

test("configuration reset fences retired addresses against delayed writes", async t => {
  const { cluster, router, clock } = await setup(t);
  const { copies } = await router.reconcile(key, 2);
  await router.reconcile(key, 0);
  await router.close();
  const reset = createRouter({ deps: { cluster, clock } });
  t.after(() => reset.close());
  await cluster.invalidate(key, 8);
  assert.deepEqual(await reset.invalidateReplicas(key, 8), { removed: 0, failedKeys: [] });
  for (const copy of copies) assert.equal(await cluster.writeIfFresh(copy.key, entry, 1000), false);
});

test("restart recovers historical salts despite a partial rebuild and retries just the failed address", async t => {
  const { cluster, router, clock } = await setup(t);
  const historic = "copy:2:63:" + key;
  await cluster.writeIfFresh(historic, entry, 10000);
  await router.reconcile(key, 1);
  clock.advance(defaults.cluster.refillDeadlineMs + 1);
  const invalidate = cluster.invalidate;
  const attempts = [];
  cluster.invalidate = async (physical, floor) => {
    attempts.push(physical);
    if (physical === historic) throw Object.assign(Error("offline"), { code: "TIMEOUT" });
    return invalidate(physical, floor);
  };
  assert.deepEqual(await router.invalidateReplicas(key, 9), { removed: 1, failedKeys: [historic] });
  assert.equal(attempts.length, 2);
  const retry = t.mock.method(cluster, "invalidate", invalidate);
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.deepEqual(retry.mock.calls.map(c => c.arguments), [[historic, 9]]);
  assert.equal(await cluster.writeIfFresh(historic, { ...entry, version: 8 }, 1000), false);
});

test("recovery preserves newer data and stops probing once previous writes must have expired", async t => {
  const { cluster, router, clock } = await setup(t);
  const physical = "copy:1:63:" + key;
  await cluster.writeIfFresh(physical, entry, 10000);
  await router.invalidateReplicas(key, 6);
  assert.deepEqual(await cluster.read(physical), entry);
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.equal(await cluster.read(physical), null);
  clock.advance(defaults.cluster.refillDeadlineMs + defaults.cluster.maxTtlMs + 1);
  const probe = t.mock.method(cluster, "remainingTtlMs");
  const invalidate = t.mock.method(cluster, "invalidate");
  await router.invalidateReplicas(key, 9);
  assert.equal(probe.mock.callCount(), 0);
  assert.equal(invalidate.mock.callCount(), 0);
});

test("a failed initial copy write excludes its master from the second salt search", async t => {
  const { cluster, router } = await setup(t);
  const id = buildLinkKey(null, "k009001");
  await cluster.writeIfFresh(id, { ...entry, key: id, link: { ...entry.link, address: "k009001" } }, 10000);
  const write = cluster.writeIfFresh;
  const attempts = [];
  cluster.writeIfFresh = async (physical, ...args) => {
    const { nodeId } = await cluster.getSlotOwner(physical);
    attempts.push(nodeId);
    if (nodeId === "m1") throw Object.assign(Error("offline"), { code: "TIMEOUT" });
    return write(physical, ...args);
  };
  const route = await router.reconcile(id, 2);
  assert.deepEqual(attempts, ["m1", "m3"]);
  assert.deepEqual(route.copies.map(c => c.nodeId), ["m3"]);
});

test("an unavailable recovery probe cannot report successful deletion", async t => {
  const { cluster, router, clock } = await setup(t);
  const physical = "copy:1:17:" + key;
  await cluster.writeIfFresh(physical, entry, 10000);
  clock.advance(defaults.cluster.refillDeadlineMs + 1);
  const ttl = cluster.remainingTtlMs;
  cluster.remainingTtlMs = async k => {
    if (k === physical) throw Object.assign(Error("offline"), { code: "UNAVAILABLE" });
    return ttl(k);
  };
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 0, failedKeys: [physical] });
  const probe = t.mock.method(cluster, "remainingTtlMs", ttl);
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.deepEqual(probe.mock.calls.map(c => c.arguments), [[physical]]);
  assert.equal(await cluster.read(physical), null);
});

test("cleanup after a master timeout is deferred and cannot remove the restored copy", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { cluster, router, clock } = await setup(t);
  const { copies } = await router.reconcile(key, 2);
  const read = cluster.read;
  const discard = t.mock.method(cluster, "discardCopy");
  cluster.read = async k => {
    if (k === copies[0].key) throw Object.assign(Error("offline"), { code: "TIMEOUT" });
    return read(k);
  };
  await router.reconcile(key, 2);
  assert.equal(discard.mock.callCount(), 0);
  await advance(t, clock, 250);
  assert.deepEqual(discard.mock.calls.map(c => c.arguments), [[copies[0].key, 7]]);
  cluster.read = read;
  assert.deepEqual((await router.reconcile(key, 2)).copies, copies);
  await advance(t, clock, 2000);
  assert.deepEqual(await read(copies[0].key), entry);
});
