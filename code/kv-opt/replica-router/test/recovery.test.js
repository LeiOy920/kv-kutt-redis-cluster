const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createCluster, createFakeClock, defaults, buildCopyKey } = require("../../../contracts");
const fixture = require("../../../contracts/fixtures/entry.json");
const { createRouter } = require("..");

const { maxTtlMs, refillDeadlineMs } = defaults.cluster;
const lifetime = maxTtlMs + refillDeadlineMs;
const address = "k009001";
const key = "link:default:" + address;
const entry = { ...fixture, key, link: { ...fixture.link, address } };
const copy = (index, salt) => buildCopyKey(index, salt, key);
const plan = [copy(1, 0), copy(1, 1), copy(2, 0), copy(2, 3)];

function setup(t) {
  const clock = createFakeClock(1000);
  const cluster = createCluster({ deps: { clock } });
  const open = (deps = {}) => {
    const router = createRouter({ deps: { cluster, clock, ...deps } });
    t.after(() => router.close());
    return router;
  };
  const count = () => {
    const probes = t.mock.method(cluster, "remainingTtlMs");
    const writes = t.mock.method(cluster, "invalidate");
    return {
      probes: () => probes.mock.calls.map(c => c.arguments[0]),
      writes: () => writes.mock.calls.map(c => c.arguments[0])
    };
  };
  return { cluster, clock, open, count };
}

async function warm(t) {
  const ctx = setup(t);
  const { cluster, clock, open } = ctx;
  const a = open();
  clock.advance(lifetime + 1);
  await cluster.writeIfFresh(key, entry, maxTtlMs);
  const route = await a.reconcile(key, 2);
  assert.deepEqual(route.copies.map(c => c.key), [plan[0], plan[3]]);
  await a.close();
  await cluster.invalidate(key, 8);
  return { ...ctx, route };
}

test("stable recovery fences just the lowest salt per index and non-primary master", async t => {
  const { open, count, cluster, route } = await warm(t);
  const router = open();
  const io = count();
  assert.deepEqual(await router.invalidateReplicas(key, 8), { removed: 2, failedKeys: [] });
  assert.deepEqual(io.probes().sort(), [...plan].sort());
  assert.deepEqual(io.writes().sort(), [...plan].sort());
  for (const { key: physical } of route.copies) assert.equal(await cluster.read(physical), null);
  for (const physical of plan) assert.equal(await cluster.writeIfFresh(physical, entry, 5000), false);
  await router.invalidateReplicas(key, 8);
  assert.equal(io.probes().length, 4);
  assert.equal(io.writes().length, 4);
});

test("after the pending window only active candidates receive a version update", async t => {
  const { open, count, clock, route } = await warm(t);
  const router = open();
  clock.advance(refillDeadlineMs + 1);
  const io = count();
  await router.invalidateReplicas(key, 8);
  assert.deepEqual(io.probes().sort(), [...plan].sort());
  assert.deepEqual(io.writes().sort(), route.copies.map(c => c.key).sort());
});

test("a changed slot adds the historic address to the current plan, even after another reset", async t => {
  const { open, count, cluster } = await warm(t);
  const owner = cluster.getSlotOwner;
  cluster.getSlotOwner = k => owner(k === plan[0] ? key : k);
  await open().close();
  const io = count();
  const result = await open().invalidateReplicas(key, 8);
  assert.deepEqual(result, { removed: 2, failedKeys: [] });
  assert.equal(io.probes().length, 5);
  assert.ok(io.writes().includes(plan[0]));
  assert.equal(await cluster.read(plan[0]), null);
  assert.equal(await cluster.writeIfFresh(plan[0], entry, 1000), false);
});

test("a topology lookup outage cannot hide old addresses", async t => {
  const { open, cluster, route } = await warm(t);
  cluster.getSlotOwner = async () => { throw Object.assign(Error("offline"), { code: "UNAVAILABLE" }); };
  assert.deepEqual(await open().invalidateReplicas(key, 8), { removed: 2, failedKeys: [] });
  for (const c of route.copies) assert.equal(await cluster.read(c.key), null);
});

test("an unknown historical salt survives an older event but is fenced on the next version", async t => {
  const { open, count, clock, cluster } = setup(t);
  const router = open();
  const historic = copy(2, 63);
  await cluster.writeIfFresh(historic, entry, maxTtlMs);
  clock.advance(refillDeadlineMs + 1);
  const io = count();
  assert.deepEqual(await router.invalidateReplicas(key, 6), { removed: 0, failedKeys: [] });
  assert.equal(io.probes().length, 128);
  assert.deepEqual(await cluster.read(historic), entry);
  await router.close();
  assert.deepEqual(await open().invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.equal(io.probes().length, 128 + 5);
  assert.equal(await cluster.read(historic), null);
});

test("a reset during startup does not certify empty addresses while old writes can still arrive", async t => {
  const { open, clock, cluster } = setup(t);
  const first = open();
  await first.invalidateReplicas(key, 6);
  await first.close();
  clock.advance(1000);
  const historic = copy(1, 63);
  assert.ok(await cluster.writeIfFresh(historic, entry, 5000));
  assert.deepEqual(await open().invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.equal(await cluster.read(historic), null);
});

test("a new client with no continuity proof recovers legacy salts independently", async t => {
  const { clock, open } = await warm(t);
  const other = createCluster({ deps: { clock } });
  const historic = copy(1, 63);
  await other.writeIfFresh(historic, entry, 5000);
  assert.deepEqual(await open({ cluster: other }).invalidateReplicas(key, 8),
    { removed: 1, failedKeys: [] });
  assert.equal(await other.read(historic), null);
});

test("Kutt configuration replacement carries history across clients of the same runtime", async t => {
  const { clock, cluster, open, count } = setup(t);
  const deps = { instanceId: "A", readLinkWithVersion: async () => entry };
  const old = open(deps);
  clock.advance(lifetime + 1);
  await cluster.writeIfFresh(key, entry, 5000);
  await old.reconcile(key, 2);
  await old.close();
  const io = count();
  const next = open({ ...deps, cluster: { ...cluster } });
  await next.invalidateReplicas(key, 8);
  assert.equal(io.probes().length, 4);
  assert.equal(io.writes().length, 4);
});

test("after a stable reset, cold keys and expired history need no Redis probes", async t => {
  const { open, clock, count } = await warm(t);
  const router = open();
  const io = count();
  await router.invalidateReplicas("link:default:cold", 8);
  clock.advance(lifetime + 1);
  await open().invalidateReplicas(key, 8);
  assert.deepEqual(io.probes(), []);
  assert.deepEqual(io.writes(), []);
});

test("a timed-out write stays fenced across reset and a change of slot owner", async t => {
  const { open, clock, cluster } = setup(t);
  const old = open();
  clock.advance(lifetime + 1);
  await cluster.writeIfFresh(key, entry, maxTtlMs);
  const write = cluster.writeIfFresh;
  let late;
  cluster.writeIfFresh = async (...args) => {
    late = () => write(...args);
    throw Object.assign(Error("unknown outcome"), { code: "TIMEOUT" });
  };
  assert.equal((await old.reconcile(key, 1)).level, 0);
  await old.close();
  const owner = cluster.getSlotOwner;
  cluster.getSlotOwner = k => owner(k === plan[0] ? key : k);
  await cluster.invalidate(key, 8);
  assert.deepEqual(await open().invalidateReplicas(key, 8), { removed: 0, failedKeys: [] });
  assert.equal(await late(), false);
});

test("a failed historical scan cannot grant a later router the four-address shortcut", async t => {
  const { open, clock, cluster } = setup(t);
  const router = open();
  const historic = copy(2, 63);
  await cluster.writeIfFresh(historic, entry, maxTtlMs);
  clock.advance(refillDeadlineMs + 1);
  const ttl = cluster.remainingTtlMs;
  cluster.remainingTtlMs = k => {
    if (k === historic) throw Object.assign(Error("offline"), { code: "TIMEOUT" });
    return ttl(k);
  };
  assert.deepEqual((await router.invalidateReplicas(key, 8)).failedKeys, [historic]);
  await router.close();
  cluster.remainingTtlMs = ttl;
  assert.deepEqual(await open().invalidateReplicas(key, 8), { removed: 1, failedKeys: [] });
  assert.equal(await cluster.read(historic), null);
});

test("a completed legacy scan is reused on the next version and only for that key", async t => {
  const { open, clock, cluster, count } = setup(t);
  const router = open();
  clock.advance(refillDeadlineMs + 1);
  await router.invalidateReplicas(key, 8);
  await cluster.writeIfFresh(key, { ...entry, version: 8 }, 10000);
  await router.reconcile(key, 2);
  await router.close();
  const next = open();
  const io = count();
  assert.deepEqual(await next.invalidateReplicas(key, 9), { removed: 2, failedKeys: [] });
  assert.equal(io.probes().length, 4);
  await next.invalidateReplicas("link:default:other", 9);
  assert.equal(io.probes().length, 132);
});
