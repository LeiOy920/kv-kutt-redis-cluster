const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createRouter } = require("..");
const { checkCluster } = require("../check-cluster");
const { createCluster, createFakeClock, createFakeBus, defaults, createCache, createDetector } = require("../../../contracts");
const { createController } = require("../../../kutt/server/kv/controller");
const { createMetrics } = require("../../../kutt/server/kv/metrics");
const { resolve } = require("../../../kutt/server/kv/resolve");

const key = defaults.experiment.e4.fixedKeys[0];
const address = key.split(":")[2];
const fixture = require("../../../contracts/fixtures/entry.json");

async function pair(t, adaptive = false, withL1 = false) {
  const clock = createFakeClock(10000);
  const cluster = createCluster({ deps: { clock } });
  const bus = createFakeBus();
  const detectorFactory = adaptive && process.env.T3_DETECTOR_PATH
    ? require(process.env.T3_DETECTOR_PATH).createDetector : createDetector;
  const config = { ...defaults.config, replicas: adaptive ? "adaptive" : "fixed",
    detector: adaptive ? "sliding" : "off", fixedKeys: [key], fixedCount: 2, cache: withL1 ? "lru" : "off" };
  const events = [], instances = {};
  for (const id of ["A", "B"]) {
    const options = { config, deps: { clock, cluster, bus } };
    const state = instances[id] = {
      cluster, clock, config, router: createRouter(options), cache: createCache(options),
      detector: detectorFactory(options), metrics: createMetrics(clock.now()), pending: () => false,
      runs: { event: event => events.push(event), count() {} },
      readLinkWithVersion: async () => ({ link: null, version: 8 })
    };
    state.controller = createController(state, { instanceId: id, warn: () => {},
      peer: async op => op === "hot" ? instances.B.controller.hot() : instances.A.controller.snapshot()
    });
    t.after(() => state.router.close());
    t.after(() => state.detector.close());
    t.after(() => state.cache.close());
    if (withL1) await state.cache.subscribe();
  }
  async function seed(code) {
    await cluster.writeIfFresh("link:default:" + code, { ...fixture, key: "link:default:" + code,
      link: { ...fixture.link, address: code } }, 60000);
  }
  await seed(address);
  return { ...instances, clock, cluster, events, seed };
}

test("cluster check harness runs against the contract double with six simulated healthy nodes", async () => {
  const clock = createFakeClock(10000);
  const cluster = createCluster({ deps: { clock } });
  const metrics = cluster.collectClusterMetrics;
  cluster.collectClusterMetrics = async () => (await metrics()).map(n => ({ ...n, healthy: true }));
  const report = await checkCluster(cluster, clock);
  assert.equal(report.invalidated, true);
  assert.equal(await cluster.read(report.key), null);
  await cluster.close();
});

test("E4 fixed pair: Kutt resolves 60 reads on A/B, each master serves 20; B expires stale routes", async t => {
  const { A, B, cluster, clock } = await pair(t);
  await A.controller.tick();
  await B.controller.tick();
  const { copies } = A.controller.snapshot().items[0];
  assert.deepEqual(await cluster.getSlotOwner(key), { slot: 11672, nodeId: "m3" });
  assert.deepEqual(copies.map(c => c.nodeId).sort(), ["m1", "m2"]);
  t.diagnostic(JSON.stringify(copies));
  const hits = { m1: 0, m2: 0, m3: 0 };
  const read = cluster.read;
  cluster.read = async physical => {
    hits[(await cluster.getSlotOwner(physical)).nodeId]++;
    return read(physical);
  };
  for (let i = 0; i < 60; i++) {
    const state = i % 2 ? B : A;
    const sample = state.metrics.begin(clock.now());
    const link = await resolve(state, { address }, sample);
    assert.equal(link.address, address);
    assert.equal(sample.redisReads, 1);
    assert.equal(sample.sql, 0);
  }
  assert.deepEqual(hits, { m1: 20, m2: 20, m3: 20 });
  clock.advance(3001);
  await resolve(B, { address }, B.metrics.begin(clock.now()));
  assert.deepEqual(B.controller.snapshot().items, []);
  assert.deepEqual(hits, { m1: 20, m2: 20, m3: 21 });
});

test("Kutt falls back once after copy failure, then a delete clears both routes and prevents redirect", async t => {
  const { A, B, cluster, clock } = await pair(t);
  await A.controller.tick();
  await B.controller.tick();
  const read = cluster.read;
  const attempted = [];
  cluster.read = async physical => {
    attempted.push(physical);
    if (physical !== key) throw Error("offline");
    return read(physical);
  };
  await resolve(B, { address }, B.metrics.begin(clock.now()));
  const sample = B.metrics.begin(clock.now());
  assert.equal((await resolve(B, { address }, sample)).address, address);
  assert.deepEqual(attempted, [key, A.controller.snapshot().items[0].copies[0].key, key]);
  assert.deepEqual([sample.fallback, sample.original, sample.sql], [1, 1, 0]);
  cluster.read = read;
  await cluster.invalidate(key, 8);
  await A.controller.withdraw({ key, version: 8 });
  assert.equal(await resolve(B, { address }, B.metrics.begin(clock.now())), null);
  await B.controller.tick();
  assert.deepEqual(B.controller.snapshot().items, []);
});

test("E7 synthetic heat moves at 20s and 40s; Kutt controllers retire each previous route", async t => {
  const { A, B, clock, events, seed } = await pair(t, true);
  const keys = [key, ...defaults.experiment.e7.addresses.map(code => "link:default:" + code)];
  for (let sec = 0; sec < 60; sec++) {
    const hot = keys[Math.floor(sec / 20)];
    // Model the first SQL refill on demand, not a prewarmed cache for all three keys.
    if (sec === 20 || sec === 40) await seed(hot.split(":")[2]);
    for (let n = 0; n < 40; n++) A.detector.observe(hot, clock.now());
    clock.advance(1000);
    await B.controller.tick();
    await A.controller.tick();
    if ((sec + 1) % 20 === 0) {
      for (const state of [A, B]) {
        const items = state.controller.snapshot().items;
        assert.deepEqual(items.map(x => x.key), [hot]);
        assert.equal(items[0].copies.length, 2);
      }
    }
  }
  assert.equal(events.filter(e => e.action === "create").length, 6);
  assert.equal(events.filter(e => e.action === "remove").length, 4);
  assert.ok(!events.some(e => e.action === "fail"));
  t.diagnostic(JSON.stringify(events.filter(e => e.action)
    .map(e => [(e.at - 10000) / 1000, e.key.split(":")[2], e.action, e.nodeId])));
});

test("B alone can promote a key; an unavailable peer freezes A's decisions until fresh snapshots arrive", async t => {
  const { A, B, clock, cluster } = await pair(t, true);
  for (let n = 0; n < 300; n++) B.detector.observe(key, clock.now());
  clock.advance(1000);
  await B.controller.tick();
  await A.controller.tick();
  const active = A.controller.snapshot().items;
  assert.equal(active[0].copies.length, 2);
  clock.advance(11000);
  await A.controller.tick();
  assert.deepEqual(A.controller.snapshot().items, active);
  await B.controller.tick();
  clock.advance(1000);
  await B.controller.tick();
  await A.controller.tick();
  assert.deepEqual(A.controller.snapshot().items, []);
  for (const copy of active[0].copies) assert.equal(await cluster.read(copy.key), null);
});

test("L1 contract: hit skips Redis; a write on B invalidates A's local value and both copies", async t => {
  const { A, B, clock, cluster } = await pair(t, false, true);
  await A.controller.tick();
  await B.controller.tick();
  const stale = await cluster.read(key);
  const copies = A.controller.snapshot().items[0].copies;
  for (const side of [A, B]) {
    await resolve(side, { address }, side.metrics.begin(clock.now()));
    const hit = side.metrics.begin(clock.now());
    await resolve(side, { address }, hit);
    assert.deepEqual([hit.l1Hits, hit.redisReads], [1, 0]);
  }
  const event = { eventId: "B-test", source: "B", op: "update", committedAt: clock.now(),
    keys: [{ key, version: 8 }] };
  B.cache.invalidate(event);
  await cluster.invalidate(key, 8);
  await A.controller.withdraw(event.keys[0]);
  await B.cache.publish(event);
  for (const copy of copies) assert.equal(await cluster.read(copy.key), null);
  const fresh = { ...stale, version: 8, link: { ...stale.link, target: "https://example.org/v8" } };
  await cluster.writeIfFresh(key, fresh, 5000);
  for (const side of [A, B]) {
    assert.equal(side.cache.putLocal(key, stale, { now: clock.now() }), false);
    const sample = side.metrics.begin(clock.now());
    const link = await resolve(side, { address }, sample);
    assert.equal(link.target, fresh.link.target);
    assert.deepEqual([sample.l1Misses, sample.original], [1, 1]);
  }
});
