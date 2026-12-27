const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createRouter } = require("..");
const { checkCluster } = require("../check-cluster");
const { createCluster, createFakeClock, defaults, createCache, createDetector } = require("../../../contracts");
const { createController } = require("../../../kutt/server/kv/controller");
const { createMetrics } = require("../../../kutt/server/kv/metrics");
const { resolve } = require("../../../kutt/server/kv/resolve");

const key = defaults.experiment.e4.fixedKeys[0];
const address = key.split(":")[2];
const fixture = require("../../../contracts/fixtures/entry.json");

async function pair(t, adaptive = false) {
  const clock = createFakeClock(10000);
  const cluster = createCluster({ deps: { clock } });
  const config = { ...defaults.config, replicas: adaptive ? "adaptive" : "fixed",
    detector: adaptive ? "sliding" : "off", fixedKeys: [key], fixedCount: 2 };
  const events = [], instances = {};
  for (const id of ["A", "B"]) {
    const options = { config, deps: { clock, cluster } };
    const state = instances[id] = {
      cluster, clock, config, router: createRouter(options), cache: createCache(options),
      detector: createDetector(options), metrics: createMetrics(clock.now()), pending: () => false,
      runs: { event: event => events.push(event), count() {} },
      readLinkWithVersion: async () => ({ link: null, version: 8 })
    };
    state.controller = createController(state, { instanceId: id, warn: () => {},
      peer: async op => op === "hot" ? instances.B.controller.hot() : instances.A.controller.snapshot()
    });
    t.after(() => state.router.close());
  }
  async function seed(code) {
    await cluster.writeIfFresh("link:default:" + code, { ...fixture, key: "link:default:" + code,
      link: { ...fixture.link, address: code } }, 60000);
  }
  await seed(address);
  return { ...instances, clock, cluster, events, seed };
}

test("cluster check harness runs against the contract double with six simulated healthy nodes", async () => {
  const cluster = createCluster();
  const metrics = cluster.collectClusterMetrics;
  cluster.collectClusterMetrics = async () => (await metrics()).map(n => ({ ...n, healthy: true }));
  delete cluster.discardCopy;
  delete cluster.remainingTtlMs;
  const report = await checkCluster(cluster);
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
});
