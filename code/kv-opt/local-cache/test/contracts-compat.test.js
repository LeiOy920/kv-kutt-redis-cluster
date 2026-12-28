"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  createCluster,
  createRouter,
  createDetector,
  createFakeClock,
  createFakeBus,
  defaults,
  buildLinkKey,
  validateConfig
} = require("../../../contracts");
const entry = require("../../../contracts/fixtures/entry.json");
const rename = require("../../../contracts/fixtures/commit-rename.json");
const timeline = require("../../../contracts/fixtures/hot-timeline.json");
const { createCache } = require("..");

const { key } = entry;
const update = { ...rename, op: "update", keys: [rename.keys[0]] };

function sample(address) {
  return { ...entry, key: buildLinkKey(null, address), link: { ...entry.link, address } };
}

test("contract parity: rename, stats, and cross-instance invalidation across ttl/pubsub/hybrid", async () => {
  const cache = createCache({ config: { ...defaults.config, cache: "lru" } });
  const other = { ...sample("xyz"), version: 0 };
  assert.ok(cache.putLocal(key, entry));
  assert.ok(cache.putLocal(other.key, other));
  assert.equal(cache.invalidate(rename), 2);
  assert.equal(cache.invalidate(rename), 0);
  assert.equal(cache.putLocal(key, entry), false);
  assert.equal(cache.putLocal(other.key, other), false);
  const fresh = { ...entry, version: 9 };
  assert.ok(cache.putLocal(key, fresh));
  assert.equal(cache.invalidate(rename), 0);
  const result = cache.getLocal(key);
  result.link.address = "edited";
  assert.deepEqual(cache.getLocal(key), fresh);
  assert.equal(cache.getLocal(other.key), null);
  assert.deepEqual(cache.stats(), {
    hits: 2,
    misses: 1,
    size: 1,
    evictions: 0,
    staleRejected: 2
  });
  await cache.close();

  for (const invalidation of ["ttl", "pubsub", "hybrid"]) {
    const clock = createFakeClock();
    const options = {
      config: { ...defaults.config, cache: "lru", invalidation },
      deps: { clock, bus: createFakeBus() }
    };
    const a = createCache(options);
    const b = createCache(options);
    await a.subscribe();
    await b.subscribe();
    a.putLocal(key, entry);
    b.putLocal(key, entry);
    b.dropNext(update.eventId);
    await a.publish(update);
    assert.deepEqual(a.getLocal(key), invalidation === "ttl" ? entry : null);
    assert.deepEqual(b.getLocal(key), entry);
    clock.advance(3000);
    assert.deepEqual(b.getLocal(key), invalidation === "pubsub" ? entry : null);
    await a.publish(update);
    assert.equal(b.getLocal(key), null);
    const expiring = { ...entry, version: 8, expiresAt: clock.now() + 1 };
    assert.ok(b.putLocal(key, expiring));
    clock.advance(1);
    assert.equal(b.getLocal(key), null);
    assert.equal(b.putLocal(key, expiring), false);
    await a.close();
    await b.close();
  }
});

test("contract parity: full L1 + ReplicaRouter + Cluster + Detector integration", async t => {
  const clock = createFakeClock();
  const config = validateConfig({
    ...defaults.config,
    detector: timeline.detector,
    cache: "hot",
    replicas: "adaptive"
  });
  const deps = { clock, bus: createFakeBus() };
  const cluster = createCluster({ config, deps });
  const detector = createDetector({ config, deps });
  const leader = createRouter({ config, deps: { ...deps, cluster } });
  const follower = createRouter({ config, deps });
  const a = createCache({ config, deps });
  const b = createCache({ config, deps });

  t.after(async () => {
    for (const mod of [a, b, leader, follower, detector, cluster]) await mod.close();
  });

  await a.subscribe();
  await b.subscribe();
  const first = timeline.steps[0];
  for (let i = 0; i < first.count; i++) detector.observe(key);
  clock.set(first.at);
  const [{ level }] = detector.tick();
  await cluster.writeIfFresh(key, entry, 5000);
  const route = await leader.reconcile(key, level);
  follower.setRoutes([route]);
  assert.deepEqual(follower.routeRead(key), [key]);
  const [copy, fallback] = follower.routeRead(key);
  assert.equal(fallback, key);
  const paused = await cluster.read(copy);
  assert.deepEqual(paused, entry);
  for (const cache of [a, b]) assert.ok(cache.putLocal(key, paused, { level }));

  const event = { ...rename, committedAt: clock.now() };
  a.invalidate(event);
  for (const item of event.keys) {
    await cluster.invalidate(item.key, item.version);
    await leader.invalidateReplicas(item.key, item.version);
  }
  await a.publish(event);
  for (const cache of [a, b]) {
    assert.equal(cache.getLocal(key), null);
    assert.equal(cache.putLocal(key, paused, { level }), false);
  }
  const moved = { ...event.keys[1], expiresAt: null, link: { ...entry.link, address: "xyz" } };
  assert.ok(await cluster.writeIfFresh(moved.key, moved, 5000));
  assert.ok(b.putLocal(moved.key, moved, { level }));
  assert.deepEqual(b.getLocal(moved.key), moved);
});
