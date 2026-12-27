const test = require("node:test");
const assert = require("node:assert/strict");
const { createCache, createCluster, createRouter, createDetector, createFakeClock, createFakeBus,
  defaults, validateConfig } = require("..");
const entry = require("../fixtures/entry.json");
const rename = require("../fixtures/commit-rename.json");
const timeline = require("../fixtures/hot-timeline.json");

test("two instances reject an old in-flight refill after a rename across L1, copy and primary", async t => {
  const clock = createFakeClock();
  const config = validateConfig({
    ...defaults.config, detector: timeline.detector, cache: "hot", replicas: "adaptive"
  });
  const deps = { clock, bus: createFakeBus() };
  const cluster = createCluster({ config, deps });
  const detector = createDetector({ config, deps });
  const leader = createRouter({ config, deps: { ...deps, cluster } });
  const follower = createRouter({ config, deps });
  const a = createCache({ config, deps });
  const b = createCache({ config, deps });
  t.after(async () => {
    for (const module of [a, b, leader, follower, detector, cluster]) await module.close();
  });
  await a.subscribe();
  await b.subscribe();
  const { key } = entry;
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
  for (const physical of [copy, key]) {
    assert.equal(await cluster.read(physical), null);
    assert.equal(await cluster.writeIfFresh(physical, paused, 5000), false);
  }
  const moved = { ...event.keys[1], expiresAt: null, link: { ...entry.link, address: "xyz" } };
  assert.ok(await cluster.writeIfFresh(moved.key, moved, 5000));
  assert.ok(b.putLocal(moved.key, moved, { level }));
  assert.deepEqual(b.getLocal(moved.key), moved);
});
