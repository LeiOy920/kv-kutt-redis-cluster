const test = require("node:test");
const assert = require("node:assert/strict");
const { createDetector, createCache, createFakeClock, createFakeBus, defaults, buildLinkKey } = require("..");
const timeline = require("../fixtures/hot-timeline.json");
const entry = require("../fixtures/entry.json");
const rename = require("../fixtures/commit-rename.json");
const { key } = entry;
const update = { ...rename, op: "update", keys: [rename.keys[0]] };

function sample(address) {
  return { ...entry, key: buildLinkKey(null, address), link: { ...entry.link, address } };
}

test("fixed windows emit enter, change and exit only once, even without new traffic", async () => {
  const clock = createFakeClock();
  const config = { ...defaults.config, detector: timeline.detector };
  const detector = createDetector({ config, deps: { clock } });
  assert.equal(timeline.key, key);
  let level = 0;
  for (const step of timeline.steps) {
    clock.set(step.at - 1);
    for (let i = 1; i <= step.count; i++) {
      const observed = detector.observe(key);
      assert.equal(observed.count, i);
      assert.equal(observed.level, level);
      assert.equal(observed.event, null);
    }
    assert.deepEqual(detector.tick(), []);
    const { at, ...expected } = step;
    const value = { key, ...expected, isHot: step.level > 0 };
    assert.deepEqual(detector.tick(at), step.event ? [value] : []);
    assert.deepEqual(detector.tick(at), []);
    assert.deepEqual(detector.snapshot(), step.level ? [{ ...value, event: null }] : []);
    level = step.level;
  }
  await detector.close();
});

for (const mode of ["sliding", "cms"]) {
  test(mode + " stub orders equal rates by key, keeps full snapshot and cools after two decisions", async () => {
    const detector = createDetector({ config: { ...defaults.config, detector: mode } });
    for (const address of ["z", "b", "a"]) {
      for (let i = 0; i < 100; i++) detector.observe(buildLinkKey(null, address), 999);
    }
    assert.equal(detector.tick(1000).length, 3);
    assert.deepEqual(detector.getTopK(2).map(x => x.key), ["link:default:a", "link:default:b"]);
    assert.equal(detector.snapshot().length, 3);
    assert.deepEqual(detector.tick(10000), []);
    assert.deepEqual(detector.tick(11000), []);
    assert.deepEqual(detector.tick(12000).map(x => x.event), ["exit", "exit", "exit"]);
    assert.deepEqual(detector.snapshot(), []);
    await detector.close();
  });
}

test("disabled optimizations bypass traffic", async () => {
  const detector = createDetector();
  const cache = createCache();
  detector.observe(key, 0);
  assert.deepEqual(detector.getTopK(), []);
  assert.equal(cache.putLocal(key, entry), false);
  assert.equal(cache.getLocal(key), null);
  await detector.close();
  await cache.close();
});

test("bus drops only the requested event once, isolates listeners, and unsubscribes", async () => {
  const bus = createFakeBus();
  const events = [];
  bus.subscribe(event => { event.keys.length = 0; });
  const off = bus.subscribe(event => { events.push(event); });
  bus.dropNext(rename.eventId);
  const other = { ...rename, eventId: "B-1" };
  await bus.publish(other);
  await bus.publish(rename);
  await bus.publish(rename);
  off();
  await bus.publish(other);
  assert.deepEqual(events, [other, rename]);
});

test("rename invalidates both keys, rejects old reads, and never deletes a newer value", async () => {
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
  assert.deepEqual(cache.stats(), { hits: 2, misses: 1, size: 1, evictions: 0, staleRejected: 2 });
  await cache.close();
});

for (const invalidation of ["ttl", "pubsub", "hybrid"]) {
  test(invalidation + " cross-instance invalidation, isolated notification loss and expiration", async () => {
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
  });
}

test("reconnect clears L1 and advances the generation sampled before refill", async () => {
  const cache = createCache({ config: { ...defaults.config, cache: "lru" } });
  await cache.subscribe();
  const prior = cache.generation();
  assert.ok(cache.putLocal(key, entry));
  await cache.subscribe();
  assert.equal(cache.generation(), prior + 1);
  assert.equal(cache.getLocal(key), null);
  await cache.close();
});

test("hot-only admission, LRU, LFU and public-only restrictions", async () => {
  const b = sample("b");
  const c = sample("c");
  for (const mode of ["hot", "lru", "lfu"]) {
    const config = { ...defaults.config, detector: "sliding", cache: mode, capacity: 2 };
    const cache = createCache({ config });
    const put = value => cache.putLocal(value.key, value, { level: 1 });
    if (mode === "hot") assert.equal(cache.putLocal(key, entry, { level: 0 }), false);
    assert.equal(put({ ...entry, link: { ...entry.link, banned: true } }), false);
    assert.equal(put({ ...entry, link: { ...entry.link, password: "protected" } }), false);
    assert.ok(put(entry));
    cache.getLocal(key);
    cache.getLocal(key);
    assert.ok(put(b));
    cache.getLocal(b.key);
    assert.ok(put(c));
    assert.equal(cache.getLocal(mode === "lfu" ? b.key : key), null);
    assert.equal(cache.stats().evictions, 1);
    await cache.close();
  }
});
