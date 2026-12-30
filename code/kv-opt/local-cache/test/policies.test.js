"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  defaults,
  buildLinkKey,
  createFakeClock,
  createFakeBus
} = require("../../../contracts");
const baseEntry = require("../../../contracts/fixtures/entry.json");
const renameEvent = require("../../../contracts/fixtures/commit-rename.json");
const { createCache } = require("..");

function makeEntry(address, overrides = {}) {
  const linkOverrides = overrides.link || {};
  const domainId = linkOverrides.domain_id !== undefined ? linkOverrides.domain_id : null;
  const key = buildLinkKey(domainId, address);
  return {
    ...baseEntry,
    key,
    ...overrides,
    link: {
      ...baseEntry.link,
      address,
      domain_id: domainId,
      ...linkOverrides
    }
  };
}

test("task-doc milestone 1: slow read v7 on B is rejected after A commits and publishes v8", async () => {
  const clock = createFakeClock(10_000);
  const bus = createFakeBus();
  const config = { ...defaults.config, cache: "lru", invalidation: "hybrid" };
  const cacheA = createCache({ config, deps: { clock, bus } });
  const cacheB = createCache({ config, deps: { clock, bus } });
  await cacheA.subscribe();
  await cacheB.subscribe();

  const v7 = makeEntry("abc", { version: 7 });
  assert.equal(cacheA.putLocal(v7.key, v7), true);
  assert.equal(cacheB.putLocal(v7.key, v7), true);

  // B starts a slow read that captured v7 before the update.
  const slowReadSnapshot = structuredClone(v7);

  // A commits v8, invalidates locally, and broadcasts commit notification.
  const commitV8 = {
    eventId: "A-v8",
    op: "update",
    source: "A",
    committedAt: clock.now(),
    keys: [{ key: v7.key, version: 8 }]
  };
  assert.equal(cacheA.invalidate(commitV8), 1);
  await cacheA.publish(commitV8);

  // B received invalidation -> cache miss.
  assert.equal(cacheB.getLocal(v7.key), null);

  // Slow read returns later and tries to backfill v7 -> rejected by version floor.
  assert.equal(cacheB.putLocal(v7.key, slowReadSnapshot), false);
  assert.equal(cacheB.getLocal(v7.key), null);
  assert.equal(cacheB.stats().staleRejected, 1);

  await cacheA.close();
  await cacheB.close();
});

test("cache=off bypasses all writes and counts misses", async () => {
  const cache = createCache({ config: { ...defaults.config, cache: "off" } });
  const item = makeEntry("abc");
  assert.equal(cache.putLocal(item.key, item, { level: 2 }), false);
  assert.equal(cache.getLocal(item.key), null);
  assert.deepEqual(cache.stats(), {
    hits: 0,
    misses: 1,
    evictions: 0,
    size: 0,
    staleRejected: 0
  });
  await cache.close();
});

test("LRU evicts least recently accessed key and refreshes recency on getLocal and putLocal", async () => {
  const clock = createFakeClock(1000);
  const cache = createCache({
    config: { ...defaults.config, cache: "lru", capacity: 2, ttlMs: 3000 },
    deps: { clock }
  });

  const a = makeEntry("a");
  const b = makeEntry("b");
  const c = makeEntry("c");

  assert.equal(cache.putLocal(a.key, a), true);
  assert.equal(cache.putLocal(b.key, b), true);
  // Touch "a" so "b" becomes least recently used.
  assert.deepEqual(cache.getLocal(a.key), a);

  assert.equal(cache.putLocal(c.key, c), true);
  assert.equal(cache.getLocal(b.key), null);
  assert.deepEqual(cache.getLocal(a.key), a);
  assert.deepEqual(cache.getLocal(c.key), c);
  assert.equal(cache.stats().evictions, 1);

  await cache.close();
});

test("LFU evicts lowest frequency key and breaks frequency ties using LRU order", async () => {
  for (const touchOrder of [
    ["a", "b"], // "a" touched earlier -> "a" is LRU among tied freq=1
    ["b", "a"]  // "b" touched earlier -> "b" is LRU among tied freq=1
  ]) {
    const clock = createFakeClock(5000);
    const cache = createCache({
      config: { ...defaults.config, cache: "lfu", capacity: 2, ttlMs: 3000 },
      deps: { clock }
    });
    const entries = {
      a: makeEntry("a"),
      b: makeEntry("b"),
      c: makeEntry("c")
    };
    assert.equal(cache.putLocal(entries.a.key, entries.a), true);
    assert.equal(cache.putLocal(entries.b.key, entries.b), true);

    // Give both "a" and "b" exactly 1 hit, in the specified recency order.
    for (const id of touchOrder) {
      assert.ok(cache.getLocal(entries[id].key));
    }

    assert.equal(cache.putLocal(entries.c.key, entries.c), true);
    const expectedVictim = entries[touchOrder[0]].key;
    const expectedSurvivor = entries[touchOrder[1]].key;
    assert.equal(cache.getLocal(expectedVictim), null);
    assert.ok(cache.getLocal(expectedSurvivor));
    assert.equal(cache.stats().evictions, 1);
    await cache.close();
  }
});

test("hot policy admits only level >= 1 and evicts via LRU when full", async () => {
  const clock = createFakeClock(2000);
  const cache = createCache({
    config: { ...defaults.config, detector: "sliding", cache: "hot", capacity: 2 },
    deps: { clock }
  });

  const cold = makeEntry("cold");
  const hot1 = makeEntry("hot1");
  const hot2 = makeEntry("hot2");
  const hot3 = makeEntry("hot3");

  assert.equal(cache.putLocal(cold.key, cold), false);
  assert.equal(cache.putLocal(cold.key, cold, { level: 0 }), false);
  assert.equal(cache.stats().staleRejected, 0);

  assert.equal(cache.putLocal(hot1.key, hot1, { level: 1 }), true);
  assert.equal(cache.putLocal(hot2.key, hot2, { level: 2 }), true);
  // Access hot1 so hot2 becomes LRU.
  assert.ok(cache.getLocal(hot1.key));

  assert.equal(cache.putLocal(hot3.key, hot3, { level: 1 }), true);
  assert.equal(cache.getLocal(hot2.key), null);
  assert.ok(cache.getLocal(hot1.key));
  assert.ok(cache.getLocal(hot3.key));
  assert.equal(cache.stats().evictions, 1);

  await cache.close();
});

test("2999ms vs 3000ms TTL boundary, pubsub infinite L1 TTL, and business expiresAt enforcement", async () => {
  // 1. ttl & hybrid enforce ordinary 3000ms TTL at exact 2999/3000 boundary
  for (const invalidation of ["ttl", "hybrid"]) {
    const clock = createFakeClock(10_000);
    const cache = createCache({
      config: { ...defaults.config, cache: "lru", invalidation, ttlMs: 3000 },
      deps: { clock }
    });
    const item = makeEntry("ttl-key");
    assert.equal(cache.putLocal(item.key, item), true);

    clock.advance(2999);
    assert.deepEqual(cache.getLocal(item.key), item);

    clock.advance(1); // total +3000ms
    assert.equal(cache.getLocal(item.key), null);
    assert.equal(cache.stats().size, 0);
    await cache.close();
  }

  // 2. pubsub has no ordinary L1 TTL, but still enforces business expiresAt
  const clock = createFakeClock(50_000);
  const pubsubCache = createCache({
    config: { ...defaults.config, cache: "lru", invalidation: "pubsub", ttlMs: 3000 },
    deps: { clock }
  });
  const permanent = makeEntry("perm", { expiresAt: null });
  const expiring = makeEntry("exp", { version: 2, expiresAt: 51_500 });

  assert.equal(pubsubCache.putLocal(permanent.key, permanent), true);
  assert.equal(pubsubCache.putLocal(expiring.key, expiring), true);

  clock.advance(1499); // t = 51_499
  assert.deepEqual(pubsubCache.getLocal(expiring.key), expiring);

  clock.advance(1); // t = 51_500 -> business expiry reached
  assert.equal(pubsubCache.getLocal(expiring.key), null);
  assert.equal(pubsubCache.putLocal(expiring.key, expiring), false);

  clock.advance(60_000); // t = 111_500 -> permanent still alive in pubsub mode
  assert.deepEqual(pubsubCache.getLocal(permanent.key), permanent);
  await pubsubCache.close();
});

test("expired entries are reclaimed before evicting live entries without inflating eviction count", async () => {
  const clock = createFakeClock(1000);
  const cache = createCache({
    config: { ...defaults.config, cache: "lru", capacity: 2, ttlMs: 3000 },
    deps: { clock }
  });
  const a = makeEntry("a");
  const b = makeEntry("b");
  const c = makeEntry("c");

  assert.equal(cache.putLocal(a.key, a), true); // expires at 4000
  clock.advance(1000);
  assert.equal(cache.putLocal(b.key, b), true); // expires at 5000

  clock.advance(2500); // now = 4500 -> "a" is expired, "b" is live
  assert.equal(cache.putLocal(c.key, c), true);
  assert.equal(cache.stats().evictions, 0);
  assert.equal(cache.stats().size, 2);
  assert.ok(cache.getLocal(b.key));
  assert.ok(cache.getLocal(c.key));

  await cache.close();
});

test("rename, duplicate/out-of-order invalidations, public-only guard, and clone isolation", async () => {
  const cache = createCache({ config: { ...defaults.config, cache: "lru" } });
  const abc = makeEntry("abc", { version: 7 });
  const xyz = makeEntry("xyz", { version: 0 });

  // Reject banned, password-protected, and mismatched keys
  assert.equal(
    cache.putLocal(abc.key, makeEntry("abc", { link: { banned: true } })),
    false
  );
  assert.equal(
    cache.putLocal(abc.key, makeEntry("abc", { link: { password: "hash" } })),
    false
  );
  assert.equal(cache.putLocal("link:default:other", abc), false);

  // Reject malformed config/entry with contract code INVALID
  assert.throws(() => createCache({ config: { ...defaults.config, cache: "bad" } }), {
    code: "INVALID"
  });
  assert.throws(() => cache.putLocal(abc.key, { bad: true }), { code: "INVALID" });

  // Clone isolation on input and output
  const mutableInput = makeEntry("abc", { version: 7 });
  assert.equal(cache.putLocal(mutableInput.key, mutableInput), true);
  mutableInput.link.target = "https://tampered.invalid";
  const fetched = cache.getLocal(abc.key);
  assert.equal(fetched.link.target, "https://example.org/a");
  fetched.link.target = "https://mutated-output.invalid";
  assert.equal(cache.getLocal(abc.key).link.target, "https://example.org/a");

  // Rename invalidates both old and new keys
  assert.equal(cache.putLocal(xyz.key, xyz), true);
  assert.equal(cache.invalidate(renameEvent), 2);
  assert.equal(cache.invalidate(renameEvent), 0); // duplicate invalidation

  // Out-of-order: v9 arrives, then delayed v8 notification arrives -> v9 stays intact
  const v9 = makeEntry("abc", { version: 9 });
  assert.equal(cache.putLocal(v9.key, v9), true);
  assert.equal(cache.invalidate(renameEvent), 0); // renameEvent has abc v8 < v9
  assert.deepEqual(cache.getLocal(v9.key), v9);
  assert.equal(cache.putLocal(v9.key, makeEntry("abc", { version: 8 })), false);

  await cache.close();
});
