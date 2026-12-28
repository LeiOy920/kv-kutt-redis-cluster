"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const {
  defaults,
  createFakeClock,
  createFakeBus
} = require("../../../contracts");
const baseEntry = require("../../../contracts/fixtures/entry.json");
const { createCache } = require("..");

function createMockRedisHub() {
  const subscribers = new Map(); // channel -> Set<MockRedisClient>
  const clients = [];

  class MockRedisClient extends EventEmitter {
    constructor(role, options) {
      super();
      this.role = role;
      this.options = options;
      this.status = "wait";
      this.subscriptions = new Set();
      this.published = [];
      this.failConnect = null;
      this.failPublish = null;
      this.failSubscribe = null;
    }

    async connect() {
      if (this.failConnect) throw this.failConnect;
      this.status = "ready";
      this.emit("connect");
      this.emit("ready");
    }

    async subscribe(channel) {
      if (this.failSubscribe) throw this.failSubscribe;
      this.subscriptions.add(channel);
      if (!subscribers.has(channel)) subscribers.set(channel, new Set());
      subscribers.get(channel).add(this);
      return this.subscriptions.size;
    }

    async publish(channel, payload) {
      if (this.failPublish) throw this.failPublish;
      this.published.push({ channel, payload });
      const targets = subscribers.get(channel);
      if (!targets) return 0;
      let delivered = 0;
      for (const sub of [...targets]) {
        if (sub.status === "ready" && sub.subscriptions.has(channel)) {
          sub.emit("message", channel, payload);
          delivered++;
        }
      }
      return delivered;
    }

    simulateDisconnect() {
      this.status = "reconnecting";
      for (const set of subscribers.values()) set.delete(this);
      this.subscriptions.clear();
      this.emit("close");
    }

    simulateReconnect() {
      this.status = "ready";
      this.emit("ready");
    }

    disconnect() {
      this.status = "end";
      for (const set of subscribers.values()) set.delete(this);
      this.subscriptions.clear();
    }
  }

  return {
    clients,
    createRedis(role, options) {
      const client = new MockRedisClient(role, options);
      clients.push(client);
      return client;
    }
  };
}

test("queue-redis Pub/Sub creates independent pub and sub connections on kv:invalidate:v1", async () => {
  const hub = createMockRedisHub();
  const clock = createFakeClock(1000);
  const env = {
    REDIS_HOST: "queue-redis",
    REDIS_PORT: "6379",
    REDIS_PASSWORD: "secret-password",
    REDIS_DB: "2"
  };
  const config = { ...defaults.config, cache: "lru", invalidation: "hybrid" };

  const instanceA = createCache({
    config,
    deps: { clock, env, createRedis: hub.createRedis }
  });
  const instanceB = createCache({
    config,
    deps: { clock, env, createRedis: hub.createRedis }
  });

  // Lazy initialization: no Redis connections created before subscribe/publish.
  assert.equal(hub.clients.length, 0);

  await instanceA.subscribe();
  await instanceB.subscribe();
  assert.equal(hub.clients.length, 2);
  assert.deepEqual(
    hub.clients.map(c => c.role),
    ["sub", "sub"]
  );
  assert.equal(hub.clients[0].options.host, "queue-redis");
  assert.equal(hub.clients[0].options.port, 6379);
  assert.equal(hub.clients[0].options.password, "secret-password");
  assert.equal(hub.clients[0].options.db, 2);

  assert.equal(instanceA.putLocal(baseEntry.key, baseEntry), true);
  assert.equal(instanceB.putLocal(baseEntry.key, baseEntry), true);

  const commit = {
    eventId: "A-100",
    op: "update",
    source: "A",
    committedAt: 1000,
    keys: [{ key: baseEntry.key, version: 8 }]
  };

  await instanceA.publish(commit);
  // Instance A created a separate dedicated "pub" connection (never reusing "sub").
  assert.equal(hub.clients.length, 3);
  assert.equal(hub.clients[2].role, "pub");
  assert.notEqual(hub.clients[2], hub.clients[0]);
  assert.equal(hub.clients[2].published[0].channel, "kv:invalidate:v1");

  // Both instances invalidated v7 and reject stale v7 backfill.
  assert.equal(instanceA.getLocal(baseEntry.key), null);
  assert.equal(instanceB.getLocal(baseEntry.key), null);
  assert.equal(instanceB.putLocal(baseEntry.key, baseEntry), false);

  // Ignore unrelated channels and malformed payloads safely.
  const subB = hub.clients[1];
  const v9 = { ...baseEntry, version: 9 };
  assert.equal(instanceB.putLocal(v9.key, v9), true);
  subB.emit("message", "other:channel", JSON.stringify({ ...commit, keys: [{ key: v9.key, version: 10 }] }));
  subB.emit("message", "kv:invalidate:v1", "{malformed-json");
  subB.emit("message", "kv:invalidate:v1", JSON.stringify({ invalid: true }));
  assert.deepEqual(instanceB.getLocal(v9.key), v9);

  await instanceA.close();
  await instanceB.close();
  assert.ok(hub.clients.every(c => c.status === "end"));
});

test("socket disconnect & reconnect clears L1, restores subscription, and advances generation by 1", async () => {
  const hub = createMockRedisHub();
  const clock = createFakeClock(5000);
  const config = { ...defaults.config, cache: "lru", invalidation: "pubsub" };

  const cacheA = createCache({ config, deps: { clock, createRedis: hub.createRedis } });
  const cacheB = createCache({ config, deps: { clock, createRedis: hub.createRedis } });
  await cacheA.subscribe();
  await cacheB.subscribe();

  const subB = hub.clients[1];
  assert.equal(cacheB.generation(), 0);
  assert.equal(cacheB.putLocal(baseEntry.key, baseEntry), true);

  // Simulate an in-flight cache miss on another key that sampled generation before reconnect.
  const generationBeforeReconnect = cacheB.generation();

  // 1. Socket drops -> L1 cleared immediately during outage.
  subB.simulateDisconnect();
  assert.equal(cacheB.getLocal(baseEntry.key), null);

  // Even if something populated L1 mid-disconnect, reconnect flush wipes it and advances generation.
  const midOutageEntry = { ...baseEntry, version: 8 };
  assert.equal(cacheB.putLocal(midOutageEntry.key, midOutageEntry), true);

  // 2. Socket reconnects -> re-subscribes to kv:invalidate:v1, clears L1, bumps generation.
  subB.simulateReconnect();
  await new Promise(resolve => setImmediate(resolve));

  assert.equal(cacheB.generation(), generationBeforeReconnect + 1);
  assert.equal(cacheB.getLocal(midOutageEntry.key), null);
  assert.ok(subB.subscriptions.has("kv:invalidate:v1"));

  // 3. Subsequent invalidations over the reconnected subscriber work normally.
  const v9 = { ...baseEntry, version: 9 };
  assert.equal(cacheB.putLocal(v9.key, v9), true);
  await cacheA.publish({
    eventId: "A-post-reconnect",
    op: "delete",
    source: "A",
    committedAt: 5500,
    keys: [{ key: v9.key, version: 10 }]
  });
  assert.equal(cacheB.getLocal(v9.key), null);

  // 4. Calling subscribe() again manually also simulates reconnection cleanly.
  const v11 = { ...baseEntry, version: 11 };
  assert.equal(cacheB.putLocal(v11.key, v11), true);
  const genBeforeManual = cacheB.generation();
  await cacheB.subscribe();
  assert.equal(cacheB.generation(), genBeforeManual + 1);
  assert.equal(cacheB.getLocal(v11.key), null);

  await cacheA.close();
  await cacheB.close();
});

test("ttl, pubsub, and hybrid modes handle dropNext(eventId) and error codes per contract", async () => {
  for (const invalidation of ["ttl", "pubsub", "hybrid"]) {
    const clock = createFakeClock(20_000);
    const bus = createFakeBus();
    const config = { ...defaults.config, cache: "lru", invalidation, ttlMs: 3000 };
    const a = createCache({ config, deps: { clock, bus } });
    const b = createCache({ config, deps: { clock, bus } });
    await a.subscribe();
    await b.subscribe();

    assert.equal(b.putLocal(baseEntry.key, baseEntry), true);
    b.dropNext("drop-once");

    const droppedEvent = {
      eventId: "drop-once",
      op: "update",
      source: "A",
      committedAt: 20_000,
      keys: [{ key: baseEntry.key, version: 8 }]
    };
    await a.publish(droppedEvent);
    // B dropped the notification -> still holds old value immediately after commit.
    assert.deepEqual(b.getLocal(baseEntry.key), baseEntry);

    // Advance 3000ms: ttl & hybrid recover via TTL; pubsub stays stale until a subsequent event arrives.
    clock.advance(3000);
    if (invalidation === "pubsub") {
      assert.deepEqual(b.getLocal(baseEntry.key), baseEntry);
      // Same eventId sent a second time is NOT dropped again.
      await a.publish(droppedEvent);
      assert.equal(b.getLocal(baseEntry.key), null);
    } else {
      assert.equal(b.getLocal(baseEntry.key), null);
    }

    await a.close();
    await b.close();
  }

  // Verify TIMEOUT and UNAVAILABLE error mapping on Redis failures.
  const hub = createMockRedisHub();
  const failingCache = createCache({
    config: { ...defaults.config, cache: "lru", invalidation: "pubsub" },
    deps: {
      createRedis(role, opts) {
        const client = hub.createRedis(role, opts);
        if (role === "sub") {
          client.failConnect = Object.assign(new Error("connect ETIMEDOUT"), { code: "ETIMEDOUT" });
        } else {
          client.failPublish = new Error("Connection is closed.");
        }
        return client;
      }
    }
  });

  await assert.rejects(() => failingCache.subscribe(), { code: "TIMEOUT" });
  await assert.rejects(
    () =>
      failingCache.publish({
        eventId: "A-err",
        op: "update",
        source: "A",
        committedAt: 1,
        keys: [{ key: baseEntry.key, version: 8 }]
      }),
    { code: "UNAVAILABLE" }
  );
  await failingCache.close();

  // When cache="off", publish/subscribe validate events and bypass Redis connections cleanly.
  const countBefore = hub.clients.length;
  const offCache = createCache({
    config: { ...defaults.config, cache: "off", invalidation: "hybrid" },
    deps: { createRedis: hub.createRedis }
  });
  await offCache.subscribe();
  await offCache.publish({
    eventId: "A-off",
    op: "update",
    source: "A",
    committedAt: 1,
    keys: [{ key: baseEntry.key, version: 8 }]
  });
  assert.equal(hub.clients.length, countBefore);
  await offCache.close();
});
