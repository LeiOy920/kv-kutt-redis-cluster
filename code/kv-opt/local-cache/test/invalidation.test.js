"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const net = require("node:net");
const { EventEmitter, once } = require("node:events");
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

  // 1. Socket drops -> L1 cleared and L1 reads/writes paused immediately during outage.
  subB.simulateDisconnect();
  assert.equal(cacheB.getLocal(baseEntry.key), null);

  // Writes while disconnected must be rejected so L1 cannot backfill stale data offline.
  const midOutageEntry = { ...baseEntry, version: 8 };
  assert.equal(cacheB.putLocal(midOutageEntry.key, midOutageEntry), false);

  // 2. Socket reconnects -> re-subscribes to kv:invalidate:v1, clears L1, bumps generation, resumes L1.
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

test("P1 regression: initial resubscribe failure pauses L1 reads/writes, logs warning, retries and recovers", async () => {
  const hub = createMockRedisHub();
  const clock = createFakeClock(10_000);
  const warnings = [];
  const config = { ...defaults.config, cache: "lru", invalidation: "pubsub" };

  const cacheA = createCache({
    config,
    deps: { clock, createRedis: hub.createRedis, warn: (...args) => warnings.push(args) }
  });
  const cacheB = createCache({
    config,
    deps: {
      clock,
      createRedis: hub.createRedis,
      resubscribeRetryMs: 25,
      resubscribeMaxRetryMs: 80,
      warn: (...args) => warnings.push(args)
    }
  });
  await cacheA.subscribe();
  await cacheB.subscribe();

  const subB = hub.clients[1];
  assert.equal(cacheB.putLocal(baseEntry.key, baseEntry), true);
  assert.deepEqual(cacheB.getLocal(baseEntry.key), baseEntry);

  // Simulate disconnect followed by TCP ready, but first SUBSCRIBE fails!
  subB.failSubscribe = new Error("ERR simulated subscribe failure");
  subB.simulateDisconnect();
  subB.simulateReconnect();
  await new Promise(resolve => setImmediate(resolve));

  // Connection is "ready", yet subscription failed -> warning logged, L1 strictly paused!
  assert.equal(subB.status, "ready");
  assert.equal(cacheB.generation(), 0);
  assert.ok(warnings.length >= 1);
  assert.match(String(warnings[0][0]), /resubscribe failed/i);

  // Attempting to read or backfill v7 while unsubscribed must NOT serve or store v7.
  assert.equal(cacheB.getLocal(baseEntry.key), null);
  assert.equal(cacheB.putLocal(baseEntry.key, baseEntry), false);

  // Instance A publishes v8 ban while B's subscription is still unrecovered.
  await cacheA.publish({
    eventId: "A-ban-v8",
    op: "ban",
    source: "A",
    committedAt: 10_100,
    keys: [{ key: baseEntry.key, version: 8 }]
  });
  assert.equal(cacheB.getLocal(baseEntry.key), null);

  // Allow subsequent automatic retry to succeed.
  subB.failSubscribe = null;
  await new Promise(resolve => setTimeout(resolve, 90));

  assert.equal(cacheB.generation(), 1);
  assert.ok(subB.subscriptions.has("kv:invalidate:v1"));
  assert.equal(cacheB.getLocal(baseEntry.key), null);

  // Once recovered, fresh v9 can be cached and invalidated normally via Pub/Sub.
  const v9 = { ...baseEntry, version: 9 };
  assert.equal(cacheB.putLocal(v9.key, v9), true);
  assert.deepEqual(cacheB.getLocal(v9.key), v9);
  await cacheA.publish({
    eventId: "A-del-v10",
    op: "delete",
    source: "A",
    committedAt: 10_300,
    keys: [{ key: v9.key, version: 10 }]
  });
  assert.equal(cacheB.getLocal(v9.key), null);

  await cacheA.close();
  await cacheB.close();
});

function parseRespCommands(bufferState) {
  const commands = [];
  let offset = 0;
  const buf = bufferState.buf;

  while (offset < buf.length) {
    if (buf[offset] !== 0x2a) break; // '*'
    const lineEnd = buf.indexOf("\r\n", offset);
    if (lineEnd === -1) break;
    const count = Number(buf.slice(offset + 1, lineEnd).toString("utf8"));
    let cursor = lineEnd + 2;
    const args = [];
    let complete = true;
    for (let i = 0; i < count; i++) {
      if (cursor >= buf.length || buf[cursor] !== 0x24) {
        complete = false;
        break;
      }
      const lenEnd = buf.indexOf("\r\n", cursor);
      if (lenEnd === -1) {
        complete = false;
        break;
      }
      const byteLen = Number(buf.slice(cursor + 1, lenEnd).toString("utf8"));
      const valStart = lenEnd + 2;
      const valEnd = valStart + byteLen;
      if (valEnd + 2 > buf.length) {
        complete = false;
        break;
      }
      args.push(buf.slice(valStart, valEnd).toString("utf8"));
      cursor = valEnd + 2;
    }
    if (!complete) break;
    commands.push(args);
    offset = cursor;
  }

  bufferState.buf = buf.slice(offset);
  return commands;
}

function bulk(str) {
  const b = Buffer.from(String(str), "utf8");
  return `$${b.length}\r\n${b.toString("utf8")}\r\n`;
}

test("P1 regression (real ioredis TCP): real socket drop + rejected first SUBSCRIBE recovers cleanly", async t => {
  const channelSubs = new Map(); // channel -> Set<net.Socket>
  const allSockets = new Set();
  let subscribeCalls = 0;
  let remainingSubscribeFailures = 0;
  let activeSubSocket = null;

  const server = net.createServer(socket => {
    allSockets.add(socket);
    const state = { buf: Buffer.alloc(0) };
    socket.on("close", () => {
      allSockets.delete(socket);
      for (const subs of channelSubs.values()) subs.delete(socket);
    });
    socket.on("error", () => {});
    socket.on("data", chunk => {
      state.buf = Buffer.concat([state.buf, chunk]);
      for (const cmd of parseRespCommands(state)) {
        const name = cmd[0].toUpperCase();
        if (name === "INFO") {
          socket.write(bulk("redis_version:7.2.0\r\nrole:master\r\n"));
        } else if (name === "PING") {
          socket.write("+PONG\r\n");
        } else if (name === "CLIENT" || name === "SELECT" || name === "AUTH") {
          socket.write("+OK\r\n");
        } else if (name === "SUBSCRIBE") {
          subscribeCalls++;
          activeSubSocket = socket;
          if (remainingSubscribeFailures > 0) {
            remainingSubscribeFailures--;
            socket.write("-ERR simulated transient subscribe failure\r\n");
            continue;
          }
          const ch = cmd[1];
          if (!channelSubs.has(ch)) channelSubs.set(ch, new Set());
          channelSubs.get(ch).add(socket);
          socket.write(`*3\r\n${bulk("subscribe")}${bulk(ch)}:1\r\n`);
        } else if (name === "PUBLISH") {
          const [, ch, payload] = cmd;
          const targets = channelSubs.get(ch);
          let count = 0;
          if (targets) {
            for (const sub of [...targets]) {
              if (!sub.destroyed) {
                sub.write(`*3\r\n${bulk("message")}${bulk(ch)}${bulk(payload)}`);
                count++;
              }
            }
          }
          socket.write(`:${count}\r\n`);
        } else {
          socket.write("+OK\r\n");
        }
      }
    });
  });

  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = server.address().port;
  const env = { REDIS_HOST: "127.0.0.1", REDIS_PORT: String(port) };
  const warnings = [];
  const config = { ...defaults.config, cache: "lru", invalidation: "pubsub" };

  const cacheA = createCache({ config, deps: { env, warn: (...a) => warnings.push(a) } });
  const cacheB = createCache({
    config,
    deps: {
      env,
      resubscribeRetryMs: 80,
      resubscribeMaxRetryMs: 160,
      warn: (...a) => warnings.push(a)
    }
  });

  t.after(async () => {
    await cacheA.close();
    await cacheB.close();
    for (const s of allSockets) s.destroy();
    server.close();
  });

  await cacheB.subscribe();
  assert.equal(subscribeCalls, 1);
  assert.equal(cacheB.generation(), 0);
  assert.equal(cacheB.putLocal(baseEntry.key, baseEntry), true);
  assert.deepEqual(cacheB.getLocal(baseEntry.key), baseEntry);

  // Drop B's real TCP subscriber socket and make the first 2 reconnect SUBSCRIBEs fail with -ERR!
  remainingSubscribeFailures = 2;
  activeSubSocket.destroy();

  // Wait for ioredis to reconnect TCP ("ready") and hit the first -ERR subscribe failure.
  for (let i = 0; i < 40 && warnings.length === 0; i++) {
    await new Promise(r => setTimeout(r, 20));
  }
  assert.ok(warnings.length >= 1, "Expected resubscribe failure warning");

  // Exact reproduction of T1's P1 table: TCP is ready, generation still 0, yet L1 MUST pause reads/writes!
  assert.equal(cacheB.generation(), 0);
  assert.equal(cacheB.getLocal(baseEntry.key), null);
  assert.equal(cacheB.putLocal(baseEntry.key, baseEntry), false);
  await cacheA.publish({
    eventId: "real-tcp-v8-ban-during-unrecovered",
    op: "ban",
    source: "A",
    committedAt: Date.now(),
    keys: [{ key: baseEntry.key, version: 8 }]
  });
  assert.equal(cacheB.getLocal(baseEntry.key), null);

  // Wait for automatic retry to exhaust remainingSubscribeFailures and recover subscription.
  for (let i = 0; i < 40 && cacheB.generation() < 1; i++) {
    await new Promise(r => setTimeout(r, 25));
  }
  assert.equal(cacheB.generation(), 1);
  assert.equal(cacheB.getLocal(baseEntry.key), null);

  // Verify live TCP Pub/Sub works end-to-end after recovery.
  const v9 = { ...baseEntry, version: 9 };
  assert.equal(cacheB.putLocal(v9.key, v9), true);
  await cacheA.publish({
    eventId: "real-tcp-v10",
    op: "ban",
    source: "A",
    committedAt: Date.now(),
    keys: [{ key: v9.key, version: 10 }]
  });
  for (let i = 0; i < 20 && cacheB.getLocal(v9.key) !== null; i++) {
    await new Promise(r => setTimeout(r, 15));
  }
  assert.equal(cacheB.getLocal(v9.key), null);
});
