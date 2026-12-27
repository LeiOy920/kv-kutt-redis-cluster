const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createRuntime } = require("../server/kv/runtime");
const { defaults, createCluster, createCache, createDetector, createRouter,
  createFakeClock, createFakeBus } = require("../../contracts");
const entry = require("../../contracts/fixtures/entry.json");
const { key, link } = entry;
const input = { address: "abc" };
const keys = [{ key, version: 8 }];
const config = { ...defaults.config, detector: "sliding", cache: "lru" };
const env = { KV_EXPERIMENT_MODE: "1" };

test("peer deployments without real cluster adapter bypass process-local cluster data after remote writes", async t => {
  let row = entry;
  const runtime = createRuntime({
    config, env: { ...env, KV_INSTANCE_ID: "B", KV_PEER_URL: "http://app-a:3000" },
    deps: { readLinkWithVersion: async () => row, warn() {} }
  });
  t.after(() => runtime.close());
  assert.equal((await runtime.resolve(input)).target, link.target);
  row = { version: 8, link: { ...link, target: "https://example.org/changed" } };
  assert.equal((await runtime.resolve(input)).target, row.link.target);
  row = { version: 9, link: null };
  assert.equal(await runtime.resolve(input), null);
  await runtime.tick();
  const { totals, nodes } = runtime.getSnapshot();
  assert.equal(totals.fallback, 3);
  assert.equal(totals.sql, 3);
  assert.equal(totals.redisReads, 0);
  assert.equal(nodes, null);
});

function setup(t, options = {}) {
  const clock = createFakeClock(10000);
  const cluster = createCluster({ deps: { clock } });
  const cache = createCache({ config, deps: { clock } });
  const deps = {
    clock, cluster, readLinkWithVersion: async () => entry, warn() {},
    factories: { createCache: () => cache }, ...options.deps
  };
  const runtime = createRuntime({ config, env, ...options, deps });
  t.after(() => runtime.close());
  return { runtime, clock, cluster, cache };
}

test("SQL and single baselines bypass cluster, single caches by version", async t => {
  const single = createCluster();
  for (const store of ["sql", "single"]) {
    const { runtime, cluster } = setup(t, { config: { ...defaults.config, store }, deps: { single } });
    const spy = t.mock.method(cluster, "read");
    await runtime.resolve(input);
    await runtime.resolve(input);
    assert.equal(spy.mock.callCount(), 0);
    const { totals } = runtime.getSnapshot();
    assert.equal(totals.sql, store === "sql" ? 2 : 1);
    assert.equal(totals.redisReads, store === "sql" ? 0 : 2);
    if (store === "single") {
      assert.equal((await single.read(key)).version, 7);
      await runtime.afterCommit("update", keys);
      assert.equal(await single.writeIfFresh(key, entry, 3000), false);
    }
  }
});

test("cluster order, hit on second read, per-attempt feedback, rolling vs cumulative counts", async t => {
  const trace = [];
  const { runtime, clock, cluster } = setup(t, { deps: {
    factories: {
      createDetector(options) {
        const detector = createDetector(options);
        traceMethod(detector, "observe");
        return detector;
      },
      createRouter(options) {
        const router = createRouter(options);
        for (const name of ["routeRead", "recordRead"]) traceMethod(router, name);
        return router;
      },
      createCache(options) {
        const value = createCache(options);
        for (const name of ["getLocal", "generation", "putLocal"]) traceMethod(value, name);
        return value;
      }
    },
    async readLinkWithVersion() { trace.push("sql"); clock.advance(12); return entry; }
  } });
  function traceMethod(object, name) {
    const fn = object[name];
    object[name] = (...args) => { trace.push(name); return fn(...args); };
  }
  traceMethod(cluster, "read");
  traceMethod(cluster, "writeIfFresh");
  await runtime.resolve(input);
  await runtime.resolve(input);
  assert.deepEqual(trace, ["observe", "getLocal", "generation", "routeRead", "read", "recordRead",
    "sql", "writeIfFresh", "generation", "putLocal", "observe", "getLocal"]);
  const snapshot = runtime.getSnapshot();
  assert.equal(snapshot.p99Ms, 12);
  assert.equal(snapshot.qps, 0.2);
  assert.equal(snapshot.l1.hitRate, 0.5);
  assert.equal(snapshot.totals.redisReads, 1);
  assert.ok(!JSON.stringify(snapshot).includes(link.target));
  clock.advance(10000);
  assert.equal(runtime.getSnapshot().requests, 0);
  assert.deepEqual(runtime.getSnapshot().totals, snapshot.totals);
});

test("paused SQL v7 resumes after v8 commit, primary and L1 reject stale fills", async t => {
  const paused = Promise.withResolvers(), resume = Promise.withResolvers();
  const { runtime, cache, cluster, clock } = setup(t, {
    deps: { async readLinkWithVersion() { paused.resolve(); await resume.promise; return entry; } }
  });
  const attempt = t.mock.method(cluster, "writeIfFresh");
  const slow = runtime.resolve(input);
  await paused.promise;
  await runtime.afterCommit("update", keys);
  resume.resolve();
  await slow;
  assert.equal(await attempt.mock.calls[0].result, false);
  assert.equal(cache.putLocal(key, entry, { now: clock.now(), level: 1 }), false);
  assert.equal(cache.getLocal(key), null);
  assert.equal(await cluster.read(key), null);
  assert.ok(cache.stats().staleRejected > 0);
});

test("generation changes during a fill and the five-second deadline prevent late insertion", async t => {
  for (const reconnect of [false, true]) {
    const { runtime, clock, cluster, cache } = setup(t, { deps: {
      async readLinkWithVersion() {
        if (reconnect) await cache.subscribe();
        else clock.advance(5001);
        return entry;
      }
    } });
    await cache.subscribe();
    const put = t.mock.method(cache, "putLocal");
    await runtime.resolve(input);
    assert.equal(put.mock.callCount(), 0);
    assert.equal(!!await cluster.read(key), reconnect);
  }
});

test("private, banned, expired and preview reads never populate caches, business TTL caps fills", async t => {
  let row;
  const { runtime, clock, cluster, cache } = setup(t, { deps: {
    readLinkWithVersion: async () => ({ version: 7, link: row })
  } });
  for (const extra of [{ password: "secret" }, { banned: true }, { expire_in: new Date(9999) }, {}]) {
    row = { ...link, ...extra };
    await runtime.resolve({ ...input, preview: !Object.keys(extra).length });
    assert.equal(await cluster.read(key), null);
    assert.equal(cache.getLocal(key), null);
  }
  row = { ...link, expire_in: new Date(clock.now() + 500) };
  await runtime.resolve(input);
  assert.equal(cluster.remainingTtlMs(key), 500);
  clock.advance(500);
  assert.equal(await runtime.resolve(input), null);
  assert.ok(!JSON.stringify(runtime.getSnapshot()).includes("secret"));
});

test("cluster outage falls through to SQL without negative caching and SQL errors remain errors", async t => {
  let unavailable = false;
  const { runtime, cluster, cache } = setup(t, { deps: {
    async readLinkWithVersion() { if (unavailable) throw Error("offline"); return entry; }
  } });
  cluster.read = async () => { throw Error("down"); };
  const write = t.mock.method(cluster, "writeIfFresh");
  assert.equal((await runtime.resolve(input)).id, link.id);
  unavailable = true;
  await assert.rejects(runtime.resolve(input), /offline/);
  assert.equal(write.mock.callCount(), 0);
  assert.equal(cache.stats().size, 0);
  assert.equal(runtime.getSnapshot().totals.fallback, 2);
  assert.equal(runtime.getSnapshot().errorRate, 0.5);
});

test("B coordinates primary, A replicas and publish in order, retry only failed invalidations", async t => {
  const order = [];
  const { runtime, cache, cluster } = setup(t, {
    env: { ...env, KV_INSTANCE_ID: "B" },
    deps: { async peer(name, event) { order.push(name); assert.equal(event.source, "B"); } }
  });
  cache.invalidate = () => order.push("local");
  cache.publish = async () => order.push("publish");
  cluster.invalidate = async () => { order.push("primary"); throw Error("offline"); };
  const event = await runtime.afterCommit("delete", keys);
  assert.equal(event.eventId, "B-1");
  assert.deepEqual(order, ["local", "primary", "invalidate", "publish"]);
  assert.deepEqual(runtime.pending(), [key]);
  await runtime.resolve(input);
  assert.equal(runtime.getSnapshot().totals.redisReads, 0);
  cluster.invalidate = async () => order.push("retry");
  await runtime.tick();
  assert.deepEqual(runtime.pending(), []);
  assert.deepEqual(order.slice(4), ["retry"]);
});

test("A merges both complete snapshots, holds on stale peer, B clears stale and unreachable routes", async t => {
  const clock = createFakeClock(10000);
  const cluster = createCluster({ deps: { clock } });
  const bus = createFakeBus();
  const adaptive = { ...config, replicas: "adaptive" };
  const levels = { A: 1, B: 2 };
  let down = false;
  function instance(id, other) {
    return setup(t, {
      config: adaptive, env: { ...env, KV_INSTANCE_ID: id },
      deps: { clock, cluster, bus, factories: {
        createDetector(options) {
          return { ...createDetector(options), snapshot: () => levels[id] ? [{ key, level: levels[id] }] : [] };
        }
      }, async peer(name) { if (down) throw Error(); return other()[name](); } }
    }).runtime;
  }
  const a = instance("A", () => b), b = instance("B", () => a);
  await cluster.writeIfFresh(key, entry, 60000);
  await b.tick();
  await a.tick();
  await b.tick();
  assert.equal(a.routes().items[0].copies.length, 2);
  assert.deepEqual(b.routes(), a.routes());
  clock.advance(3001);
  levels.A = levels.B = 0;
  await a.tick();
  assert.equal(a.routes().items[0].copies.length, 2);
  await b.tick();
  assert.deepEqual(b.routes().items, []);
  await a.tick();
  assert.deepEqual(a.routes().items, []);
  levels.A = 1;
  await a.tick();
  await b.tick();
  assert.equal(b.routes().items[0].copies.length, 1);
  down = true;
  await b.tick();
  assert.deepEqual(b.routes().items, []);
});

test("fixed keys work without detection, copy failure falls back, config change reclaims copies", async t => {
  const fixed = { ...defaults.config, replicas: "fixed", fixedKeys: [key], fixedCount: 1 };
  const { runtime, cluster } = setup(t, { config: fixed });
  await cluster.writeIfFresh(key, entry, 60000);
  await runtime.tick();
  const copy = runtime.routes().items[0].copies[0].key;
  await runtime.resolve(input);
  cluster.discardCopy(copy);
  await runtime.resolve(input);
  assert.deepEqual(runtime.getSnapshot().reads, { original: 2, copy: 0, fallback: 1, sql: 0 });
  assert.equal(runtime.getSnapshot().totals.redisReads, 3);
  await runtime.tick();
  assert.ok(await cluster.read(copy));
  await runtime.applyConfig({ ...defaults.config, store: "sql" });
  assert.equal(await cluster.read(copy), null);
  assert.equal(runtime.getConfig().revision, 1);
  assert.equal(runtime.getSnapshot().requests, 0);
});

test("switching back after SQL writes invalidates dormant Redis data before serving reads", async t => {
  for (const store of ["single", "cluster"]) {
    let row = entry;
    const redis = createCluster();
    const { runtime } = setup(t, {
      config: { ...defaults.config, store },
      deps: { [store]: redis, readLinkWithVersion: async () => row }
    });
    await runtime.resolve(input);
    assert.ok(await redis.read(key));
    await runtime.applyConfig({ ...runtime.getConfig(), store: "sql" });
    row = { version: 8, link: null };
    await runtime.afterCommit("delete", keys);
    await runtime.applyConfig({ ...runtime.getConfig(), store });
    assert.equal(await runtime.resolve(input), null);
    assert.equal(await redis.writeIfFresh(key, entry, 60000), false);
  }
});

test("a successful physical v7 read delayed until after invalidation is rejected by L1 itself", async t => {
  const { runtime, cache, cluster } = setup(t);
  const paused = Promise.withResolvers(), resume = Promise.withResolvers();
  const put = t.mock.method(cache, "putLocal");
  cluster.read = async () => { paused.resolve(); await resume.promise; return entry; };
  const slow = runtime.resolve(input);
  await paused.promise;
  await runtime.afterCommit("update", keys);
  resume.resolve();
  await slow;
  assert.equal(put.mock.calls.length, 1);
  assert.equal(put.mock.calls[0].result, false);
  assert.equal(cache.getLocal(key), null);
});

test("retry withdraws failed copy without replaying primary invalidation", async t => {
  const fixed = { ...defaults.config, replicas: "fixed", fixedKeys: [key], fixedCount: 1 };
  const { runtime, cluster } = setup(t, { config: fixed });
  await cluster.writeIfFresh(key, entry, 60000);
  await runtime.tick();
  const copy = runtime.routes().items[0].copies[0].key;
  const invalidate = cluster.invalidate;
  cluster.invalidate = async (physical, version) => {
    if (physical === copy) throw Error("offline");
    return invalidate(physical, version);
  };
  await runtime.afterCommit("delete", keys);
  assert.deepEqual(runtime.pending(), [copy]);
  assert.deepEqual(runtime.routes().items, []);
  cluster.invalidate = invalidate;
  await runtime.tick();
  assert.deepEqual(runtime.pending(), []);
  assert.equal(await cluster.read(copy), null);
});
