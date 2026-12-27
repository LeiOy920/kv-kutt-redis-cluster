const { test } = require("node:test");
const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const { createFakeClock, createFakeSlotTable, buildCopyKey, defaults } = require("../../../contracts");
const entry = require("../../../contracts/fixtures/entry.json");
const { createCluster } = require("..");

const { key } = entry;
const invalid = { code: "INVALID" };

test("CRC16/XMODEM handles range boundaries, Unicode, fixtures and first hashtag only", async () => {
  const { ranges, samples } = createFakeSlotTable();
  const cluster = createCluster({ deps: { client: {}, slotTable: { ranges } } });
  for (const [name, slot, nodeId] of [["k596", 0, "m1"], ["k13535", 5461, "m2"], ["k10322", 16383, "m3"]]) {
    assert.deepEqual(await cluster.getSlotOwner(name), { slot, nodeId });
  }
  for (const { key, slot, nodeId } of samples) {
    assert.deepEqual(await cluster.getSlotOwner(key), { slot, nodeId });
  }
  assert.deepEqual(await cluster.getSlotOwner("a{abc}z"), await cluster.getSlotOwner("abc"));
  for (const name of ["测试", "a{}{abc}", "a{abc", "x{one}{two}"]) {
    assert.deepEqual(await cluster.getSlotOwner(name), createFakeSlotTable().getSlotOwner(name));
  }
  await assert.rejects(cluster.getSlotOwner(null), invalid);
});

test("caches one concurrent CLUSTER SLOTS request, refreshes explicitly and on redirect", async () => {
  const client = new EventEmitter();
  let boundary = 5461, requests = 0, failure;
  client.cluster = async op => {
    assert.equal(op, "SLOTS");
    requests++;
    return [
      [boundary, 10922, ["b", 6379]], [10923, 16383, ["c", 6379]], [0, boundary - 1, ["a", 6379]]
    ];
  };
  client.eval = async () => { throw Error(failure); };
  const cluster = createCluster({ deps: { client } });
  const owner = async () => (await cluster.getSlotOwner("k13535")).nodeId;
  assert.deepEqual(await Promise.all([owner(), owner()]), ["m2", "m2"]);
  boundary++;
  assert.equal(await owner(), "m2");
  assert.equal(requests, 1);
  await cluster.refreshSlots();
  assert.equal(await owner(), "m1");
  for (failure of ["MOVED 5461 b:6379", "CLUSTERDOWN state fail"]) {
    boundary--;
    await assert.rejects(cluster.read(key), { code: "UNAVAILABLE" });
    assert.equal(await owner(), "m2");
    boundary++;
    client.emit("refresh");
    assert.equal(await owner(), "m1");
  }
  assert.equal(requests, 6);
  failure = "Command timed out";
  await assert.rejects(cluster.read(key), { code: "TIMEOUT" });
  await assert.rejects(cluster.remainingTtlMs(key), { code: "TIMEOUT" });
  await assert.rejects(cluster.discardCopy(buildCopyKey(1, 0, key)), { code: "TIMEOUT" });
  client.cluster = async () => [];
  await assert.rejects(cluster.refreshSlots(), { code: "UNAVAILABLE" });
  await cluster.close();
  assert.equal(client.listenerCount("refresh"), 0);
  await assert.rejects(cluster.read(key), { code: "UNAVAILABLE" });
});

// Model Redis' single-command serialization and independently advance server time.
function fakeRedis(clock) {
  const rows = new Map();
  return {
    rows,
    async eval(script, count, physical, op, version, guard, until, data, deadline) {
      assert.equal(count, 1);
      assert.match(script, /redis.call\('TIME'\)/);
      assert.equal(script.match(/'HMGET'/g).length, 1);
      assert.match(script, /if op == 'read' then\s+local fields = redis.call\('HMGET', key, 'until', 'data'\)/);
      assert.doesNotMatch(script, /PTTL/i);
      assert.match(script, /redis.call\('PEXPIRE', key, ARGV\[3\]\)/);
      const now = clock.now();
      if (rows.get(physical)?.guardUntil <= now) rows.delete(physical);
      const last = rows.get(physical);
      if (op === "read") return last?.until > now ? last.data : null;
      if (op === "ttl") return last?.until > now ? last.until - now : 0;
      if (op === "discard") {
        assert.ok(version === "" || Number.isSafeInteger(version));
        if (!last || (version !== "" && version < last.version)) return 0;
        const active = last.until > now;
        delete last.data;
        delete last.until;
        return active ? 1 : 0;
      }
      if (version < last?.version || (op === "invalidate" && version === last?.version)) return 0;
      if (op === "write" && (until <= now || deadline < now)) return 0;
      rows.set(physical, { version, data, until, guardUntil: now + guard });
      return 1;
    }
  };
}

test("remaining TTL follows server time and logical expiry independently of the version guard", async () => {
  const clock = createFakeClock(100);
  const server = createFakeClock(100);
  const client = fakeRedis(server);
  const cluster = createCluster({ deps: { clock, client } });
  const copy = buildCopyKey(2, 63, key);
  assert.equal(await cluster.remainingTtlMs(key), 0);
  await cluster.writeIfFresh(key, { ...entry, expiresAt: 600 }, 1000);
  await cluster.writeIfFresh(copy, entry, 750);
  assert.equal(await cluster.remainingTtlMs(key), 500);
  assert.equal(await cluster.remainingTtlMs(copy), 750);
  server.advance(137);
  assert.equal(await cluster.remainingTtlMs(key), 363);
  assert.equal(await cluster.remainingTtlMs(copy), 613);
  server.advance(363);
  assert.equal(await cluster.remainingTtlMs(key), 0);
  assert.equal(client.rows.get(key).guardUntil, 120100);
  await cluster.invalidate(copy, 8);
  assert.equal(await cluster.remainingTtlMs(copy), 0);
});

test("discard preserves the floor and guard, allows reheating and protects newer copies", async () => {
  const clock = createFakeClock();
  const client = fakeRedis(clock);
  const cluster = createCluster({ deps: { clock, client } });
  const copy = buildCopyKey(1, 0, key);
  const older = { ...entry, version: 6 };
  assert.equal(await cluster.discardCopy(copy), false);
  assert.equal(client.rows.size, 0);
  await cluster.writeIfFresh(copy, entry, 100);
  clock.advance(10);
  assert.equal(await cluster.discardCopy(copy, 6), false);
  assert.deepEqual(await cluster.read(copy), entry);
  assert.equal(await cluster.remainingTtlMs(copy), 90);
  assert.equal(await cluster.discardCopy(copy, 7), true);
  assert.deepEqual(client.rows.get(copy), { version: 7, guardUntil: 120000 });
  assert.equal(await cluster.read(copy), null);
  assert.equal(await cluster.remainingTtlMs(copy), 0);
  assert.equal(await cluster.discardCopy(copy), false);
  assert.equal(await cluster.writeIfFresh(copy, older, 100), false);
  assert.equal(await cluster.writeIfFresh(copy, entry, 100), true);
  assert.equal(await cluster.discardCopy(copy), true);
  assert.equal(await cluster.writeIfFresh(copy, entry, 100), true);
  assert.equal(await cluster.discardCopy(copy, 9), true);
  assert.equal(await cluster.invalidate(copy, 8), true);
  assert.equal(await cluster.writeIfFresh(copy, entry, 100), false);
  assert.equal(await cluster.writeIfFresh(copy, { ...entry, version: 8 }, 100), true);
  clock.advance(100);
  assert.equal(await cluster.discardCopy(copy, 8), false);
  assert.deepEqual(client.rows.get(copy), { version: 8, guardUntil: 120010 });
});

test("TTL and discard use the benchmark namespace and leave ordinary copies alone", async () => {
  const clock = createFakeClock();
  const client = fakeRedis(clock);
  const cluster = createCluster({ deps: { clock, client } });
  const bench = createCluster({ deps: { clock, client, bench: { runId: "run", ttlMs: 200 } } });
  const copy = buildCopyKey(1, 1, key);
  await cluster.writeIfFresh(copy, entry, 500);
  await bench.writeIfFresh(copy, entry, 500);
  assert.equal(await bench.remainingTtlMs(copy), 200);
  assert.equal(await bench.discardCopy(copy), true);
  assert.equal(await bench.remainingTtlMs(copy), 0);
  assert.equal(await cluster.remainingTtlMs(copy), 500);
});

test("TTL and discard reject malformed keys and discard requires a copy and a valid optional version", async () => {
  const cluster = createCluster({ deps: { client: {} } });
  for (const bad of [null, "x", "link:bad", "copy:1:0:x", "copy:1:01:" + key, "copy:1:64:" + key, "copy:3:0:" + key]) {
    await assert.rejects(cluster.remainingTtlMs(bad), invalid);
    await assert.rejects(cluster.discardCopy(bad), invalid);
  }
  await assert.rejects(cluster.discardCopy(key), invalid);
  for (const version of [-1, 1.5, "8", null, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(cluster.discardCopy(buildCopyKey(1, 0, key), version), invalid);
  }
});

test("atomic floor permits equal-version refill and rejects old writes and out-of-order invalidations", async () => {
  const clock = createFakeClock(10);
  const client = fakeRedis(clock);
  const cluster = createCluster({ config: defaults.config, deps: { client, clock, instanceId: "A" } });
  const v8 = { ...entry, version: 8 };
  assert.equal(await cluster.writeIfFresh(key, entry, 10000), true);
  assert.deepEqual(await cluster.read(key), entry);
  assert.equal(await cluster.invalidate(key, 8), true);
  assert.equal(await cluster.read(key), null);
  assert.equal(await cluster.writeIfFresh(key, entry, 10000), false);
  assert.equal(await cluster.invalidate(key, 8), false);
  assert.equal(await cluster.writeIfFresh(key, v8, 10000), true);
  assert.equal(await cluster.invalidate(key, 7), false);
  assert.equal(await cluster.invalidate(key, 8), false);
  assert.deepEqual(await cluster.read(key), v8);
  assert.equal(client.rows.get(key).guardUntil, 120010);
  clock.advance(10000);
  assert.equal(await cluster.read(key), null);
  assert.equal(await cluster.writeIfFresh(key, entry, 1), false);
  clock.advance(110000);
  assert.equal(await cluster.writeIfFresh(key, entry, 1), true);
});

test("copy preserves primary key, respects business expiry and TTL cap, rejects late arrivals", async () => {
  const clock = createFakeClock();
  const server = createFakeClock();
  const client = fakeRedis(server);
  const cluster = createCluster({ deps: { client, clock } });
  const copy = buildCopyKey(2, 63, key);
  assert.equal(await cluster.writeIfFresh(copy, entry, 999999), true);
  assert.deepEqual(await cluster.read(copy), entry);
  assert.equal(client.rows.get(copy).until, defaults.cluster.maxTtlMs);
  assert.equal(await cluster.writeIfFresh(key, { ...entry, expiresAt: 500 }, 1000), true);
  server.advance(500);
  assert.equal(await cluster.read(key), null);
  server.advance(5000);
  assert.equal(await cluster.writeIfFresh(key, entry, 60000), false);
  assert.equal(await cluster.invalidate(copy, 8), true);
  assert.equal(await cluster.read(copy), null);
});

test("bad metadata, protected mappings, noncanonical keys and corrupted reads fail safely", async () => {
  const clock = createFakeClock(100);
  const client = fakeRedis(clock);
  const cluster = createCluster({ deps: { clock, client } });
  for (const update of [{ banned: true }, { password: "test" }]) {
    assert.equal(await cluster.writeIfFresh(key, { ...entry, link: { ...entry.link, ...update } }, 10), false);
  }
  assert.equal(await cluster.writeIfFresh(key, { ...entry, expiresAt: 99 }, 1000), false);
  assert.equal(await cluster.writeIfFresh(key, entry, -1), false);
  for (const physical of ["link:default:other", "copy:1:64:" + key, "copy:1:01:" + key, "x"]) {
    await assert.rejects(cluster.writeIfFresh(physical, entry, 1000), invalid);
  }
  for (const version of [-1, 1.5, "8", Infinity]) await assert.rejects(cluster.invalidate(key, version), invalid);
  await assert.rejects(cluster.writeIfFresh(key, { ...entry, version: -1 }, 5), invalid);
  assert.equal(client.rows.size, 0);
  for (const data of ["{", "{}", JSON.stringify({ ...entry, link: { ...entry.link, banned: true } })]) {
    client.eval = async () => data;
    await assert.rejects(cluster.read(key), invalid);
  }
});

test("real factory reads environment only when a client isn't injected", async () => {
  assert.throws(() => createCluster({ deps: { env: {} } }), invalid);
  const cluster = createCluster({ deps: { env: { KV_CLUSTER_NODES: "localhost:6379" } } });
  await cluster.close();
  await cluster.close();
});
