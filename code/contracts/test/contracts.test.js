const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const {
  defaults, ERROR_CODES, createKvError, buildLinkKey, parseLinkKey, buildCopyKey,
  validateConfig, validateEntry, validateCommitEvent
} = require("..");
const config = require("../fixtures/config.json");
const entry = require("../fixtures/entry.json");
const rename = require("../fixtures/commit-rename.json");
const invalid = { code: "INVALID" };

test("all nine JSON fixtures parse and config matches protocol defaults", () => {
  const dir = path.join(__dirname, "../fixtures");
  const files = fs.readdirSync(dir);
  assert.equal(files.length, 9);
  for (const file of files) JSON.parse(fs.readFileSync(path.join(dir, file), "utf8"));
  assert.deepEqual(defaults.config, config);
  assert.equal(defaults.channel, "kv:invalidate:v1");
  assert.deepEqual(defaults.ports, { A: 3001, B: 3002, dashboard: 3100, mock: 3101 });
  assert.deepEqual(defaults.auth, {
    experimentEnv: "KV_EXPERIMENT_MODE",
    eventIdHeader: "X-KV-Event-Id",
    internalHeader: "X-KV-Internal-Token", internalEnv: "KV_INTERNAL_TOKEN",
    adminHeader: "X-KV-Admin-Token", adminEnv: "KV_ADMIN_TOKEN"
  });
  assert.equal(defaults.paths.reset, "/internal/kv/reset");
  assert.equal(defaults.paths.dropNext, "/internal/kv/test/drop-next");
  assert.equal(defaults.paths.run, "/internal/kv/run");
});

test("metrics schema, counters, route shape and redaction", () => {
  const m = require("../fixtures/metrics.json");
  assert.equal(m.schema, 1);
  assert.equal(m.instanceId, "A");
  assert.equal(m.at - m.totals.since, m.windowMs);
  assert.equal(m.qps, m.requests * 1000 / m.windowMs);
  assert.equal(m.errors / m.requests, m.errorRate);
  assert.equal(m.p99Ms, 12);
  assert.equal(m.revision, 3);
  assert.equal(m.l1.hits / (m.l1.hits + m.l1.misses), m.l1.hitRate);
  assert.equal(m.reads.original + m.reads.copy + m.reads.sql, m.l1.misses);
  assert.deepEqual(m.totals, {
    since: 1799999990000, ...m.reads, redisReads: 144, l1Hits: m.l1.hits, l1Misses: m.l1.misses
  });
  assert.deepEqual(m.nodes, [{
    nodeId: "m1", role: "master", healthy: true, masterId: null, readQps: 80, usedBytes: 123456
  }]);
  assert.deepEqual(m.hot, [{ key: entry.key, rate: 12, level: 1 }]);
  assert.deepEqual(m.routes, [{ key: entry.key, copies: [{ key: buildCopyKey(1, 2, entry.key), nodeId: "m2" }] }]);
  assert.doesNotMatch(JSON.stringify(m), /https?:|password|token|user_id/i);
});

test("E4, E3 and E6 plans include a full configuration and scenario fields", () => {
  const e4 = require("../fixtures/plan-e4.json");
  const e3 = require("../fixtures/plan-e3.json");
  const e6 = require("../fixtures/plan-e6.json");
  for (const plan of [e4, e3, e6]) {
    assert.equal(plan.runId, "20270101-090000-" + plan.experiment + "-B-r1");
    for (const name of ["mode", "seed", "datasetSize", "users", "readPct", "alpha", "instances"]) {
      assert.deepEqual(plan[name], defaults.experiment[name]);
    }
    assert.equal(plan.group, "B");
    assert.equal(plan.repeat, 1);
    validateConfig(plan.config);
  }
  assert.deepEqual(e4.config, { ...config, replicas: "fixed", fixedCount: 1, ...defaults.experiment.e4 });
  assert.equal(e4.traffic, "zipf");
  assert.equal(e4.durationSec, 60);
  assert.equal(e4.warmupSec, 15);
  assert.equal(e3.algorithm, "sliding");
  assert.equal(e3.config.detector, e3.algorithm);
  assert.equal(e3.durationSec, defaults.experiment.e3.durationSec);
  assert.ok(e3.tracePath && !path.isAbsolute(e3.tracePath));
  assert.deepEqual(e6.config, { ...config, cache: "lru", invalidation: "pubsub" });
  assert.ok(defaults.experiment.e6.loss.includes(e6.loss));
  assert.equal(e6.pollMs, 50);
  assert.equal(e6.observationMs, 10000);
});

test("all KV errors retain code, message and cause", () => {
  const cause = new Error("dependency");
  assert.deepEqual(Object.values(ERROR_CODES), ["TIMEOUT", "UNAVAILABLE", "INVALID", "STALE"]);
  for (const code of Object.values(ERROR_CODES)) {
    const error = createKvError(code, "failed", cause);
    assert.ok(error instanceof Error);
    assert.equal(error.message, "failed");
    assert.equal(error.code, code);
    assert.equal(error.cause, cause);
  }
  assert.throws(() => createKvError("OTHER", "unknown"), invalid);
});

test("keys encode each component, distinguish zero, and reject malformed keys", () => {
  for (const domain of [null, undefined, ""]) assert.equal(buildLinkKey(domain, "abc"), entry.key);
  assert.deepEqual(parseLinkKey(entry.key), { domainId: null, address: "abc" });
  assert.equal(buildLinkKey(0, "abc"), "link:0:abc");
  const address = "短码+:%/ ?";
  assert.deepEqual(parseLinkKey(buildLinkKey("a:b", address)), { domainId: "a:b", address });
  assert.equal(buildLinkKey(42, "a+b"), "link:42:a%2Bb");
  assert.equal(buildCopyKey(2, 63, entry.key), "copy:2:63:" + entry.key);
  for (const key of [null, 1, "l:x:y", "link:x:", "link::y", "link:x:a:b", "link:x:%", "link:x:a/b"]) {
    assert.throws(() => parseLinkKey(key), invalid);
  }
  for (const args of [[0, 0], [3, 1], [1, -1], [1, 64], [1, 0.5]]) {
    assert.throws(() => buildCopyKey(...args, entry.key), invalid);
  }
});

test("validate every combination of policy enums", () => {
  for (const store of ["sql", "single", "cluster"])
    for (const detector of ["off", "fixed", "sliding", "cms"])
      for (const replicas of ["off", "fixed", "adaptive"])
        for (const cache of ["off", "lru", "lfu", "hot"])
          for (const route of ["random", "roundRobin", "latency"])
            for (const invalidation of ["ttl", "pubsub", "hybrid"]) {
              const value = { ...config, store, detector, replicas, cache, route, invalidation };
              if (replicas === "fixed") Object.assign(value, { fixedKeys: [entry.key], fixedCount: 2 });
              const baseline = detector === "off" && replicas === "off" && cache === "off";
              const independent = replicas !== "adaptive" && cache !== "hot";
              const valid = store === "cluster" ? independent || detector !== "off" : baseline;
              if (valid) assert.equal(validateConfig(value), value);
              else assert.throws(() => validateConfig(value), invalid);
            }
});

test("reject partial, unknown, mistyped, out-of-range and incomplete fixed settings", () => {
  for (const field of Object.keys(config)) {
    const partial = { ...config };
    delete partial[field];
    assert.throws(() => validateConfig(partial), invalid);
    assert.throws(() => validateConfig({ ...config, [field]: "invalid" }), invalid);
  }
  for (const patch of [
    { extra: 1 }, { replicas: "fixed" }, { replicas: "fixed", fixedCount: 2 },
    { replicas: "fixed", fixedKeys: [entry.key] }, { fixedKeys: ["abc"] }, { fixedKeys: [null] },
    { fixedCount: -1 }, { fixedCount: 3 }, { capacity: 0 }, { ttlMs: 0 }
  ]) assert.throws(() => validateConfig({ ...config, ...patch }), invalid);
  for (const field of ["revision", "capacity", "ttlMs"]) {
    for (const value of [-1, 0.5, Infinity, NaN, null, true, "1"]) {
      assert.throws(() => validateConfig({ ...config, [field]: value }), invalid);
    }
  }
  for (const input of [null, [], 1, undefined]) assert.throws(() => validateConfig(input), invalid);
});

test("entry metadata, required link fields and key consistency", () => {
  assert.equal(validateEntry(entry), entry);
  for (const field of Object.keys(entry.link)) {
    const copy = structuredClone(entry);
    delete copy.link[field];
    assert.throws(() => validateEntry(copy), invalid);
  }
  for (const patch of [{ key: "link:1:abc" }, { version: -1 }, { expiresAt: 1.5 }, { link: null }]) {
    assert.throws(() => validateEntry({ ...entry, ...patch }), invalid);
  }
});

test("commit events cover both rename keys and all supported operations", () => {
  assert.equal(validateCommitEvent(rename), rename);
  for (const op of ["create", "update", "delete", "ban", "expire"]) {
    validateCommitEvent({ ...rename, op, source: "B", keys: rename.keys.slice(0, 1) });
  }
  for (const patch of [
    { eventId: "" }, { committedAt: -1 }, { source: "C" }, { op: "edit" }, { keys: [] },
    { keys: [rename.keys[0]] }, { keys: [rename.keys[0], rename.keys[0]] },
    { keys: [rename.keys[0], { key: "link:x:y", version: -1 }] }
  ]) assert.throws(() => validateCommitEvent({ ...rename, ...patch }), invalid);
});
