const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const { spawnSync } = require("node:child_process");
const { createHash } = require("node:crypto");
const { defaults, createFakeSlotTable } = require("../../../contracts");
const { createCluster } = require("..");
const { workload, run } = require("../bench");

const plan = {
  ...defaults.experiment, runId: "test-E1-C-r1", experiment: "E1", group: "C", repeat: 1,
  config: defaults.config, datasetSize: 5, users: 2, warmupSec: 1, durationSec: 2
};

function directory(t) {
  const out = fs.mkdtempSync(path.join(os.tmpdir(), "kv-bench-"));
  t.after(() => fs.rmSync(out, { recursive: true, force: true }));
  return out;
}

function fakeStore() {
  const data = new Map();
  let time = 0;
  return {
    now: () => time,
    data,
    async read(key) { time += 100; return data.get(key); },
    async writeIfFresh(key, entry) { data.set(key, entry); return true; },
    async close() { this.closed = true; }
  };
}

test("seeded uniform and normalized Zipf sequences have reproducible prefixes", () => {
  const sample = traffic => Array.from({ length: 4 }, workload({ ...defaults.experiment, traffic }));
  assert.deepEqual(sample("uniform"), [6012, 4483, 8525, 6698].map(n => "link:default:k00" + n));
  assert.deepEqual(sample("zipf"), [22, 6, 411, 41].map(n => "link:default:k" + String(n).padStart(6, "0")));
  assert.deepEqual(sample("zipf"), sample("zipf"));
  const draws = Array.from({ length: 2000 }, workload(plan));
  assert.equal(new Set(draws).size, 5);
  assert.ok(draws.filter(key => key.endsWith("1")).length > 900);
});

test("synthetic records use private keys in the same slots and outlive the 75s experiment", async () => {
  const key = "link:default:k000001";
  const bench = { runId: plan.runId, ttlMs: 195000 };
  const client = {
    async eval(script, count, redisKey, op, version, guard, until) {
      assert.notEqual(redisKey, key);
      const table = createFakeSlotTable();
      assert.deepEqual(table.getSlotOwner(redisKey), table.getSlotOwner(key));
      assert.equal(until, bench.ttlMs);
      assert.ok(guard > until);
      return 1;
    }
  };
  const store = createCluster({ deps: { client, bench, clock: { now: () => 0 } } });
  const entry = structuredClone(require("../../../contracts/fixtures/entry.json"));
  entry.key = key;
  entry.link.address = "k000001";
  assert.equal(await store.writeIfFresh(key, entry, bench.ttlMs), true);
});

test("formal CSV excludes warmup, keeps dispatch order via seq and reports correct metrics", async t => {
  const out = directory(t);
  const store = fakeStore();
  const options = { connect: () => store, now: store.now };
  const summary = await run(plan, out, options);
  assert.equal(store.closed, true);
  assert.equal(store.data.size, plan.datasetSize);
  const report = path.join(out, "summary.json");
  const csv = path.join(out, "operations.csv");
  assert.deepEqual(JSON.parse(fs.readFileSync(report)), summary);
  assert.deepEqual([summary.runId, summary.group, summary.repeat, summary.layer, summary.status],
    [plan.runId, "C", 1, "kv", "passed"]);
  const [header, ...rows] = fs.readFileSync(csv, "utf8").trim().split("\n");
  assert.equal(header, "seq,startMs,key,elapsedMs,ok,error");
  assert.equal(rows.length, 20);
  const { metrics } = summary;
  assert.equal(metrics.ops, rows.length);
  assert.equal(metrics.errors, 0);
  assert.equal(metrics.qps, 10);
  assert.equal(metrics.p99Ms, 200);
  const keys = rows.map(line => line.split(",")).sort((a, b) => a[0] - b[0]).map(row => row[2]);
  assert.deepEqual(keys, Array.from({ length: rows.length }, workload(plan)));
  assert.equal(metrics.sequenceSha256, createHash("sha256").update(keys.join("\n") + "\n").digest("hex"));
  await assert.rejects(run(plan, out, options), /already exists/);
  assert.deepEqual(JSON.parse(fs.readFileSync(report)), summary);
  fs.unlinkSync(report);
  await assert.rejects(run(plan, out, options), /already exists/);
  assert.equal(fs.existsSync(report), false);
});

test("single misses, wrong targets and command errors are counted, sanitized and excluded from P99", async t => {
  const out = directory(t);
  const store = fakeStore();
  const read = store.read.bind(store);
  let i = 0;
  store.read = async key => {
    await read(key);
    if (++i % 3 === 0) throw Error("timed out: private data");
    if (i % 3 === 1) return null;
    return { key, link: { target: "wrong" } };
  };
  const single = { ...plan, warmupSec: 0, group: "B", config: { ...plan.config, store: "single" } };
  const summary = await run(single, out, { connect: () => store, now: store.now, seedKv: true });
  assert.equal(summary.status, "failed");
  assert.equal(summary.metrics.errorRate, 1);
  assert.equal(summary.metrics.p99Ms, null);
  const raw = fs.readFileSync(path.join(out, "operations.csv"), "utf8");
  for (const code of ["MISS", "MISMATCH", "TIMEOUT"]) assert.ok(raw.includes(code));
  assert.doesNotMatch(raw, /private data|wrong/);
});

test("CLI returns nonzero on missing flags, invalid plan, seed failure or existing summary", t => {
  const out = directory(t);
  const file = path.join(out, "plan.json");
  function fail(pattern, ...args) {
    const res = spawnSync(process.execPath, [require.resolve("../bench"), ...args], {
      env: { ...process.env, KV_CLUSTER_NODES: "" }, encoding: "utf8", timeout: 5000
    });
    assert.equal(res.status, 1);
    assert.match(res.stderr, pattern);
  }
  fail(/Usage/);
  const args = ["--plan", file, "--out", out];
  fs.writeFileSync(file, JSON.stringify({ ...plan, users: 0 }));
  fail(/users/, ...args);
  fs.writeFileSync(file, JSON.stringify(plan));
  fail(/seed failed/, ...args);
  const summary = JSON.parse(fs.readFileSync(path.join(out, "summary.json")));
  assert.equal(summary.status, "incomplete");
  fs.unlinkSync(path.join(out, "operations.csv"));
  fail(/already exists/, ...args);
  assert.equal(fs.existsSync(path.join(out, "operations.csv")), false);
});
