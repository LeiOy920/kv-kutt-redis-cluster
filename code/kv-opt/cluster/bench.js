const fs = require("node:fs");
const path = require("node:path");
const { parseArgs } = require("node:util");
const { createHash } = require("node:crypto");
const Redis = require("ioredis");
const { buildLinkKey, defaults, validateConfig, ERROR_CODES } = require("../../contracts");
const { createCluster } = require("./index");
const { createMapping } = require("./mapping");

function validatePlan(plan) {
  const { runId, experiment, group, repeat, config, seed, traffic, alpha, layer } = plan;
  if (typeof runId !== "string" || !/^[\w.:-]{1,128}$/.test(runId) ||
      experiment !== "E1" || (layer !== undefined && layer !== "kv") ||
      !Number.isSafeInteger(repeat) || repeat < 1) throw Error("Invalid E1 run identity");
  validateConfig(config);
  if (!["single", "cluster"].includes(config.store) ||
      group !== (config.store === "single" ? "B" : "C") ||
      [config.cache, config.replicas, config.detector].some(mode => mode !== "off") ||
      plan.readPct !== 100) throw Error("Expected E1 B/single or C/cluster with 100% reads and optimizations off");
  for (const field of ["users", "datasetSize", "warmupSec", "durationSec"]) {
    if (!Number.isSafeInteger(plan[field]) || plan[field] < (field === "warmupSec" ? 0 : 1)) {
      throw Error("Invalid " + field);
    }
  }
  if (!Number.isSafeInteger(seed) || !["zipf", "uniform"].includes(traffic) ||
      (traffic === "zipf" && !(Number.isFinite(alpha) && alpha > 0))) throw Error("Invalid workload");
}

function keyAt(rank) {
  return buildLinkKey(null, "k" + String(rank).padStart(6, "0"));
}

// Mulberry32 and inverse CDF. Restart at the same seed for formal reads so
// differing warmup throughput cannot shift the measured key sequence.
function workload({ seed, traffic, datasetSize, alpha }) {
  let state = seed >>> 0;
  let total = 0;
  const cdf = traffic === "zipf" ? new Float64Array(datasetSize) : null;
  if (cdf) {
    for (let i = 0; i < datasetSize; i++) cdf[i] = total += (i + 1) ** -alpha;
  }
  return () => {
    let t = state = (state + 0x6d2b79f5) >>> 0;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    const u = ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    if (!cdf) return keyAt(1 + Math.floor(u * datasetSize));
    let lo = 0, hi = datasetSize - 1;
    while (lo < hi) {
      const mid = Math.floor((lo + hi) / 2);
      if (cdf[mid] > u * total) hi = mid;
      else lo = mid + 1;
    }
    return keyAt(lo + 1);
  };
}

function openStore(plan, bench, env = process.env) {
  if (plan.config.store === "cluster") return createCluster({ config: plan.config, deps: { env, bench } });
  const client = new Redis({
    host: env.KV_SINGLE_REDIS_HOST || "127.0.0.1", port: Number(env.KV_SINGLE_REDIS_PORT || 6379),
    password: env.KV_SINGLE_REDIS_PASSWORD || undefined,
    maxRetriesPerRequest: 1, connectTimeout: 800, commandTimeout: 1500, autoResendUnfulfilledCommands: false
  });
  client.on("error", () => {}); // The command promise reports failures.
  return {
    ...createMapping((...args) => client.eval(...args), Date, bench),
    async close() { client.disconnect(); }
  };
}

function expected(key) {
  return defaults.experiment.targetPrefix + key.slice("link:default:".length);
}

async function prepare(plan, store, ttl, force) {
  const start = performance.now();
  for (let i = 1; i <= plan.datasetSize; i += 64) {
    const batch = [];
    for (let rank = i; rank < i + 64 && rank <= plan.datasetSize; rank++) {
      const key = keyAt(rank);
      batch.push((async () => {
        if (!force && (await store.read(key))?.link.target === expected(key)) return;
        const entry = {
          key, version: 1, expiresAt: null,
          link: {
            id: rank, uuid: "synthetic-" + rank, domain_id: null, banned: false,
            address: key.slice("link:default:".length), target: expected(key)
          }
        };
        if (!await store.writeIfFresh(key, entry, ttl)) throw Error("Synthetic write rejected");
      })());
    }
    await Promise.all(batch);
  }
  if (performance.now() - start >= defaults.cluster.versionGuardMs) throw Error("Seed time exceeded TTL margin");
}

function failureCode(err) {
  if (Object.hasOwn(ERROR_CODES, err.code)) return err.code;
  return /timed? ?out/i.test(err.message) ? "TIMEOUT" : "UNAVAILABLE";
}

async function phase(plan, store, seconds, fd, now) {
  const next = workload(plan);
  const digest = createHash("sha256");
  const latencies = [];
  let ops = 0, errors = 0, buffer = "";
  const end = now() + seconds * 1000;
  async function worker() {
    while (now() < end) {
      const seq = ++ops;
      const key = next();
      if (fd !== undefined) digest.update(key + "\n");
      const startMs = Date.now(), begin = now();
      let error = "";
      try {
        const entry = await store.read(key);
        if (!entry) error = "MISS";
        else if (entry.key !== key || entry.link.target !== expected(key)) error = "MISMATCH";
      } catch (err) { error = failureCode(err); }
      const elapsed = now() - begin;
      if (error) errors++;
      if (fd === undefined) continue;
      if (!error) latencies.push(elapsed);
      buffer += [seq, startMs, key, elapsed.toFixed(6), error ? 0 : 1, error].join(",") + "\n";
      if (buffer.length >= 256 * 1024) {
        fs.writeFileSync(fd, buffer);
        buffer = "";
      }
    }
  }
  await Promise.all(Array.from({ length: plan.users }, worker));
  if (!ops) throw Error("No operations sampled");
  if (fd === undefined) {
    if (errors) throw Error("Failed warmup reads: " + errors);
    return;
  }
  if (buffer) fs.writeFileSync(fd, buffer);
  const values = Float64Array.from(latencies).sort();
  return {
    ops, errors, successes: ops - errors, qps: (ops - errors) / seconds,
    errorRate: errors / ops, p99Ms: values[Math.ceil(values.length * 0.99) - 1] ?? null,
    generator: "mulberry32-inverse-cdf-v1", seed: plan.seed, sequenceSha256: digest.digest("hex")
  };
}

async function run(plan, out, { seedKv = false, connect = openStore, now = () => performance.now() } = {}) {
  validatePlan(plan);
  const { runId, experiment, group, repeat, warmupSec, durationSec } = plan;
  const summary = { runId, experiment, group, repeat, layer: "kv", status: "incomplete", metrics: {}, limitations: [] };
  fs.mkdirSync(out, { recursive: true });
  const report = path.join(out, "summary.json");
  const csv = path.join(out, "operations.csv");
  if (fs.existsSync(report) || fs.existsSync(csv)) throw Error("Output already exists. Use a new run directory");
  const fd = fs.openSync(csv, "wx");
  let store;
  let stage = "seed";
  try {
    fs.writeFileSync(fd, "seq,startMs,key,elapsedMs,ok,error\n");
    const ttlMs = (warmupSec + durationSec) * 1000 + defaults.cluster.versionGuardMs;
    store = connect(plan, { runId, ttlMs });
    await prepare(plan, store, ttlMs, seedKv);
    stage = "warmup";
    if (warmupSec) await phase(plan, store, warmupSec, undefined, now);
    stage = "formal";
    summary.metrics = await phase(plan, store, durationSec, fd, now);
    summary.status = summary.metrics.errors ? "failed" : "passed";
    if (!summary.metrics.successes) summary.limitations.push("No successful reads for P99");
  } catch (err) {
    summary.limitations.push(stage + ": " + failureCode(err));
    throw Error(stage + " failed: " + (err.code ? failureCode(err) : err.message));
  } finally {
    fs.closeSync(fd);
    await store?.close();
    fs.writeFileSync(report, JSON.stringify(summary, null, 2) + "\n", { flag: "wx" });
  }
  return summary;
}

async function main() {
  const { values } = parseArgs({ options: {
    plan: { type: "string" }, out: { type: "string" }, "seed-kv": { type: "boolean" }
  } });
  if (!values.plan || !values.out) throw Error("Usage: bench.js --plan plan.json --out directory [--seed-kv]");
  const plan = JSON.parse(fs.readFileSync(values.plan, "utf8").replace(/^\uFEFF/, ""));
  const summary = await run(plan, values.out, { seedKv: values["seed-kv"] });
  if (summary.status !== "passed") throw Error("Formal reads failed: " + summary.metrics.errors);
  console.log(JSON.stringify(summary));
}

if (require.main === module) main().catch(err => {
  console.error("KV bench:", err.message);
  process.exitCode = 1;
});

module.exports = { workload, run };
