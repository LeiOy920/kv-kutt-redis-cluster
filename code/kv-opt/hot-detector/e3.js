const fs = require("node:fs");
const path = require("node:path");
const { parseArgs } = require("node:util");
const { defaults, validateConfig } = require("../../contracts/validation");
const { createDetector } = require("./index");
const { hashSeeds } = require("./cms");
const { loadTrace, intervals, trueKey } = require("./trace");

const { durationSec, requestsPerSec } = defaults.experiment.e3;
const groups = { A: "fixed", B: "sliding", C: "cms" };

function validatePlan(plan) {
  const { runId, experiment, group, repeat, seed, config, algorithm, layer } = plan;
  if (typeof runId !== "string" || !/^[\w.:-]{1,128}$/.test(runId) ||
      experiment !== "E3" || (layer !== undefined && layer !== "offline") ||
      !Number.isSafeInteger(repeat) || repeat < 1) throw Error("Invalid E3 run identity");
  validateConfig(config);
  if (!Object.hasOwn(groups, group) || groups[group] !== algorithm || config.detector !== algorithm ||
      config.cache !== "off" || config.replicas !== "off") throw Error("Mismatched E3 group and config");
  if (!Number.isSafeInteger(seed) || plan.durationSec !== durationSec || plan.warmupSec !== 0 ||
      plan.readPct !== 100 || plan.traffic !== "trace" || typeof plan.tracePath !== "string" ||
      !plan.tracePath.trim()) throw Error("Invalid E3 workload or trace path");
}

function replay(detector, requests) {
  const rows = [];
  detector.tick(0);
  for (let second = 0; second < durationSec; second++) {
    for (let i = 0; i < requestsPerSec; i++) {
      const [time, key] = requests[second * requestsPerSec + i].split(",");
      detector.observe(key, Number(time));
    }
    const tMs = (second + 1) * 1000;
    const changes = detector.tick(tMs);
    const truth = trueKey(tMs - 1); // label the second that just ended
    // Keep X and Y every second, plus ALL background predictions and exits.
    // Top K supplies pre-promotion rates only. It never limits the scoring set.
    const byKey = new Map(detector.getTopK().map(item => [item.key, item]));
    const keys = new Set(intervals.map(item => item.key));
    for (const item of [...detector.snapshot(), ...changes]) {
      keys.add(item.key);
      byKey.set(item.key, item);
    }
    for (const key of keys) {
      const { level = 0, event = null, rate = 0 } = byKey.get(key) ?? {};
      rows.push({ tMs, key, truth: Number(key === truth), level, event, rate });
    }
  }
  return rows;
}

function classify(rows) {
  let tp = 0, fp = 0, fn = 0;
  for (const { truth, level } of rows) {
    if (level > 0) {
      if (truth) tp++;
      else fp++;
    } else if (truth) fn++;
  }
  return { tp, fp, fn, precision: tp + fp ? tp / (tp + fp) : null, recall: tp + fn ? tp / (tp + fn) : null };
}

function delays(rows) {
  return intervals.map(({ key, startMs, endMs }) => {
    const enter = rows.find(r => r.key === key && r.event === "enter" && startMs < r.tMs && r.tMs <= endMs);
    const exit = enter && rows.find(r => r.key === key && r.event === "exit" && r.tMs >= endMs);
    return {
      key, startMs, endMs, enterMs: enter?.tMs ?? null, exitMs: exit?.tMs ?? null,
      detectDelayMs: enter ? enter.tMs - startMs : null, exitDelayMs: exit ? exit.tMs - endMs : null
    };
  });
}

async function run(plan, out) {
  validatePlan(plan);
  fs.mkdirSync(out, { recursive: true });
  const events = path.join(out, "events.csv");
  const report = path.join(out, "summary.json");
  if (fs.existsSync(report) || fs.existsSync(events)) throw Error("Output already exists. Use a new run directory");
  const trace = loadTrace(plan, out);
  const { runId, experiment, group, repeat, seed, algorithm, config } = plan;
  const detector = createDetector({ config });
  let rows;
  try {
    rows = replay(detector, trace.rows);
  } finally {
    await detector.close();
  }
  const timing = delays(rows);
  const limitations = ["Peak RSS includes the Node.js runtime, trace and replay harness."];
  function mean(field) {
    const values = timing.map(x => x[field]).filter(Number.isFinite);
    if (values.length !== timing.length) limitations.push(field + ": missing events excluded");
    return values.length ? values.reduce((sum, x) => sum + x, 0) / values.length : null;
  }
  const csv = ["tMs,key,truth,level,event,rate", ...rows.map(r =>
    [r.tMs, r.key, r.truth, r.level, r.event, r.rate].join(","))].join("\n") + "\n";
  fs.writeFileSync(events, csv, { flag: "wx" });
  const summary = {
    runId, experiment, group, repeat, layer: "offline", status: "passed", algorithm, seed,
    traceSha256: trace.digest, timing, limitations,
    settings: { ...defaults.detector, cms: { ...defaults.detector.cms, hashSeeds } },
    metrics: {
      samples: rows.length, requests: trace.rows.length, ...classify(rows),
      detectDelayMs: mean("detectDelayMs"), exitDelayMs: mean("exitDelayMs"),
      peakRssBytes: process.resourceUsage().maxRSS * 1024
    }
  };
  fs.writeFileSync(report, JSON.stringify(summary, null, 2) + "\n", { flag: "wx" });
  return summary;
}

async function main() {
  const { values } = parseArgs({ options: { plan: { type: "string" }, out: { type: "string" } } });
  if (!values.plan || !values.out) throw Error("Usage: e3.js --plan plan.json --out directory");
  const plan = JSON.parse(fs.readFileSync(values.plan, "utf8").replace(/^\uFEFF/, ""));
  console.log(JSON.stringify(await run(plan, values.out)));
}

if (require.main === module) main().catch(err => {
  console.error("E3 offline replay:", err.message);
  process.exitCode = 1;
});

module.exports = { run, replay, classify, delays };
