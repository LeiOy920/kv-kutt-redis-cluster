// Optional, read-only integration check for an isolated local Compose deployment.
// Seed k000001..3 first, then apply cluster + a detector, with L1 and copies off.
const fs = require("node:fs");
const path = require("node:path");
const assert = require("node:assert/strict");
const { parseArgs } = require("node:util");
const { setTimeout: wait } = require("node:timers/promises");
const { defaults, buildLinkKey } = require("../../contracts/validation");

const { instances, targetPrefix } = defaults.experiment;
const dashboard = "http://127.0.0.1:" + defaults.ports.dashboard + "/dashboard/api/state?mode=real";
const addresses = ["k000001", "k000002", "k000003"];
const keys = addresses.map(name => buildLinkKey(null, name));
const sides = ["A", "B", "panel"];

async function get(url) {
  const response = await fetch(url, { redirect: "error", signal: AbortSignal.timeout(4000) });
  assert.equal(response.status, 200, "Metrics endpoint unavailable");
  return response.json();
}

async function read(side, index) {
  const address = addresses[index];
  const res = await fetch(instances[side] + "/" + address, {
    redirect: "manual", signal: AbortSignal.timeout(4000)
  });
  await res.arrayBuffer(); // drain the small 302 body so the connection can be reused
  assert.ok(res.status === 302 && res.headers.get("location") === targetPrefix + address,
    "Wrong redirect. Verify the isolated synthetic fixture " + address);
}

// Space each stream over its second. A and B run concurrently without
// depending on how many simultaneous connections the local proxy accepts.
async function sendSecond(side, rates, start) {
  const slots = rates.flatMap((rate, index) => Array.from({ length: rate }, (_, i) =>
    ({ index, at: start + (i + 0.5) * 1000 / rate })));
  slots.sort((a, b) => a.at - b.at);
  for (const slot of slots) {
    await wait(Math.max(0, slot.at - performance.now()));
    await read(side, slot.index);
  }
  return slots.length;
}

function nodesReady(panel) {
  return panel.nodes?.length === 6 && panel.nodes.every(n => n.healthy);
}

function checkConfig(panel) {
  assert.ok(panel.mode === "real" && panel.synced && panel.instances.A.online && panel.instances.B.online);
  const { store, detector, replicas, cache } = panel.configs.A;
  assert.ok(store === "cluster" && ["fixed", "sliding", "cms"].includes(detector) &&
    replicas === "off" && cache === "off", "Select cluster + detector only on A/B");
  assert.ok(nodesReady(panel), "Expected six healthy nodes");
  return detector;
}

async function frame() {
  const [a, b, panel] = await Promise.all([...instances.map(base => get(base + defaults.paths.metrics)), get(dashboard)]);
  assert.equal(a.instanceId, "A");
  assert.equal(b.instanceId, "B");
  const detector = checkConfig(panel);
  const values = (items, field) => keys.map(key => items.find(item => item.key === key)?.[field] ?? 0);
  return {
    at: panel.at, detector, A: values(a.hot, "level"), B: values(b.hot, "level"), panel: values(panel.hot, "level"),
    rates: { A: values(a.hot, "rate"), B: values(b.hot, "rate"), panel: values(panel.hot, "rate") },
    totals: [a.totals, b.totals]
  };
}

async function check(out) {
  // A configuration change restarts metric collection. Allow the first
  // sample to arrive before measuring, then require every frame to be healthy.
  for (let i = 0; i < 10 && !nodesReady(await get(dashboard)); i++) await wait(500);
  const first = await frame();
  const { detector } = first;
  const phase = detector === "fixed" ? 20 : 12;
  const duration = phase * 2 + (detector === "fixed" ? 32 : 13);
  for (const side of sides) {
    assert.ok(first[side].every(x => !x) && first.rates[side].every(x => !x),
      "Wait for previous traffic to leave both windows");
  }
  const file = path.join(out, "frames.jsonl");
  const frames = [first];
  fs.writeFileSync(file, JSON.stringify(first) + "\n", { flag: "wx" });
  const start = performance.now();
  let requests = 0;
  for (let sec = 0; sec < duration; sec++) {
    if (sec < phase * 2) {
      const x = sec < phase;
      // Swap a 16/40 req/s hotspot between A and B. The middle key stays
      // below the threshold on both instances even though 6 + 6 exceeds 10.
      const rates = x ? [[16, 6, 0], [40, 6, 0]] : [[0, 6, 40], [0, 6, 16]];
      const sent = await Promise.all(rates.map((counts, side) => sendSecond(side, counts, start + sec * 1000)));
      requests += sent[0] + sent[1];
    }
    await wait(Math.max(0, start + (sec + 1) * 1000 - performance.now()));
    const current = await frame();
    frames.push(current);
    fs.appendFileSync(file, JSON.stringify(current) + "\n");
    assert.equal(current.detector, detector);
    current.totals.forEach((c, i) => assert.equal(c.since, first.totals[i].since, "Metrics reset during check"));
    if (String(current.panel) !== String(frames.at(-2).panel)) {
      console.log(sec + 1, "s", current.A, current.B, "dashboard", current.panel);
    }
  }
  const last = frames.at(-1);
  const peaks = {};
  for (const side of sides) {
    peaks[side] = keys.map((_, i) => Math.max(...frames.map(f => f[side][i])));
    assert.ok(frames.some(f => f.rates[side][1] > 0), "Control key missing on " + side);
    assert.deepEqual(last[side], [0, 0, 0], "Expected silent exit on " + side);
  }
  assert.deepEqual(peaks, { A: [1, 0, 2], B: [2, 0, 1], panel: [2, 0, 2] });
  last.totals.forEach((c, i) => assert.equal(c.redisReads - first.totals[i].redisReads, requests / 2));
  const delta = field => last.totals.reduce((n, c, i) => n + c[field] - first.totals[i][field], 0);
  assert.equal(delta("fallback"), 0);
  assert.equal(delta("original") + delta("sql"), requests);
  return { detector, phase, duration, keys, requests, peaks, final: last.panel,
    original: delta("original"), sql: delta("sql"), fallback: delta("fallback"), status: "passed" };
}

async function main() {
  const { values: { out } } = parseArgs({ options: { out: { type: "string" } } });
  if (!out || process.env.KV_EXPERIMENT_MODE !== "1") {
    throw Error("Set KV_EXPERIMENT_MODE=1 for the local lab, then run live.js --out <new directory>");
  }
  fs.mkdirSync(path.dirname(out), { recursive: true });
  fs.mkdirSync(out);
  const save = data => fs.writeFileSync(path.join(out, "summary.json"),
    JSON.stringify(data, null, 2) + "\n", { flag: "wx" });
  let summary;
  try {
    summary = await check(out);
  } catch (err) {
    save({ status: "failed", reason: err.message, code: err.cause?.code ?? err.code });
    throw err;
  }
  save(summary);
  console.log(JSON.stringify(summary));
}

if (require.main === module) main().catch(err => {
  console.error("T2 live check:", err.message, err.cause?.code ?? "");
  process.exitCode = 1;
});
