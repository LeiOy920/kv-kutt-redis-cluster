const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const { spawnSync } = require("node:child_process");
const { createHash } = require("node:crypto");
const fixture = require("../../../contracts/fixtures/plan-e3.json");
const { generateTrace, intervals, trueKey } = require("../trace");
const { run, classify, delays, replay } = require("../e3");
const [X, Y] = intervals.map(x => x.key);

function workspace(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "kv-e3-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test("E3 schedule: 12,000 evenly spaced requests, exact hot phases, round-robin background", () => {
  const csv = generateTrace(42);
  assert.equal(csv, generateTrace(42));
  assert.notEqual(csv, generateTrace(43));
  const [header, ...rows] = csv.trimEnd().split("\n");
  assert.equal(header, "tMs,key");
  assert.equal(rows.length, 12000);
  const background = [];
  for (let sec = 0; sec < 120; sec++) {
    const hot = sec >= 20 && sec < 60 ? X : sec >= 60 && sec < 100 ? Y : undefined;
    let count = 0;
    for (let i = 0; i < 100; i++) {
      const [time, key] = rows[100 * sec + i].split(",");
      assert.equal(Number(time), sec * 1000 + i * 10);
      if (key === hot) count++;
      else background.push(key);
    }
    assert.equal(count, hot ? 40 : 0);
  }
  assert.equal(background.length, 8800);
  assert.equal(new Set(background.slice(0, 1000)).size, 1000);
  for (let i = 0; i < background.length; i++) {
    assert.match(background[i], /^link:default:k\d{6}$/);
    assert.equal(background[i], background[i % 1000]);
  }
  assert.equal(trueKey(59999), X);
  assert.equal(trueKey(60000), Y);
  assert.equal(trueKey(100000), undefined);
});

test("truth {X,Y} vs prediction {X,Z} gives 0.5 precision and recall", () => {
  assert.deepEqual(classify([
    { key: X, truth: 1, level: 2 }, { key: Y, truth: 1, level: 0 }, { key: "Z", truth: 0, level: 1 }
  ]), { tp: 1, fp: 1, fn: 1, precision: 0.5, recall: 0.5 });
  assert.equal(classify([]).precision, null);
  assert.equal(classify([]).recall, null);
  assert.equal(delays([])[0].exitDelayMs, null);
});

test("E3 counts false positives outside the dashboard top K", () => {
  const rows = replay({
    tick: () => [], observe() {}, getTopK: () => [],
    snapshot: () => [{ key: "outside", level: 2, rate: 30 }]
  }, generateTrace(42).trimEnd().split("\n").slice(1));
  assert.equal(classify(rows).fp, 120);
  assert.equal(classify(rows).fn, 80);
});

test("all three CLI processes use byte-identical traces and match the hand-counted timeline", t => {
  const dir = workspace(t);
  const tracePath = path.join(dir, "shared.csv");
  fs.writeFileSync(tracePath, generateTrace(42));
  for (const [group, algorithm] of [["A", "fixed"], ["B", "sliding"], ["C", "cms"]]) {
    const out = path.join(dir, group);
    const plan = { ...fixture, group, algorithm, tracePath, runId: "E3-" + group,
      config: { ...fixture.config, detector: algorithm } };
    const file = path.join(dir, group + ".json");
    fs.writeFileSync(file, "\uFEFF" + JSON.stringify(plan));
    const child = spawnSync(process.execPath, [path.resolve(__dirname, "../e3.js"),
      "--plan", file, "--out", out], { encoding: "utf8" });
    assert.equal(child.status, 0, child.stderr);
    const report = JSON.parse(fs.readFileSync(path.join(out, "summary.json"), "utf8"));
    assert.equal(report.status, "passed");
    for (const field of ["runId", "experiment", "group", "repeat", "algorithm", "seed"]) {
      assert.equal(report[field], plan[field]);
    }
    const trace = fs.readFileSync(path.join(out, "trace.csv"));
    assert.deepEqual(trace, fs.readFileSync(tracePath));
    assert.equal(report.traceSha256, createHash("sha256").update(trace).digest("hex"));
    const csv = fs.readFileSync(path.join(out, "events.csv"), "utf8").trimEnd().split("\n");
    assert.equal(csv.shift(), "tMs,key,truth,level,event,rate");
    assert.equal(csv.length, 240);
    assert.equal(report.metrics.samples, csv.length);
    assert.equal(report.metrics.requests, 12000);
    assert.ok(report.metrics.peakRssBytes > 0);
    const fixed = group === "A";
    const { tp, fp, fn, precision, recall, detectDelayMs, exitDelayMs } = report.metrics;
    assert.deepEqual([tp, fp, fn], fixed ? [62, 38, 18] : [76, 18, 4]);
    assert.equal(precision, fixed ? 62 / 100 : 76 / 94);
    assert.equal(recall, fixed ? 62 / 80 : 76 / 80);
    assert.equal(detectDelayMs, fixed ? 10000 : 3000);
    assert.equal(exitDelayMs, fixed ? 20000 : 10000);
    assert.ok(csv.some(row => row.startsWith("60000," + X + ",1,2,")));
    assert.ok(csv.some(row => row.startsWith("61000," + Y + ",1,0,")));
    assert.ok(csv.some(row => row.startsWith((fixed ? "120000" : "110000") + "," + Y + ",0,0,exit,")));
    if (fixed) {
      for (const line of csv) {
        const [time, key, , , , rate] = line.split(",");
        const end = Math.floor(Number(time) / 10000) * 10000;
        // X and Y start and stop on fixed window boundaries.
        assert.equal(Number(rate), trueKey(end - 1) === key ? 40 : 0, line);
      }
    }
  }
});

test("fixture fallback stays under out, rejects inconsistent plans, edited traces and overwrites", async t => {
  const dir = workspace(t);
  const tracePath = path.join(dir, "absent", "external.csv");
  const plan = { ...fixture, tracePath };
  const out = path.join(dir, "first");
  const summary = await run(plan, out);
  assert.equal(summary.status, "passed");
  assert.equal(fs.existsSync(tracePath), false);
  await assert.rejects(run(plan, out), /already exists/);
  for (const bad of [{ group: "C" }, { algorithm: "fixed" }, { experiment: "E1" },
    { durationSec: 60 }, { seed: null }, { tracePath: "" }]) {
    await assert.rejects(run({ ...plan, ...bad }, path.join(dir, "invalid")), /E3/);
  }
  const existing = path.join(out, "trace.csv");
  await assert.rejects(run({ ...plan, tracePath: existing, seed: 43 }, path.join(dir, "other")), /Trace/);
  assert.equal(fs.readFileSync(existing, "utf8"), generateTrace(42));
});
