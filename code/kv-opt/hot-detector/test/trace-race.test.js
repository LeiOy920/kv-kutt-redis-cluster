const test = require("node:test");
const assert = require("node:assert/strict");
const { once } = require("node:events");
const { Worker, isMainThread, parentPort, workerData } = require("node:worker_threads");
const { createHash, randomInt } = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");
const { generateTrace, loadTrace } = require("../trace");

// Use the same results/<run>/trace.csv layout as run.py. Give each test its
// own unused seed so it cannot overwrite or remove a real experiment's trace.
function batch(t) {
  const results = path.resolve(__dirname, "../../../../results");
  const seed = randomInt(1e12, 1e13);
  const file = path.join(results, ".e3-traces", "v1-" + seed + ".csv");
  assert.ok(!fs.existsSync(file));
  fs.mkdirSync(results, { recursive: true });
  t.after(() => fs.rmSync(file, { force: true }));
  function output() {
    const dir = fs.mkdtempSync(path.join(results, "t2-trace-test-"));
    t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
    return dir;
  }
  return { seed, file, output };
}

function load(seed, out) {
  return loadTrace({ seed, tracePath: path.join(out, "trace.csv") }, out);
}

if (!isMainThread) {
  parentPort.once("message", () => {
    const { digest, rows } = load(workerData.seed, workerData.out);
    parentPort.postMessage({ digest, size: rows.length });
  });
  parentPort.postMessage("ready");
} else {
  test("ten workers share a complete first E3 trace across independent run directories", async t => {
    const { seed, file, output } = batch(t);
    const outputs = Array.from({ length: 10 }, output);
    const workers = outputs.map(out => new Worker(__filename, { workerData: { seed, out } }));
    let reports;
    try {
      await Promise.all(workers.map(worker => once(worker, "message")));
      const done = workers.map(worker => once(worker, "message"));
      for (const worker of workers) worker.postMessage("start");
      reports = await Promise.all(done);
    } finally {
      await Promise.all(workers.map(worker => worker.terminate()));
    }
    const expected = generateTrace(seed);
    const digest = createHash("sha256").update(expected).digest("hex");
    assert.equal(fs.readFileSync(file, "utf8"), expected);
    for (const [report] of reports) assert.deepEqual(report, { digest, size: 12000 });
    for (const out of outputs) assert.equal(fs.readFileSync(path.join(out, "trace.csv"), "utf8"), expected);
    assert.equal(load(seed, output()).digest, digest);
    assert.deepEqual(fs.readdirSync(path.dirname(file)).filter(name => name.startsWith(path.basename(file))),
      [path.basename(file)]);
  });

  test("a losing writer checks the winner and does not overwrite an invalid shared trace", t => {
    const { seed, file, output } = batch(t);
    const out = output();
    const link = fs.linkSync;
    let temp;
    t.mock.method(fs, "linkSync", (source, target) => {
      temp = source;
      assert.equal(target, file);
      assert.equal(fs.readFileSync(source, "utf8"), generateTrace(seed));
      fs.writeFileSync(target, "incomplete", { flag: "wx" });
      link(source, target); // Force EEXIST even when the worker test runs serially.
    });
    assert.throws(() => load(seed, out), /Trace differs/);
    assert.ok(temp && !fs.existsSync(temp));
    assert.throws(() => load(seed, out), /Trace differs/);
    assert.equal(fs.readFileSync(file, "utf8"), "incomplete");
    assert.deepEqual(fs.readdirSync(out), []);
  });

  test("publication errors other than EEXIST propagate and leave no partial trace", t => {
    const { seed, file, output } = batch(t);
    const out = output();
    let temp;
    t.mock.method(fs, "linkSync", source => {
      temp = source;
      throw Object.assign(new Error("Publication failed"), { code: "EACCES" });
    });
    assert.throws(() => load(seed, out), { code: "EACCES" });
    assert.ok(temp && !fs.existsSync(temp));
    assert.ok(!fs.existsSync(file));
    assert.deepEqual(fs.readdirSync(out), []);
  });

  test("an interrupted write is never published and the same seed can be retried", t => {
    const { seed, file, output } = batch(t);
    const out = output();
    const write = t.mock.method(fs, "writeFileSync", (fd, csv) => {
      fs.writeSync(fd, csv.slice(0, 100));
      assert.ok(!fs.existsSync(file));
      throw Object.assign(new Error("Disk full"), { code: "ENOSPC" });
    });
    assert.throws(() => load(seed, out), { code: "ENOSPC" });
    write.mock.restore();
    assert.deepEqual(fs.readdirSync(out), []);
    assert.deepEqual(fs.readdirSync(path.dirname(file)).filter(name => name.startsWith(path.basename(file))), []);
    const { digest } = load(seed, out);
    const expected = generateTrace(seed);
    assert.equal(fs.readFileSync(file, "utf8"), expected);
    assert.equal(digest, createHash("sha256").update(expected).digest("hex"));
  });
}
