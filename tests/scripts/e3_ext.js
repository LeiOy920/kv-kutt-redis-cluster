"use strict";

// E3-Ext uses a virtual clock. Only memory points need fresh V8 processes.
const fs = require("node:fs");
const path = require("node:path");
const { execFileSync } = require("node:child_process");
const { createHash } = require("node:crypto");
const { parseArgs } = require("node:util");
const { defaults, buildLinkKey } = require("../../code/contracts");
const { createDetector } = require("../../code/kv-opt/hot-detector/index.js");
const { hashSeeds } = require("../../code/kv-opt/hot-detector/cms");

const algorithms = ["fixed", "sliding", "cms"];
const { windowMs, bucketMs, cms, promote } = defaults.detector;
const grid = {
  memory: [1000, 10000, 50000, 100000, 300000],
  collision: [100, 300, 600, 1000, 2000],
  capacity: [100, 200, 256, 300, 500]
};
const smallGrid = {
  memory: [10, 100, 500, 1000, 3000],
  collision: [10, 30, 60, 100, 200],
  capacity: [10, 50, 100, 256, 300]
};
const axis = { memory: "N", collision: "B", capacity: "K" };

function detectorFor(algorithm) {
  return createDetector({ config: { ...defaults.config, detector: algorithm } });
}

function measure(algorithm, N, seed) {
  if (!global.gc || !algorithms.includes(algorithm)) throw Error("Invalid memory worker");
  global.gc();
  const before = process.memoryUsage();
  const start = performance.now();
  const detector = detectorFor(algorithm);
  let i = 0;
  for (let end = bucketMs; end <= windowMs; end += bucketMs) {
    while (i < N && i * windowMs < end * N) {
      detector.observe(buildLinkKey(null, "s" + seed + "k" + i), Math.floor(i * windowMs / N));
      i++;
    }
    detector.tick(end);
  }
  const elapsedMs = performance.now() - start;
  global.gc();
  const after = process.memoryUsage();
  const peakRssBytes = process.resourceUsage().maxRSS * 1024;
  // Keep the closure and its state reachable through the post-GC sample.
  detector.close();
  return {
    heapBeforeBytes: before.heapUsed, heapAfterBytes: after.heapUsed,
    netHeapBytes: Math.max(0, after.heapUsed - before.heapUsed),
    arrayBuffersBeforeBytes: before.arrayBuffers, arrayBuffersAfterBytes: after.arrayBuffers,
    netArrayBuffersBytes: Math.max(0, after.arrayBuffers - before.arrayBuffers),
    rssAfterBytes: after.rss, peakRssBytes, elapsedMs
  };
}

function isolatedMemory(algorithm, N, seed) {
  const args = ["--expose-gc", __filename, "--worker", "--algorithm", algorithm,
    "--size", String(N), "--seed", String(seed)];
  return JSON.parse(execFileSync(process.execPath, args, { encoding: "utf8", windowsHide: true }));
}

function score(experiment, algorithm, size, seed) {
  const collision = experiment === "collision";
  const keys = (kind, count) => Array.from({ length: count },
    (_, i) => buildLinkKey(null, `s${seed}${kind}${i}`));
  const hot = keys("h", collision ? 5 : size);
  const truth = new Set(hot);
  const streams = [{ names: hot, rate: collision ? 15 : 12 }];
  if (collision) streams.push({ names: keys("b", size), rate: 9 });
  const detector = detectorFor(algorithm);
  // Round-robin within each stream, merging the streams in timestamp order.
  for (let start = 0; start < windowMs; start += bucketMs) {
    for (let ms = 0; ms < bucketMs; ms++) {
      for (const { names, rate } of streams) {
        const count = names.length * rate;
        const stop = Math.ceil((ms + 1) * count / bucketMs);
        for (let j = Math.ceil(ms * count / bucketMs); j < stop; j++) {
          detector.observe(names[j % names.length], start + ms);
        }
      }
    }
    detector.tick(start + bucketMs);
  }
  const predicted = detector.snapshot();
  const tp = predicted.filter(item => truth.has(item.key)).length;
  detector.close();
  return {
    trueHot: truth.size, [collision ? "predictedHot" : "detectedHot"]: predicted.length,
    tp, fp: predicted.length - tp, fn: truth.size - tp,
    precision: predicted.length ? tp / predicted.length : null, recall: tp / truth.size
  };
}

function median(values) {
  values.sort((a, b) => a - b);
  const mid = Math.floor(values.length / 2);
  return (values[mid] + values[values.length - 1 - mid]) / 2;
}

function run(out, seed, repeats, sizes) {
  fs.mkdirSync(out, { recursive: true });
  const report = {
    experiment: "E3-Ext", seed, repeats, algorithms, sizes,
    runtime: { node: process.version, platform: process.platform, arch: process.arch },
    detector: { windowMs, bucketMs, cms, hashSeeds, threshold: promote[0] },
    sha256: {}, medians: {}
  };
  for (const experiment of Object.keys(sizes)) {
    const rows = [];
    const medians = [];
    for (const size of sizes[experiment]) {
      for (const algorithm of algorithms) {
        const point = { algorithm, [axis[experiment]]: size };
        const samples = [];
        for (let repeat = 1; repeat <= repeats; repeat++) {
          const keySeed = seed + repeat - 1;
          const metrics = experiment === "memory" ? isolatedMemory(algorithm, size, keySeed)
            : score(experiment, algorithm, size, keySeed);
          if (!Object.values(metrics).every(Number.isFinite)) throw Error("Missing measurement");
          rows.push({ ...point, repeat, seed: keySeed, ...metrics });
          samples.push(metrics);
        }
        const summary = { ...point };
        for (const key of Object.keys(samples[0])) summary[key] = median(samples.map(s => s[key]));
        medians.push(summary);
      }
    }
    const file = experiment + ".csv";
    const csv = [Object.keys(rows[0]), ...rows.map(Object.values)].map(r => r.join(",")).join("\n") + "\n";
    fs.writeFileSync(path.join(out, file), csv, { flag: "wx" });
    report.sha256[file] = createHash("sha256").update(csv).digest("hex");
    report.medians[experiment] = medians;
    console.log(`${file}: ${rows.length} samples`);
  }
  fs.writeFileSync(path.join(out, "summary.json"), JSON.stringify(report, null, 2) + "\n", { flag: "wx" });
}

function integer(value, min) {
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)) || Number(value) < min) {
    throw Error("Invalid integer: " + value);
  }
  return Number(value);
}

const { values } = parseArgs({ options: {
  out: { type: "string" }, repeats: { type: "string", default: "3" },
  seed: { type: "string", default: "42" }, small: { type: "boolean" },
  worker: { type: "boolean" }, algorithm: { type: "string" }, size: { type: "string" }
} });
const seed = integer(values.seed, 0);
const repeats = integer(values.repeats, 1);
if (!Number.isSafeInteger(seed + (repeats - 1))) throw Error("Seed range overflow");
if (values.worker) {
  console.log(JSON.stringify(measure(values.algorithm, integer(values.size, 1), seed)));
} else {
  if (!values.out) throw Error("Usage: node e3_ext.js --out DIR [--repeats 3] [--seed 42] [--small]");
  run(values.out, seed, repeats, values.small ? smallGrid : grid);
}
