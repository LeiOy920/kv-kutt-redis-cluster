const fs = require("node:fs");
const path = require("node:path");
const { createHash, randomUUID } = require("node:crypto");
const { defaults, buildLinkKey } = require("../../contracts/validation");

const { durationSec, requestsPerSec, hotRequestsPerSec, backgroundKeys, hotIntervalsSec } =
  defaults.experiment.e3;
const intervals = Object.entries(hotIntervalsSec).map(([address, [start, end]]) => ({
  key: buildLinkKey(null, address), startMs: start * 1000, endMs: end * 1000
}));

function trueKey(tMs) {
  return intervals.find(({ startMs, endMs }) => startMs <= tMs && tMs < endMs)?.key;
}

// Seed only changes the starting background key. Round robin continues across
// phase boundaries, so the background keys get either 8 or 9 requests each.
function generateTrace(seed) {
  const background = Array.from({ length: backgroundKeys }, (_, i) =>
    buildLinkKey(null, "k" + String(i + 1).padStart(6, "0")));
  let cursor = (seed >>> 0) % backgroundKeys;
  const rows = ["tMs,key"];
  for (let sec = 0; sec < durationSec; sec++) {
    const hot = trueKey(sec * 1000);
    for (let i = 0; i < requestsPerSec; i++) {
      const tMs = sec * 1000 + Math.floor(i * 1000 / requestsPerSec);
      const isHot = hot && (i * hotRequestsPerSec) % requestsPerSec < hotRequestsPerSec;
      const key = isHot ? hot : background[cursor++ % backgroundKeys];
      rows.push(tMs + "," + key);
    }
  }
  return rows.join("\n") + "\n";
}

function publishTrace(file, csv) {
  // A hard link makes the closed file visible without replacing another
  // writer's version. Every caller reads and validates the winner below.
  const temp = file + "." + randomUUID() + ".tmp";
  const fd = fs.openSync(temp, "wx");
  try {
    try {
      fs.writeFileSync(fd, csv);
    } finally {
      fs.closeSync(fd);
    }
    try {
      fs.linkSync(temp, file);
    } catch (error) {
      if (error.code !== "EEXIST") throw error;
    }
  } finally {
    fs.unlinkSync(temp);
  }
}

function loadTrace({ seed, tracePath }, out) {
  const expected = generateTrace(seed);
  const file = path.resolve(out, "trace.csv");
  const input = path.resolve(tracePath);
  // run.py assigns a separate output path to each process. Reuse a validated
  // seed file across its groups and keep every run independently replayable.
  const results = path.resolve(__dirname, "../../../results");
  // External fixtures are read-only. A missing fixture falls back to the run.
  let source = fs.existsSync(input) ? input : null;
  if (!source && input === file && path.dirname(path.dirname(file)) === results) {
    const cache = path.join(results, ".e3-traces");
    fs.mkdirSync(cache, { recursive: true });
    source = path.join(cache, "v1-" + seed + ".csv");
    if (!fs.existsSync(source)) publishTrace(source, expected);
  }
  if (!source && fs.existsSync(file)) source = file;
  const csv = source ? fs.readFileSync(source, "utf8") : expected;
  if (csv !== expected) throw Error("Trace differs from the E3 schedule or seed");
  if (source !== file) fs.writeFileSync(file, csv, { flag: "wx" });
  return {
    digest: createHash("sha256").update(csv).digest("hex"),
    rows: csv.trimEnd().split("\n").slice(1)
  };
}

module.exports = { generateTrace, loadTrace, intervals, trueKey };
