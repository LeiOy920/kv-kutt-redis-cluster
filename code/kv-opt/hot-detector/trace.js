const fs = require("node:fs");
const path = require("node:path");
const { createHash } = require("node:crypto");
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

function loadTrace({ seed, tracePath }, out) {
  const expected = generateTrace(seed);
  const file = path.resolve(out, "trace.csv");
  const input = path.resolve(tracePath);
  // run.py assigns a separate output path to each process. Reuse a validated
  // seed file across its groups and keep every run independently replayable.
  const results = path.resolve(__dirname, "../../../results");
  let source = file;
  if (fs.existsSync(input)) source = input;
  else if (path.dirname(path.dirname(file)) === results && input === file) {
    const cache = path.join(results, ".e3-traces");
    fs.mkdirSync(cache, { recursive: true });
    source = path.join(cache, "v1-" + seed + ".csv");
  }
  // A missing external fixture never causes a write into another team's tree.
  if (!fs.existsSync(source)) fs.writeFileSync(source, expected, { flag: "wx" });
  const csv = fs.readFileSync(source, "utf8");
  if (csv !== expected) throw Error("Trace differs from the E3 schedule or seed");
  if (source !== file) fs.writeFileSync(file, csv, { flag: "wx" });
  return {
    digest: createHash("sha256").update(csv).digest("hex"),
    rows: csv.trimEnd().split("\n").slice(1)
  };
}

module.exports = { generateTrace, loadTrace, intervals, trueKey };
