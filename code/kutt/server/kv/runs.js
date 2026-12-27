const fs = require("node:fs");
const path = require("node:path");
const { createKvError } = require("../../../contracts");

function createRuns(root, instanceId) {
  let active;
  function control({ action, runId, experiment } = {}) {
    if (typeof runId !== "string" || !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$/.test(runId) ||
        typeof experiment !== "string" || !/^(smoke|E[1-8])$/.test(experiment) || !["start", "stop"].includes(action)) {
      throw createKvError("INVALID", "Invalid run");
    }
    if (action === "start") {
      if (active) throw createKvError("STALE", "Run already active");
      fs.mkdirSync(root, { recursive: true });
      const dir = path.join(fs.realpathSync(root), runId);
      if (!fs.existsSync(dir)) fs.mkdirSync(dir);
      if (fs.lstatSync(dir).isSymbolicLink() || fs.realpathSync(dir) !== dir) {
        throw createKvError("INVALID", "Invalid results directory");
      }
      const file = fs.openSync(path.join(dir, "events-" + instanceId + ".jsonl"), "wx");
      active = { runId, experiment, dir, file, counts: new Map() };
    } else {
      if (active?.runId !== runId || active.experiment !== experiment) {
        throw createKvError("STALE", "No matching run");
      }
      const { dir, counts, file, failed } = active;
      active = null;
      fs.closeSync(file);
      if (failed) throw createKvError("UNAVAILABLE", "Incomplete events");
      if (experiment === "E4") {
        const rows = ["key,original,copy"];
        for (const [key, { original, copy }] of counts) rows.push([key, original, copy].join(","));
        fs.writeFileSync(path.join(dir, "sources-" + instanceId + ".csv"), rows.join("\n") + "\n", { flag: "wx" });
      }
    }
    return { action, runId, experiment };
  }
  return {
    control,
    event(event) {
      if (!active) return;
      try { fs.writeSync(active.file, JSON.stringify(event) + "\n"); }
      catch { active.failed = true; }
    },
    count(key, source) {
      if (active?.experiment !== "E4") return;
      const item = active.counts.get(key) ?? { original: 0, copy: 0 };
      item[source]++;
      active.counts.set(key, item);
    },
    close() {
      if (active) fs.closeSync(active.file);
      active = null;
    }
  };
}

module.exports = { createRuns };
