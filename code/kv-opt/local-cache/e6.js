"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { parseArgs, isDeepStrictEqual } = require("node:util");
const {
  defaults,
  buildLinkKey,
  validateConfig
} = require("../../contracts");
const defaultBench = require("../../contracts/bench");

const CSV_HEADER =
  "eventId,committedAt,startMs,endMs,instanceId,version,status,classification\n";

function ensure(condition, message) {
  if (!condition) throw new Error(message);
}

function defaultSleep(ms) {
  return new Promise(resolve => setTimeout(resolve, Math.max(0, ms)));
}

function validateE6Plan(plan) {
  ensure(plan && typeof plan === "object" && !Array.isArray(plan), "Invalid plan JSON");
  ensure(
    typeof plan.runId === "string" && /^[a-zA-Z0-9_.:-]{1,128}$/.test(plan.runId),
    "Invalid runId"
  );
  ensure(plan.experiment === "E6", "Expected experiment E6");
  ensure(typeof plan.group === "string" && plan.group.length > 0, "Missing group");
  ensure(Number.isSafeInteger(plan.repeat) && plan.repeat >= 1, "Invalid repeat");
  validateConfig(plan.config);
  ensure(
    plan.config.store === "cluster" && plan.config.cache !== "off",
    "E6 requires store=cluster and an enabled L1 cache policy"
  );
  ensure(["normal", "drop"].includes(plan.loss), "Invalid E6 loss mode");
  ensure(
    Array.isArray(plan.instances) && plan.instances.length >= 2,
    "Plan requires two instances [A, B]"
  );
  const pollMs = plan.pollMs ?? defaults.experiment.e6.pollMs;
  const observationMs = plan.observationMs ?? defaults.experiment.e6.observationMs;
  ensure(Number.isSafeInteger(pollMs) && pollMs > 0, "Invalid pollMs");
  ensure(
    Number.isSafeInteger(observationMs) && observationMs >= pollMs,
    "Invalid observationMs"
  );
  return { pollMs, observationMs };
}

function pickSyntheticAddress(plan) {
  if (plan.address !== undefined) {
    ensure(/^k\d{6}$/.test(plan.address), "Expected synthetic address k000001..k999999");
    return plan.address;
  }
  const size =
    Number.isSafeInteger(plan.datasetSize) && plan.datasetSize > 0
      ? plan.datasetSize
      : defaults.experiment.datasetSize;
  // Prefer k000002 so prior `bench check` reads on k000001 do not shorten B's fresh L1 TTL.
  const rank = Math.min(2, size);
  return "k" + String(rank).padStart(6, "0");
}

function buildEventId(plan) {
  const cleanRun = String(plan.runId)
    .replace(/[^a-zA-Z0-9_.:-]/g, "-")
    .slice(0, 100);
  const id = `${cleanRun}-${plan.loss}`;
  ensure(/^[a-zA-Z0-9_.:-]{1,128}$/.test(id), "Failed to derive valid eventId");
  return id;
}

async function fetchJson(fetchImpl, url, headers = {}) {
  const response = await fetchImpl(url, {
    method: "GET",
    headers: { Accept: "application/json", ...headers },
    redirect: "manual",
    signal: AbortSignal.timeout(10000)
  });
  const text = await response.text();
  ensure(
    response.status === 200,
    `GET ${new URL(url).pathname} HTTP ${response.status}, expected 200`
  );
  try {
    return JSON.parse(text);
  } catch {
    throw new Error(`GET ${new URL(url).pathname} returned invalid JSON`);
  }
}

async function probeRedirect(fetchImpl, url, now) {
  const startMs = Math.trunc(now());
  try {
    const response = await fetchImpl(url, {
      method: "GET",
      redirect: "manual",
      signal: AbortSignal.timeout(10000)
    });
    // Drain body if any to keep HTTP keep-alive sockets reusable.
    await response.arrayBuffer().catch(() => {});
    const endMs = Math.max(startMs, Math.trunc(now()));
    return {
      startMs,
      endMs,
      status: response.status,
      location: response.headers.get("location"),
      error: null
    };
  } catch (err) {
    const endMs = Math.max(startMs, Math.trunc(now()));
    return {
      startMs,
      endMs,
      status: 0,
      location: null,
      error: err?.message || "request failed"
    };
  }
}

async function verifyLiveConfigs(fetchImpl, instanceA, instanceB, planConfig, adminHeaders) {
  const [configA, configB] = await Promise.all([
    fetchJson(fetchImpl, `${instanceA}${defaults.paths.config}`, adminHeaders),
    fetchJson(fetchImpl, `${instanceB}${defaults.paths.config}`, adminHeaders)
  ]);
  validateConfig(configA);
  validateConfig(configB);
  ensure(
    isDeepStrictEqual(configA, configB),
    "Instance A and B live configurations or revisions do not match"
  );
  const expected = { ...planConfig, revision: configA.revision };
  ensure(
    isDeepStrictEqual(configA, expected),
    `Live instance config mismatch with plan (expected store=${planConfig.store},cache=${planConfig.cache},invalidation=${planConfig.invalidation}; got store=${configA.store},cache=${configA.cache},invalidation=${configA.invalidation})`
  );
  return configB;
}

async function runE6(plan, outDir, deps = {}) {
  const { pollMs, observationMs } = validateE6Plan(plan);
  const benchApi = deps.bench ?? defaultBench;
  const fetchImpl = deps.fetch ?? globalThis.fetch;
  const now = deps.now ?? (() => Date.now());
  const sleep = deps.sleep ?? defaultSleep;
  const adminToken = deps.adminToken ?? process.env[defaults.auth.adminEnv];
  const adminHeaders = adminToken ? { [defaults.auth.adminHeader]: adminToken } : {};

  ensure(typeof outDir === "string" && outDir.trim().length > 0, "Missing --out directory");
  fs.mkdirSync(outDir, { recursive: true });
  const readsPath = path.join(outDir, "reads.csv");
  const summaryPath = path.join(outDir, "summary.json");
  if (fs.existsSync(readsPath) || fs.existsSync(summaryPath)) {
    throw new Error("Output files already exist in " + outDir);
  }

  const instanceA = new URL(plan.instances[0]).origin;
  const instanceB = new URL(plan.instances[1]).origin;
  const address = pickSyntheticAddress(plan);
  const key = buildLinkKey(null, address);
  const readUrl = `${instanceB}/${address}`;
  const eventId = buildEventId(plan);

  let stage = "verify-config";
  try {
    const liveConfigB = await verifyLiveConfigs(
      fetchImpl,
      instanceA,
      instanceB,
      plan.config,
      adminHeaders
    );

    stage = "arm-drop";
    if (plan.loss === "drop") {
      await benchApi.armDrop({
        instances: plan.instances,
        instanceId: "B",
        eventId
      });
    }

    stage = "prewarm";
    const metricsBefore = await fetchJson(
      fetchImpl,
      `${instanceB}${defaults.paths.metrics}`,
      adminHeaders
    );
    ensure(
      metricsBefore?.instanceId === undefined || metricsBefore.instanceId === "B",
      "Unexpected instanceId on Instance B metrics"
    );
    ensure(
      metricsBefore?.revision === liveConfigB.revision,
      "Instance B metrics/config revision mismatch"
    );
    const hits0 = metricsBefore?.totals?.l1Hits;
    ensure(
      Number.isSafeInteger(hits0) && hits0 >= 0,
      "Instance B metrics missing valid totals.l1Hits"
    );

    // Read #1 populates Redis + L1 on cold cache (or hits L1 if already warm).
    const warm1 = await probeRedirect(fetchImpl, readUrl, now);
    ensure(
      !warm1.error && warm1.status === 302 && typeof warm1.location === "string" && warm1.location,
      `Instance B prewarm failed (HTTP ${warm1.status})`
    );
    const oldTarget = warm1.location;
    ensure(
      oldTarget !== "/404" && oldTarget !== "/banned",
      `Instance B prewarm returned invalid redirect target (${oldTarget})`
    );

    const metricsMid = await fetchJson(
      fetchImpl,
      `${instanceB}${defaults.paths.metrics}`,
      adminHeaders
    );
    const hits1 = metricsMid?.totals?.l1Hits;
    ensure(
      Number.isSafeInteger(hits1) && hits1 >= hits0,
      "Instance B totals.l1Hits invalid after first prewarm read"
    );

    // Read #2 must hit Instance B's L1 cache and advance totals.l1Hits.
    const warm2 = await probeRedirect(fetchImpl, readUrl, now);
    ensure(
      !warm2.error && warm2.status === 302 && warm2.location === oldTarget,
      `Instance B warm confirmation mismatch (HTTP ${warm2.status})`
    );

    const metricsAfter = await fetchJson(
      fetchImpl,
      `${instanceB}${defaults.paths.metrics}`,
      adminHeaders
    );
    const hits2 = metricsAfter?.totals?.l1Hits;
    ensure(
      metricsBefore?.totals?.since === metricsAfter?.totals?.since,
      "Instance B totals.since changed during prewarm"
    );
    ensure(
      Number.isSafeInteger(hits2) && hits2 > hits1,
      `Instance B prewarm did not hit L1 cache (totals.l1Hits remained ${hits2})`
    );

    const prefix = String(plan.targetPrefix || defaults.experiment.targetPrefix).replace(
      /\/+$/,
      ""
    );
    let newTarget = `${prefix}/e6/${encodeURIComponent(eventId)}/${address}`;
    if (newTarget === oldTarget) {
      newTarget = `${prefix}/e6-alt/${Math.trunc(now())}/${address}`;
    }

    stage = "poll-and-mutate";
    const rawSamples = [];
    let stopAfterMs = Infinity;
    let aborted = false;
    let firstPreCommitDone;
    const firstPreCommit = new Promise(resolve => {
      firstPreCommitDone = resolve;
    });

    const pollLoop = (async () => {
      let nextTick = now();
      let notifiedFirst = false;
      while (!aborted) {
        const current = now();
        if (current > stopAfterMs) break;
        const sample = await probeRedirect(fetchImpl, readUrl, now);
        rawSamples.push(sample);
        if (!notifiedFirst) {
          notifiedFirst = true;
          firstPreCommitDone();
        }
        nextTick += pollMs;
        const delay = nextTick - now();
        if (now() > stopAfterMs) break;
        if (delay > 0) await sleep(delay);
        else nextTick = now();
      }
      if (!notifiedFirst) firstPreCommitDone();
    })();

    let commit;
    try {
      await firstPreCommit;
      stage = "mutate";
      commit = await benchApi.mutate({
        instances: plan.instances,
        instanceId: "A",
        op: "update",
        key,
        target: newTarget,
        eventId
      });
      stage = "observe";
      stopAfterMs = commit.committedAt + observationMs;
      await pollLoop;
    } catch (err) {
      aborted = true;
      await pollLoop.catch(() => {});
      throw err;
    }

    stage = "summarize";
    const committedAt = commit.committedAt;
    const keyInfo = commit.keys.find(item => item.key === key) ?? commit.keys[0];
    const newVersion = keyInfo.version;
    const oldVersion = Math.max(0, newVersion - 1);
    const windowLimit = committedAt + observationMs;

    // Strictly retain only samples initiated within (committedAt, committedAt + observationMs].
    const postCommit = rawSamples.filter(
      s => s.startMs > committedAt && s.startMs <= windowLimit
    );
    if (postCommit.length === 0) {
      const emptySummary = {
        runId: plan.runId,
        experiment: plan.experiment,
        group: plan.group,
        repeat: plan.repeat,
        status: "failed",
        metrics: {
          samples: 0,
          staleReads: 0,
          freshReads: 0,
          staleRatio: null,
          maxStaleMs: null,
          unrecovered: null
        },
        limitations: ["观察窗口内无有效读取样本"]
      };
      fs.writeFileSync(readsPath, CSV_HEADER, { encoding: "utf8", flag: "wx" });
      fs.writeFileSync(summaryPath, JSON.stringify(emptySummary, null, 2) + "\n", {
        encoding: "utf8",
         flag: "wx"
      });
      throw new Error(
        `No valid read samples within observation window (${committedAt}, ${windowLimit}]`
      );
    }

    let staleReads = 0;
    let freshReads = 0;
    let errorReads = 0;
    let maxStaleMs = 0;
    const csvLines = [CSV_HEADER];

    const classified = postCommit.map(sample => {
      let classification = "error";
      let version = -1;
      if (!sample.error && sample.status === 302) {
        if (sample.location === oldTarget) {
          classification = "stale";
          version = oldVersion;
          staleReads++;
          maxStaleMs = Math.max(maxStaleMs, sample.startMs - committedAt);
        } else if (sample.location === newTarget) {
          classification = "fresh";
          version = newVersion;
          freshReads++;
        } else {
          errorReads++;
        }
      } else {
        errorReads++;
      }

      csvLines.push(
        [
          commit.eventId,
          committedAt,
          sample.startMs,
          sample.endMs,
          "B",
          version,
          sample.status,
          classification
        ].join(",") + "\n"
      );

      return { ...sample, classification, version };
    });

    const samples = classified.length;
    const staleRatio = staleReads / samples;
    const unrecovered = classified[samples - 1].classification === "stale";
    const limitations = [];
    if (unrecovered) {
      limitations.push("截至观察结束未恢复");
    }
    if (errorReads > 0) {
      limitations.push(`观测窗口内存在异常读取样本: ${errorReads}`);
    }

    const status = errorReads === 0 ? "passed" : "failed";
    const summary = {
      runId: plan.runId,
      experiment: plan.experiment,
      group: plan.group,
      repeat: plan.repeat,
      status,
      metrics: {
        samples,
        staleReads,
        freshReads,
        staleRatio,
        maxStaleMs,
        unrecovered
      },
      limitations
    };

    fs.writeFileSync(readsPath, csvLines.join(""), { encoding: "utf8", flag: "wx" });
    fs.writeFileSync(summaryPath, JSON.stringify(summary, null, 2) + "\n", {
      encoding: "utf8",
      flag: "wx"
    });

    if (status !== "passed") {
      throw new Error(`Observed ${errorReads} invalid redirect sample(s)`);
    }
    return summary;
  } catch (err) {
    const wrapped = new Error(`e6 ${stage} failed: ${err.message}`, { cause: err });
    wrapped.stage = stage;
    throw wrapped;
  }
}

async function main(argv = process.argv.slice(2)) {
  const { values } = parseArgs({
    args: argv,
    options: {
      plan: { type: "string" },
      out: { type: "string" }
    }
  });
  ensure(values.plan && values.out, "Usage: node e6.js --plan <plan.json> --out <dir>");
  const raw = fs.readFileSync(values.plan, "utf8").replace(/^\uFEFF/, "");
  const plan = JSON.parse(raw);
  const summary = await runE6(plan, values.out);
  console.log(JSON.stringify(summary));
}

if (require.main === module) {
  main().catch(err => {
    console.error(err.message || "e6 execution failed");
    process.exitCode = 1;
  });
}

module.exports = {
  validateE6Plan,
  pickSyntheticAddress,
  buildEventId,
  runE6,
  main
};
