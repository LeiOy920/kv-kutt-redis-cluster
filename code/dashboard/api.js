const { isDeepStrictEqual } = require("node:util");
const { createKvError, defaults, validateConfig } = require("../contracts");

const errors = {
  INVALID: [400, "参数无效，请核对配置字段与策略组合"],
  FORBIDDEN: [403, "禁止写入，请检查实验模式和授权"],
  STALE: [409, "版本冲突或两端策略不一致，请重新读取配置"],
  TIMEOUT: [503, "实例响应超时"],
  UNAVAILABLE: [503, "依赖不可用或复读校验失败"]
};

function failure(err) {
  const code = typeof err?.code === "string" && Object.hasOwn(errors, err.code) ? err.code : "UNAVAILABLE";
  const [status, message] = errors[code];
  return { status, error: { code, message } };
}

async function readConfig(client) {
  try {
    return structuredClone(validateConfig(await client.getConfig()));
  } catch (err) {
    if (err?.code === "TIMEOUT") throw err;
    throw createKvError("UNAVAILABLE", "Missing configuration");
  }
}

// Project only the public v1 schema, including nested fields, at both HTTP boundaries.
const numeric = value => Number.isFinite(value) ? value : null;
const numbers = (source, fields) => Object.fromEntries(fields.map(k => [k, numeric(source?.[k])]));
const list = (items, pick) => Array.isArray(items) ? items.map(pick) : null;
const readFields = ["original", "copy", "sql", "fallback"];
const totalFields = [...readFields, "redisReads", "l1Hits", "l1Misses"];
function identifier(value) {
  if (typeof value !== "string" || /[\s/]/.test(value)) throw createKvError("UNAVAILABLE", "Invalid ID");
  return value;
}

function publicSnapshot(data) {
  if (!Number.isSafeInteger(data?.at) || !["A", "B"].includes(data.instanceId)) {
    throw createKvError("UNAVAILABLE", "Missing metrics");
  }
  return {
    ...numbers(data, ["schema", "at", "revision", "windowMs", "requests", "errors", "qps", "p99Ms", "errorRate"]),
    instanceId: data.instanceId,
    l1: numbers(data.l1, ["hits", "misses", "hitRate", "size"]),
    reads: numbers(data.reads, readFields),
    totals: numbers(data.totals, ["since", ...totalFields]),
    nodes: list(data.nodes, node => ({
      nodeId: identifier(node.nodeId), role: node.role === "master" ? "master" : "replica",
      masterId: node.masterId == null ? null : identifier(node.masterId),
      healthy: typeof node.healthy === "boolean" ? node.healthy : null,
      ...numbers(node, ["readQps", "usedBytes"])
    })),
    hot: list(data.hot, item => ({ key: identifier(item.key), ...numbers(item, ["level", "rate"]) })),
    routes: list(data.routes, item => ({
      key: identifier(item.key),
      copies: item.copies.map(c => ({ key: identifier(c.key), nodeId: identifier(c.nodeId) }))
    }))
  };
}

function aggregateSnapshots(sampleA, sampleB, now = Date.now(), maxAgeMs = defaults.controller.maxAgeMs) {
  const live = [];
  function describe(sample) {
    const at = numeric(sample?.at);
    const stale = at !== null && now - at > maxAgeMs;
    const online = at !== null && !stale;
    if (online) live.push(sample);
    return {
      online, stale, at, qps: online ? numeric(sample.qps) : null,
      p99Ms: online && sample.requests !== 0 ? numeric(sample.p99Ms) : null,
      errorRate: online ? numeric(sample.errorRate) : null
    };
  }
  const instances = { A: describe(sampleA), B: describe(sampleB) };
  function sum(get) {
    const values = live.map(get);
    return values.length && values.every(Number.isFinite) ? values.reduce((a, b) => a + b) : null;
  }
  const requests = sum(s => s.requests);
  const errors = sum(s => s.errors);
  const hits = sum(s => s.l1?.hits);
  const misses = sum(s => s.l1?.misses);
  const queries = hits == null || misses == null ? null : hits + misses;
  const hot = new Map();
  for (const sample of live) {
    for (const { key, rate, level } of sample.hot ?? []) {
      const old = hot.get(key);
      hot.set(key, { key, rate: Math.max(old?.rate ?? 0, rate), level: Math.max(old?.level ?? 0, level) });
    }
  }
  const nodeSource = live.find(s => s.nodes?.length) ?? live.find(s => s.nodes);
  // An empty leader route table is authoritative after a withdrawal.
  const routes = live.find(s => s.routes != null)?.routes ?? null;
  // Each instance can reset independently. Only report a shared start if it exists.
  const since = numeric(live[0]?.totals?.since);
  const totals = Object.fromEntries(totalFields.map(k => [k, sum(s => s.totals?.[k])]));
  totals.since = live.every(s => s.totals?.since === since) ? since : null;
  return {
    at: now, instances, totals, qps: sum(s => s.qps), requests, errors,
    errorRate: requests && errors != null ? errors / requests : null,
    l1: { hits, misses, hitRate: queries ? hits / queries : null },
    reads: Object.fromEntries(readFields.map(k => [k, sum(s => s.reads?.[k])])),
    nodes: nodeSource?.nodes ?? null, nodeSource: nodeSource?.instanceId ?? null, routes,
    hot: live.some(s => s.hot != null) ? [...hot.values()].sort((a, b) =>
      b.rate - a.rate || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0)) : null
  };
}

// Revisions are independent counters. A compensating PUT advances only one of them.
function samePolicy(a, b) {
  return !!(a && b) && isDeepStrictEqual({ ...a, revision: 0 }, { ...b, revision: 0 });
}

async function applyDualConfig(clientA, clientB, nextConfig, expectedB) {
  const clients = [clientA, clientB];
  const readBoth = () => Promise.all(clients.map(c => readConfig(c).catch(() => null)));
  const before = await readBoth();
  let current = before;
  const rollback = { attempted: false, succeeded: false };
  const applied = [false, false];
  function finish(err) {
    const { status, error } = err ? failure(err) : { status: 200, error: null };
    const instance = i => ({
      previousRevision: before[i]?.revision ?? null, applied: applied[i], config: current[i]
    });
    return { ok: !err, status, rollback, instances: { A: instance(0), B: instance(1) }, error };
  }
  try { validateConfig(nextConfig); } catch (err) { return finish(err); }
  if (!before.every(Boolean)) return finish({ code: "UNAVAILABLE" });
  if (!samePolicy(...before) || nextConfig.revision !== before[0].revision ||
      (expectedB !== undefined && expectedB !== before[1].revision)) return finish({ code: "STALE" });

  const writes = await Promise.allSettled(clients.map(async (client, i) => {
    return client.putConfig({ ...structuredClone(nextConfig), revision: before[i].revision });
  }));
  current = await readBoth();
  // Retry a missing verification read before deciding whether to compensate.
  if (current.includes(null)) current = await readBoth();
  // A timeout can lose a successful response. Check the actual policy and exact
  // revision before compensating, so we never revert someone else's later PUT.
  for (const [i, value] of current.entries()) {
    applied[i] = samePolicy(value, nextConfig) && value.revision === before[i].revision + 1;
  }
  const rejected = writes.find(w => w.status === "rejected");
  if (!rejected && applied.every(Boolean)) return finish();

  const undo = writes.map((write, i) => {
    if (write.status === "rejected" && ["STALE", "INVALID", "FORBIDDEN"].includes(write.reason?.code)) {
      return false;
    }
    // If GET is still down, a validated PUT acknowledgement also supplies
    // a safe compare-and-set revision. Never guess an unknown revision.
    return applied[i] || (current[i] === null && samePolicy(write.value, nextConfig) &&
      write.value.revision === before[i].revision + 1);
  });
  if (undo.some(Boolean)) {
    rollback.attempted = true;
    await Promise.allSettled(clients.map(async (client, i) => {
      if (undo[i]) {
        const revision = current[i]?.revision ?? writes[i].value.revision;
        await client.putConfig({ ...before[i], revision });
      }
    }));
    current = await readBoth();
    rollback.succeeded = current.every((value, i) => samePolicy(value, before[i]) &&
      value.revision === before[i].revision + (undo[i] ? 2 : 0));
  }
  return finish(rollback.attempted && !rollback.succeeded ? { code: "UNAVAILABLE" }
    : rejected?.reason ?? { code: "UNAVAILABLE" });
}

module.exports = { failure, readConfig, publicSnapshot, aggregateSnapshots, samePolicy, applyDualConfig };
