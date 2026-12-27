const { defaults, createKvError, buildCopyKey } = require("../contracts");
const { createDashboard } = require("./index");
const { body, createServer, json, listen } = require("./http");
const frames = require("./fixtures/frames.json");
const baseline = require("./fixtures/config.json");
const metrics = require("./fixtures/metrics.json");

const key = "link:default:k000001";
function snapshot(frame, id, config, since) {
  const { qps, p99, rate, level, copies = 0, hits = 0, errors = 0 } = frame[id];
  const requests = qps * metrics.windowMs / 1000;
  const l1Hits = config.cache === "off" ? 0 : hits;
  const l1Misses = config.cache === "off" ? 0 : requests - l1Hits;
  const hot = config.detector !== "off" && rate ? [{ key, level, rate }] : [];
  const routes = config.replicas === "fixed" ? config.fixedKeys.map(k => route(k, config.fixedCount))
    : config.replicas === "adaptive" && hot.length ? [route(key, level)] : [];
  const copy = routes.length ? copies : 0;
  const reads = { original: requests - l1Hits - copy - errors, copy, sql: 0, fallback: 0 };
  const nodes = ["m1", "m2", "m3", "r1", "r2", "r3"].map((nodeId, i) => ({
    nodeId, role: i < 3 ? "master" : "replica", masterId: i < 3 ? null : "m" + (i - 2),
    healthy: true, readQps: i < 3 ? frame.masters[i] : 0,
    usedBytes: [112, 98, 126, 109, 95, 123][i] * 1000000
  }));
  return {
    schema: metrics.schema, windowMs: metrics.windowMs, at: Date.now(), revision: config.revision,
    instanceId: id, qps, requests, errors, errorRate: errors / requests, p99Ms: p99,
    l1: { hits: l1Hits, misses: l1Misses, hitRate: l1Hits + l1Misses ? l1Hits / requests : null,
      size: Math.min(l1Hits, config.capacity) },
    nodes, hot, routes, reads, totals: { since, ...reads, redisReads: reads.original + copy, l1Hits, l1Misses }
  };
}

function route(primary, count) {
  const copies = ["m1", "m2"].slice(0, count).map((nodeId, i) => ({
    key: buildCopyKey(i + 1, i, primary), nodeId
  }));
  return { key: primary, copies };
}

function createMockServer() {
  let frame = 0, timer, since = Date.now();
  const configs = { A: structuredClone(baseline), B: structuredClone(baseline) };
  const handlers = new Map();
  const modules = [];
  function select(index) {
    frame = index;
    since = Date.now();
    for (const id of ["A", "B"]) {
      configs[id] = { ...baseline, ...frames[frame].policy, revision: configs[id].revision + 1 };
    }
  }

  for (const id of ["A", "B"]) {
    const dashboard = createDashboard();
    modules.push(dashboard);
    const mount = method => (path, handler) => handlers.set(method + " /" + id.toLowerCase() + path, handler);
    dashboard.register({ get: mount("GET"), put: mount("PUT") }, {
      getConfig: () => configs[id],
      getSnapshot: () => snapshot(frames[frame], id, configs[id], since),
      async applyConfig(input) {
        configs[id] = { ...input, revision: input.revision + 1 };
        return configs[id];
      }
    });
  }
  const server = createServer(async (req, res, { pathname }) => {
    if (pathname === "/mock/frame" && ["GET", "POST"].includes(req.method)) {
      if (req.method === "POST") {
        const data = await body(req);
        if (!data || (data.frame === undefined && data.auto === undefined) ||
            (data.frame !== undefined && (!Number.isInteger(data.frame) || !frames[data.frame])) ||
            (data.auto !== undefined && typeof data.auto !== "boolean")) {
          throw createKvError("INVALID", "Invalid frame");
        }
        clearInterval(timer);
        timer = null;
        if (data.frame !== undefined) select(data.frame);
        if (data.auto) timer = setInterval(() => select((frame + 1) % frames.length), 8000).unref();
      }
      return json(res, 200, { frame, auto: !!timer });
    }
    const handler = handlers.get(req.method + " " + pathname);
    if (!handler) return json(res, 404, {});
    if (pathname.startsWith("/b/") && !frames[frame].B) throw createKvError("TIMEOUT", "Mock timeout");
    const input = req.method === "PUT" ? await body(req) : undefined;
    return handler({ body: input }, {
      status(status) { return { json: value => json(res, status, value) }; }
    });
  });
  server.on("close", () => {
    clearInterval(timer);
    for (const dashboard of modules) dashboard.close();
  });
  return server;
}

if (require.main === module) listen(createMockServer(), defaults.ports.mock);
module.exports = { createMockServer };
