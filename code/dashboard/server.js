const { readFile } = require("node:fs/promises");
const path = require("node:path");
const { defaults, createKvError } = require("../contracts");
const { aggregateSnapshots, applyDualConfig, failure, publicSnapshot, readConfig, samePolicy } = require("./api");
const { body, createServer, json, listen } = require("./http");

const files = new Map([
  ["/", ["web/index.html", "text/html; charset=utf-8"]],
  ["/styles.css", ["web/styles.css", "text/css; charset=utf-8"]],
  ["/app.js", ["web/app.js", "text/javascript; charset=utf-8"]],
  ["/charts.js", ["web/charts.js", "text/javascript; charset=utf-8"]],
  ["/vendor/echarts.min.js", ["node_modules/echarts/dist/echarts.min.js", "text/javascript"]],
  ["/assets/nunito-variable.woff2", ["../kutt/static/fonts/nunito-variable.woff2", "font/woff2"]],
  ["/assets/logo.png", ["../kutt/static/images/logo.png", "image/png"]]
]);

async function request(base, pathname, method = "GET", data, token) {
  const headers = {};
  if (data) headers["Content-Type"] = "application/json";
  if (method === "PUT" && token) headers[defaults.auth.adminHeader] = token;
  const response = await fetch(base.replace(/\/+$/, "") + pathname, {
    method, headers, body: JSON.stringify(data), redirect: "error",
    signal: AbortSignal.timeout(method === "PUT" ? 5000 : 850)
  });
  if (!response.ok) {
    await response.body?.cancel();
    const code = { 400: "INVALID", 403: "FORBIDDEN", 409: "STALE" }[response.status] || "UNAVAILABLE";
    throw Object.assign(new Error("Upstream failure"), { code });
  }
  return response.json();
}

function instance(base, id, token) {
  return {
    async metrics() {
      const data = publicSnapshot(await request(base, defaults.paths.metrics));
      return data.instanceId === id ? data : null;
    },
    getConfig: () => request(base, defaults.paths.config),
    putConfig: input => request(base, defaults.paths.config, "PUT", input, token)
  };
}

function createDashboardServer(env = process.env) {
  const [urlA, urlB] = defaults.experiment.instances;
  const mock = (env.KV_MOCK_URL || "http://127.0.0.1:" + defaults.ports.mock).replace(/\/+$/, "");
  const clients = {
    real: [instance(env.KV_INSTANCE_A_URL || urlA, "A", env.KV_ADMIN_TOKEN),
      instance(env.KV_INSTANCE_B_URL || urlB, "B", env.KV_ADMIN_TOKEN)],
    mock: [instance(mock + "/a", "A"), instance(mock + "/b", "B")]
  };
  const readonly = env.KV_DASHBOARD_READONLY === "1";
  const busy = new Set();
  async function mockFrame(input) {
    const value = await request(mock, "/mock/frame", input ? "POST" : "GET", input);
    if (!Number.isInteger(value.frame) || typeof value.auto !== "boolean") {
      throw createKvError("UNAVAILABLE", "Invalid frame response");
    }
    return { frame: value.frame, auto: value.auto };
  }

  return createServer(async (req, res, { pathname, searchParams }) => {
    if (req.method === "GET" && files.has(pathname)) {
      const [file, mime] = files.get(pathname);
      try {
        const content = await readFile(path.join(__dirname, file));
        res.writeHead(200, { "Content-Type": mime });
        return res.end(content);
      } catch {
        return json(res, 404, {});
      }
    }
    const mode = searchParams.get("mode") ?? env.KV_DASHBOARD_MODE ?? "real";
    if (!Object.hasOwn(clients, mode)) throw createKvError("INVALID", "Invalid mode");
    const [a, b] = clients[mode];
    if (req.method === "GET" && (pathname === "/dashboard/api/state" || pathname === "/api/metrics")) {
      const [ma, mb, A, B, frame] = await Promise.all([
        a.metrics().catch(() => null), b.metrics().catch(() => null),
        readConfig(a).catch(() => null), readConfig(b).catch(() => null),
        mode === "mock" ? mockFrame().catch(() => null) : null
      ]);
      return json(res, 200, {
        mode, readonly, frame, configs: { A, B }, synced: samePolicy(A, B),
        ...aggregateSnapshots(ma, mb)
      });
    }
    if (req.method === "PUT" && pathname === "/dashboard/api/config") {
      if (readonly) return json(res, 403, failure({ code: "FORBIDDEN" }).error);
      const input = await body(req);
      const expected = req.headers["x-kv-revision-b"];
      if (busy.has(mode)) throw createKvError("STALE", "Busy");
      busy.add(mode);
      try {
        const result = await applyDualConfig(a, b, input, expected === undefined ? undefined : Number(expected));
        return json(res, result.status, result);
      } finally {
        busy.delete(mode);
      }
    }
    if (req.method === "POST" && pathname === "/dashboard/api/mock-frame" && mode === "mock") {
      if (readonly) return json(res, 403, failure({ code: "FORBIDDEN" }).error);
      if (busy.has(mode)) throw createKvError("STALE", "Busy");
      const data = await body(req);
      if (!data || typeof data !== "object") throw createKvError("INVALID", "Invalid frame");
      return json(res, 200, await mockFrame({ frame: data.frame, auto: data.auto }));
    }
    return json(res, 404, {});
  }, env.HOST);
}

if (require.main === module) listen(createDashboardServer(), defaults.ports.dashboard, process.env.HOST);
module.exports = { createDashboardServer };
