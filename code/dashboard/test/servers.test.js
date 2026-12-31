const test = require("node:test");
const assert = require("node:assert/strict");
const http = require("node:http");
const { defaults } = require("../../contracts");
const { createMockServer } = require("../mock");
const { createDashboardServer } = require("../server");
const metrics = require("../fixtures/metrics.json");

async function start(t, server) {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise(resolve => {
    server.close(resolve);
    server.closeAllConnections();
  }));
  return "http://127.0.0.1:" + server.address().port;
}
async function request(url, method = "GET", data, status = 200, headers = {}) {
  const response = await fetch(url, {
    method, headers: { "Content-Type": "application/json", ...headers }, body: JSON.stringify(data)
  });
  assert.equal(response.status, status);
  return response.json();
}
async function setup(t) {
  const mock = await start(t, createMockServer());
  const proxy = await start(t, createDashboardServer({
    KV_MOCK_URL: mock, KV_DASHBOARD_MODE: "mock",
    KV_INSTANCE_A_URL: "http://127.0.0.1:1", KV_INSTANCE_B_URL: "http://127.0.0.1:1"
  }));
  return { mock, proxy, api: proxy + "/dashboard/api/" };
}

test("mock frames exercise heating, two copies, L1 and B timeout through proxy", async t => {
  const { api, mock } = await setup(t);
  const states = [];
  for (let frame = 0; frame < 5; frame++) {
    assert.deepEqual(await request(api + "mock-frame", "POST", { frame }), { frame, auto: false });
    const state = await request(api + "state");
    assert.equal(state.mode, "mock");
    assert.equal(state.frame.frame, frame);
    assert.equal(state.instances.A.online, true);
    assert.equal(state.instances.B.online, frame !== 4);
    assert.equal(state.nodes.length, 6);
    states.push(state);
  }
  const [even, heated, spread, cached, fault] = states;
  assert.equal(even.hot.length, 0);
  assert.equal(even.l1.hitRate, null);
  assert.equal(heated.hot[0].key, "link:default:k000001");
  assert.equal(heated.hot[0].level, 2);
  assert.ok(heated.instances.A.p99Ms > spread.instances.A.p99Ms);
  assert.ok(heated.nodes[2].readQps > spread.nodes[2].readQps);
  assert.deepEqual(spread.routes[0].copies.map(c => c.nodeId), ["m1", "m2"]);
  assert.equal(spread.routes[0].key, spread.hot[0].key);
  assert.ok(cached.l1.hitRate > 0.8);
  assert.ok(cached.nodes[0].readQps < spread.nodes[0].readQps);
  assert.equal(fault.instances.B.p99Ms, null);
  assert.equal(fault.configs.B, null);
  assert.equal((await request(mock + "/b/api/kv-metrics", "GET", undefined, 503)).code, "TIMEOUT");
  assert.equal((await request(api + "mock-frame", "POST", { auto: true })).auto, true);
  await request(api + "mock-frame", "POST", { frame: -1 }, 400);
});

test("GET /api/metrics serves the same dual-instance counters and routing as the dashboard", async t => {
  const { proxy, api, mock } = await setup(t);
  await request(api + "mock-frame", "POST", { frame: 2, auto: false });
  const state = await request(api + "state");
  const summary = await request(proxy + "/api/metrics");
  for (const field of ["nodes", "hot", "routes", "totals"]) {
    assert.deepEqual(summary[field], state[field]);
  }
  const a = await request(mock + "/a/api/kv-metrics");
  const b = await request(mock + "/b/api/kv-metrics");
  assert.ok(summary.instances.A.online && summary.instances.B.online);
  assert.equal(summary.totals.copy, a.totals.copy + b.totals.copy);
});

test("mock benchmark endpoints provide 200, 400, 409 and dual configuration read-back", async t => {
  const { api, mock } = await setup(t);
  const config = mock + "/a/api/kv-config";
  const initial = await request(config);
  assert.deepEqual(initial, defaults.config);
  assert.equal((await request(config, "PUT", {}, 400)).code, "INVALID");
  assert.equal((await request(config, "PUT", { ...initial, revision: 1 }, 409)).code, "STALE");
  const result = await request(api + "config", "PUT", { ...initial, detector: "fixed" });
  assert.equal(result.instances.A.config.detector, "fixed");
  assert.equal((await request(mock + "/b/api/kv-config")).revision, 1);
  await request(api + "config", "PUT", initial, 409);
  await request(api + "config", "PUT", initial, 403, { Origin: "http://elsewhere.invalid" });
});

test("real mode reports offline without consulting the available mock", async t => {
  const { api } = await setup(t);
  const state = await request(api + "state?mode=real");
  assert.equal(state.mode, "real");
  assert.equal(state.frame, null);
  assert.equal(state.instances.A.online, false);
  assert.equal(state.instances.B.online, false);
  assert.equal(state.qps, null);
  assert.equal(state.nodes, null);
  await request(api + "mock-frame?mode=real", "POST", { frame: 1 }, 404);
  await request(api + "state?mode=other", "GET", undefined, 400);
});

test("UI, font, logo and local ECharts bundle are served from an allowlist", async t => {
  const { proxy } = await setup(t);
  for (const file of ["/", "/styles.css", "/app.js", "/charts.js", "/vendor/echarts.min.js",
    "/assets/logo.png", "/assets/nunito-variable.woff2"]) {
    const response = await fetch(proxy + file);
    assert.equal(response.status, 200);
    const bytes = await response.arrayBuffer();
    if (file === "/") assert.match(Buffer.from(bytes).toString(), /分布式监控与策略控制台/);
    if (file.includes("echarts")) assert.ok(bytes.byteLength > 100000);
  }
  await request(proxy + "/server.js", "GET", undefined, 404);
});

test("admin token is injected only on real PUT, never returned on success or failure", async t => {
  const token = "sensitive-test-value";
  const seen = [];
  let reject = false;
  function upstream(instanceId) {
    let config = defaults.config;
    return http.createServer(async (req, res) => {
      seen.push([req.method, req.headers["x-kv-admin-token"]]);
      if (req.method === "PUT") {
        if (reject) {
          res.writeHead(403);
          return res.end(JSON.stringify({ message: token }));
        }
        let data = "";
        for await (const chunk of req) data += chunk;
        config = { ...JSON.parse(data), revision: config.revision + 1 };
      }
      res.end(JSON.stringify(req.url === defaults.paths.metrics ?
        { ...metrics, instanceId, at: Date.now(), token } : config));
    });
  }
  const api = await start(t, createDashboardServer({
    KV_ADMIN_TOKEN: token, KV_INSTANCE_A_URL: await start(t, upstream("A")),
    KV_INSTANCE_B_URL: await start(t, upstream("B"))
  })) + "/dashboard/api/";
  const state = await request(api + "state");
  assert.equal(state.mode, "real");
  assert.ok(state.instances.B.online);
  const success = await request(api + "config", "PUT", defaults.config);
  assert.ok(success.ok);
  reject = true;
  const denied = await request(api + "config", "PUT", success.instances.A.config, 403);
  assert.ok(!JSON.stringify([state, success, denied]).includes(token));
  assert.equal(seen.filter(([method]) => method === "PUT").length, 4);
  for (const [method, header] of seen) assert.equal(header, method === "PUT" ? token : undefined);
});
