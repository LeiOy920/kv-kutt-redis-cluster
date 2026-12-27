const test = require("node:test");
const assert = require("node:assert/strict");
const { createDashboard } = require("..");
const { defaults, createKvError } = require("../../contracts");
const metrics = require("../fixtures/metrics.json");

function mount(t, deps = {}) {
  const routes = {};
  const register = method => (path, handler) => { routes[method + path] = handler; };
  const dashboard = createDashboard();
  dashboard.register({ get: register("GET"), put: register("PUT") }, deps);
  t.after(() => dashboard.close());
  const call = (route, body) => routes[route]({ body }, {
    status(status) { return { json: data => ({ status, data }) }; }
  });
  return {
    get: () => call("GET/api/kv-config"), metrics: () => call("GET/api/kv-metrics"),
    put: input => call("PUT/api/kv-config", input)
  };
}

test("public GETs and PUT use host state, returning detached data", async t => {
  let config = structuredClone(defaults.config);
  const api = mount(t, {
    getSnapshot: () => metrics, getConfig: () => config,
    async applyConfig(input) { config = { ...input, revision: 1 }; return config; }
  });
  assert.deepEqual(await api.metrics(), { status: 200, data: metrics });
  (await api.get()).data.fixedKeys.push("unused");
  const input = { ...defaults.config, store: "sql" };
  assert.deepEqual(await api.put(input), { status: 200, data: { ...input, revision: 1 } });
  assert.deepEqual((await api.get()).data, config);
  assert.equal((await api.put(input)).status, 409);
  assert.equal(input.revision, 0);
});

test("400 on incomplete, unknown, malformed and incompatible settings", async t => {
  let calls = 0;
  const api = mount(t, { getConfig: () => defaults.config, applyConfig() { calls++; } });
  for (const input of [null, {}, ...[{ unknown: 1 }, { cache: "hot" }, { ttlMs: 0 },
    { replicas: "adaptive" }, { replicas: "fixed" }, { detector: "cms", store: "sql" },
    { fixedKeys: ["https://secret"] }].map(item => ({ ...defaults.config, ...item }))]) {
    const result = await api.put(input);
    assert.equal(result.status, 400);
    assert.equal(result.data.code, "INVALID");
    assert.doesNotMatch(JSON.stringify(result), /secret/);
  }
  assert.equal(calls, 0);
});

test("concurrent writes get STALE while a void host apply is verified via GET", async t => {
  let release, config = defaults.config;
  const wait = new Promise(resolve => { release = resolve; });
  const api = mount(t, {
    getConfig: () => config,
    async applyConfig(input) { await wait; config = { ...input, revision: 1 }; }
  });
  const first = api.put(config);
  const second = await api.put(config);
  assert.equal(second.status, 409);
  assert.equal(second.data.code, "STALE");
  release();
  assert.equal((await first).status, 200);
});

test("missing dependencies, wrong revision and malformed host result fail closed", async t => {
  const missing = mount(t);
  for (const result of await Promise.all([missing.get(), missing.metrics(), missing.put(defaults.config)])) {
    assert.equal(result.status, 503);
  }
  const api = mount(t, {
    getConfig: () => defaults.config, getSnapshot: () => null,
    applyConfig: input => ({ ...input, revision: input.revision + 2 })
  });
  assert.equal((await api.put(defaults.config)).status, 503);
  assert.equal((await api.metrics()).status, 503);
  assert.deepEqual((await api.get()).data, defaults.config);
});

test("errors and nested snapshot fields cannot reveal credentials, links or stack traces", async t => {
  const secret = "https://example.org/private/secret";
  const api = mount(t, {
    getConfig: () => defaults.config,
    getSnapshot: () => ({ ...metrics, token: secret, hot: [{ ...metrics.hot[0], target: secret }] }),
    async applyConfig() { throw createKvError("TIMEOUT", secret); }
  });
  const result = await api.put(defaults.config);
  assert.equal(result.status, 503);
  assert.equal(result.data.code, "TIMEOUT");
  assert.doesNotMatch(JSON.stringify(result), /secret|stack/);
  assert.deepEqual((await api.metrics()).data, metrics);
});
