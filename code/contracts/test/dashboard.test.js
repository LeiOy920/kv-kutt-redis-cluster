const test = require("node:test");
const assert = require("node:assert/strict");
const { createDashboard, createKvError } = require("..");
const config = require("../fixtures/config.json");
const metrics = require("../fixtures/metrics.json");

function mount(options, deps) {
  const routes = new Map();
  const dashboard = createDashboard(options);
  dashboard.register({
    get: (path, handler) => routes.set("GET " + path, handler),
    put: (path, handler) => routes.set("PUT " + path, handler)
  }, deps);
  assert.equal(routes.size, 3);
  return {
    request(method, body) {
      return routes.get(method)({ body }, {
        status(code) { this.code = code; return this; },
        json(data) { return { status: this.code, body: data }; }
      });
    },
    close: dashboard.close
  };
}
const get = "GET /api/kv-config";
const put = "PUT /api/kv-config";
const snapshot = "GET /api/kv-metrics";

test("mock API reads full objects, increments revision and rejects stale or invalid requests", async () => {
  const app = mount();
  assert.deepEqual(await app.request(get), { status: 200, body: config });
  const next = { ...config, store: "sql" };
  const expected = { status: 200, body: { ...next, revision: 1 } };
  assert.deepEqual(await app.request(put, next), expected);
  assert.deepEqual(await app.request(get), expected);
  assert.deepEqual(await app.request(snapshot), { status: 200, body: { ...metrics, revision: 1 } });
  for (const [input, status, code] of [[next, 409, "STALE"], [{ ...next, extra: true }, 400, "INVALID"]]) {
    const result = await app.request(put, input);
    assert.equal(result.status, status);
    assert.equal(result.body.code, code);
    assert.ok(result.body.message);
  }
  assert.deepEqual(await app.request(get), expected);
  await app.close();
});

test("injected sources and executor accept at most one concurrent PUT for each revision", async () => {
  let current = config;
  let writes = 0;
  const app = mount({ deps: { getSnapshot: () => metrics } }, {
    getConfig: () => current,
    async applyConfig(input) {
      writes++;
      await Promise.resolve();
      current = { ...input, revision: input.revision + 1 };
      return current;
    }
  });
  assert.deepEqual(await app.request(snapshot), { status: 200, body: metrics });
  const responses = await Promise.all([app.request(put, config), app.request(put, config)]);
  assert.deepEqual(responses.map(r => r.status), [200, 409]);
  assert.equal(writes, 1);
  assert.deepEqual((await app.request(get)).body, current);
  await app.close();
});

test("missing dependencies and failed writes return sanitized 503 and preserve old state", async () => {
  const broken = mount({}, { getSnapshot: () => null, getConfig: () => { throw new Error("secret"); } });
  for (const method of [snapshot, get, put]) {
    const reply = await broken.request(method, config);
    assert.equal(reply.status, 503);
    assert.equal(reply.body.code, "UNAVAILABLE");
    assert.doesNotMatch(reply.body.message, /secret/);
  }
  await broken.close();
  const app = mount({}, { applyConfig: async () => { throw createKvError("TIMEOUT", "private"); } });
  const result = await app.request(put, config);
  assert.equal(result.status, 503);
  assert.equal(result.body.code, "TIMEOUT");
  assert.doesNotMatch(result.body.message, /private/);
  assert.deepEqual((await app.request(get)).body, config);
  await app.close();
});
