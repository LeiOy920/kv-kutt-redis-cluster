const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createServer } = require("node:http");
const { once } = require("node:events");
const { execFile } = require("node:child_process");
const { promisify } = require("node:util");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const bench = require("../bench");
const { defaults: { paths, config, experiment } } = require("../validation");

const prefix = experiment.targetPrefix;
const key = "link:default:k000001";
const target = "https://example.org/v2/k000001";
const event = { op: "update", source: "A", eventId: "E6-42", committedAt: 123, keys: [{ key, version: 2 }] };
const commit = data => ({ "X-KV-Commit": Buffer.from(JSON.stringify(data)).toString("base64url") });

async function server(t, handler) {
  const calls = [];
  const app = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const url = new URL(req.url, "http://localhost");
    const call = { path: url.pathname, query: url.searchParams, headers: req.headers,
      method: req.method, body: body ? JSON.parse(body) : undefined };
    calls.push(call);
    const { status = 200, headers, json = {} } = await handler(call);
    res.writeHead(status, { "Content-Type": "application/json", ...headers });
    res.end(JSON.stringify(json));
  });
  app.listen(0, "127.0.0.1");
  await once(app, "listening");
  t.after(() => app.close());
  return { base: "http://127.0.0.1:" + app.address().port, calls };
}

async function cli(t, plan, args, env = {}, input) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "bench-test-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "plan.json");
  await fs.writeFile(file, "\uFEFF" + JSON.stringify(plan));
  if (input) {
    const req = path.join(dir, "input.json");
    await fs.writeFile(req, JSON.stringify(input));
    args.push("--input", req);
  }
  return promisify(execFile)(process.execPath, [require.resolve("../bench"), "--plan", file, ...args],
    { env: { KV_EXPERIMENT_MODE: "1", ...env } });
}

// Writes within a batch may arrive in any order. Check every address exactly once.
function assertCreates(calls, first, count, targetPrefix) {
  const sorted = [...calls].sort((a, b) => a.body.customurl.localeCompare(b.body.customurl));
  assert.equal(sorted.length, count);
  for (const [i, call] of sorted.entries()) {
    const address = "k" + String(first + i).padStart(6, "0");
    assert.equal(call.method, "POST");
    assert.equal(call.path, "/api/v2/links");
    assert.deepEqual(call.body, { customurl: address, target: targetPrefix + address });
  }
}

test("seed paginates before writes, updates only eligible defaults and bounds concurrency", async t => {
  const rows = [
    { address: "k000001", target: prefix + "k000001" },
    { address: "k000002", target, id: "update-me" },
    { address: "k000003", password: true },
    { address: "k000004", domain: "custom.example" },
    { address: "business", id: "unrelated" }
  ];
  let active = 0, peak = 0;
  const { base, calls } = await server(t, async ({ method, query }) => {
    if (method === "GET") {
      const offset = Number(query.get("skip"));
      return { json: { data: rows.slice(offset, offset + 2), total: rows.length } };
    }
    peak = Math.max(peak, ++active);
    await new Promise(resolve => setTimeout(resolve, 10));
    active--;
    return { status: method === "POST" ? 201 : 200 };
  });
  const result = await bench.seed({ instances: [base], datasetSize: 23, apiKey: "test-key" });
  assert.deepEqual(result, { created: 20, updated: 1, skipped: 2 });
  assert.ok(peak > 1 && peak <= 10);
  assert.ok(calls.every(call => call.headers["x-api-key"] === "test-key"));
  assert.deepEqual(calls.slice(0, 3).map(c => [c.method, c.query.get("skip")]),
    [["GET", "0"], ["GET", "2"], ["GET", "4"]]);
  const writes = calls.slice(3);
  const updates = writes.filter(c => c.method === "PATCH");
  assert.equal(updates.length, 1);
  assert.equal(updates[0].path, "/api/v2/links/update-me");
  assert.deepEqual(updates[0].body, { target: prefix + "k000002" });
  assertCreates(writes.filter(c => c.method !== "PATCH"), 4, 20, prefix);
  await assert.rejects(bench.seed({ limit: -1 }), /size/);
});

test("CLI seed uses login cookie once, respects --limit, plan prefix and ignores plan credentials", async t => {
  const { base, calls } = await server(t, ({ path, method }) => {
    if (path === "/api/v2/auth/login") return { json: { token: "test-cookie" } };
    return method === "GET" ? { json: { data: [] } } : { status: 201 };
  });
  const { stdout, stderr } = await cli(t, { instances: [base], datasetSize: 30, apiKey: "ignored", targetPrefix: target },
    ["--op", "seed", "--limit", "2"], { KV_ADMIN_EMAIL: "test@example.org", KV_ADMIN_PASSWORD: "test-password" });
  assert.equal(stderr, "");
  assert.deepEqual(JSON.parse(stdout), { created: 2, updated: 0, skipped: 0 });
  assert.deepEqual(calls[0].body, { email: "test@example.org", password: "test-password" });
  assert.ok(calls.slice(1).every(call => call.headers.cookie === "token=test-cookie"));
  assert.equal(calls[1].method, "GET");
  assert.equal(calls[1].path, "/api/v2/links");
  assertCreates(calls.slice(2), 1, 2, target);
});

test("CLI reports the failing check endpoint and never follows a management redirect", async t => {
  const { base, calls } = await server(t, ({ path }) => {
    if (path === paths.config) return { json: config };
    if (path === paths.metrics) return { status: 503 };
    return { status: 302, headers: { Location: "/redirected" } };
  });
  const plan = { instances: [base] };
  await assert.rejects(cli(t, plan, ["--op", "check"]), err =>
    err.code === 1 && /check failed.*kv-metrics.*503/.test(err.stderr));
  await assert.rejects(cli(t, plan, ["--op", "seed"], { KV_API_KEY: "test" }), err =>
    err.code === 1 && /seed failed.*302/.test(err.stderr));
  assert.ok(!calls.some(call => call.path === "/redirected"));
});

test("reset, start/stop and drop use internal authentication and select the intended peers", async t => {
  const make = () => server(t, () => ({ json: { armed: true } }));
  const a = await make(), b = await make();
  const run = { runId: "test-run", experiment: "E6" };
  const plan = { ...run, instances: [a.base, b.base], internalToken: "peer", experimentMode: "1" };
  await bench.reset(plan);
  await bench.startRun(plan);
  await bench.stopRun(plan);
  await bench.armDrop({ ...plan, eventId: "E6-42" });
  await bench.armDrop({ ...plan, eventId: "E6-43", instanceId: "A" });
  for (const { calls } of [a, b]) {
    assert.deepEqual(calls.map(c => c.path), [paths.reset, paths.run, paths.run, paths.dropNext]);
    assert.ok(calls.every(c => c.method === "POST" && c.headers["x-kv-internal-token"] === "peer"));
    assert.deepEqual(calls[1].body, { ...run, action: "start" });
    assert.deepEqual(calls[2].body, { ...run, action: "stop" });
  }
  assert.deepEqual(a.calls[3].body, { eventId: "E6-43" });
  assert.deepEqual(b.calls[3].body, { eventId: "E6-42" });
  for (const extra of [{ experimentMode: "0" }, { eventId: "" }, { eventId: "a\nb" }, { instanceId: "C" }]) {
    await assert.rejects(bench.armDrop({ ...plan, eventId: "id", ...extra }));
  }
  assert.equal(b.calls.length, 4);
  await assert.rejects(bench.reset({ ...plan, experimentMode: "0" }), /EXPERIMENT_MODE/);
  await assert.rejects(bench.startRun({ ...plan, experimentMode: "0" }), /EXPERIMENT_MODE/);
});

test("check compares full configs and exact manual redirects, without forwarding credentials", async t => {
  const state = { config, status: 302, location: prefix + "k000001" };
  const make = s => server(t, ({ path }) => {
    if (path === paths.config) return { json: s.config };
    if (path === paths.metrics) return { json: { revision: s.config.revision } };
    return { status: s.status, headers: { Location: s.location } };
  });
  const a = await make({ ...state }), b = await make(state);
  const plan = { instances: [a.base, b.base], adminToken: "admin" };
  assert.equal((await bench.check(plan)).sample, 302);
  for (const { calls } of [a, b]) {
    assert.equal(calls.length, 3);
    assert.equal(calls[0].headers["x-kv-admin-token"], "admin");
    assert.equal(calls[2].headers["x-kv-admin-token"], undefined);
  }
  state.config = { ...config, revision: 1 };
  await assert.rejects(bench.check(plan), /mismatch/);
  state.config = { ...config, capacity: 10 };
  await assert.rejects(bench.check(plan), /mismatch/);
  state.config = config;
  state.location = "/404";
  await assert.rejects(bench.check(plan), /Location/);
  state.status = 301;
  await assert.rejects(bench.check(plan), /301/);
});

test("all mutation routes resolve an exact default-domain ID and match the response event", async t => {
  let expected;
  const { base, calls } = await server(t, ({ method }) => {
    if (method === "GET") return { json: { data: [
      { address: "k000001", domain: "custom.example", id: "wrong" },
      { address: "k000001-more", id: "wrong" }, { address: "k000001", id: "right" }
    ] } };
    return { headers: commit(expected), status: expected.op === "create" ? 201 : 200 };
  });
  const opts = { key, eventId: event.eventId, target, address: "k000002", instances: [base],
    experimentMode: "1", apiKey: "test" };
  for (const [op, method, suffix, body] of [
    ["create", "POST", "", { customurl: "k000001", target }],
    ["update", "PATCH", "/right", { target }],
    ["rename", "PATCH", "/right", { address: opts.address }],
    ["delete", "DELETE", "/right", undefined],
    ["ban", "POST", "/admin/ban/right", {}]
  ]) {
    expected = structuredClone({ ...event, op });
    if (op === "rename") expected.keys.push({ key: "link:default:k000002", version: 1 });
    assert.deepEqual(await bench.mutate({ ...opts, op }), expected);
    const last = calls.at(-1);
    assert.equal(last.path, "/api/v2/links" + suffix);
    assert.equal(last.method, method);
    assert.deepEqual(last.body, body);
    assert.equal(last.headers["x-kv-event-id"], event.eventId);
  }
  const count = calls.length;
  for (const extra of [{ key: "bad" }, { key: "link:1:k000001" }, { key: "link:default:real" },
    { op: "rename", address: "real" }, { eventId: "bad id" }, { op: "expire" }]) {
    await assert.rejects(bench.mutate({ ...opts, op: "update", ...extra }));
  }
  assert.equal(calls.length, count);
});

test("mutate rejects missing, malformed, invalid and unrelated commit headers", async t => {
  let headers;
  const { base } = await server(t, () => ({ status: 201, headers }));
  for (headers of [{}, { "X-KV-Commit": "??" }, commit({}), commit(event),
    commit({ ...event, op: "create", source: "B" }), commit({ ...event, op: "create", eventId: "wrong" }),
    commit({ ...event, op: "create", keys: [{ key: "link:default:k000002", version: 1 }] })]) {
    await assert.rejects(bench.mutate({ instances: [base], apiKey: "test", experimentMode: "1",
      eventId: event.eventId, key, op: "create", target }), /X-KV-Commit/);
  }
});

test("CLI mutate prints only the commit, fails closed on input overrides and sanitizes errors", async t => {
  const { base } = await server(t, ({ path, method }) => {
    if (path === paths.reset) return { status: 403, json: { message: "private-secret" } };
    if (method === "GET") return { json: { data: [{ address: "k000001", id: "item" }] } };
    return { headers: commit({ ...event, unexpectedField: "private-secret" }) };
  });
  const plan = { instances: [base] }, env = { KV_API_KEY: "private-secret", KV_INTERNAL_TOKEN: "private-secret" };
  const args = ["--op", "mutate"];
  const input = { op: "update", key, target, eventId: event.eventId };
  const { stdout, stderr } = await cli(t, plan, [...args], env, input);
  assert.deepEqual(JSON.parse(stdout), event);
  assert.equal(stderr, "");
  await assert.rejects(cli(t, plan, [...args], env, { ...input, safeSyntheticOnly: false, key: "link:default:real" }),
    err => err.code === 1 && /mutate failed.*synthetic/.test(err.stderr));
  await assert.rejects(cli(t, plan, ["--op", "reset"], env), err =>
    err.code === 1 && err.stdout === "" && /reset failed.*403/.test(err.stderr) && !err.stderr.includes("private-secret"));
  await assert.rejects(cli(t, plan, ["--op", "unknown"]), err => err.code === 1 && /arguments/.test(err.stderr));
});
