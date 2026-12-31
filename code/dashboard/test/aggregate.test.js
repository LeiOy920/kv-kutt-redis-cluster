const test = require("node:test");
const assert = require("node:assert/strict");
const { aggregateSnapshots } = require("../api");
const A = require("../fixtures/metrics.json");
const B = { ...A, instanceId: "B", p99Ms: 90, nodes: [{ nodeId: "other" }] };

test("combined rates are weighted, P99 stays per-instance, nodes appear once", () => {
  const state = aggregateSnapshots({ ...A, l1: { hits: 9, misses: 1 } },
    { ...B, l1: { hits: 1, misses: 89 }, requests: 100, errors: 2 }, A.at);
  assert.equal(state.l1.hitRate, 0.1);
  assert.equal(state.errorRate, 3 / 300);
  assert.equal(state.qps, 40);
  assert.equal(state.instances.A.p99Ms, 12);
  assert.equal(state.instances.B.p99Ms, 90);
  assert.ok(!("p99Ms" in state));
  assert.deepEqual(state.nodes, A.nodes);
  assert.equal(state.reads.fallback, 4);
});

test("totals include only live instances and preserve independent reset boundaries", () => {
  const reset = { ...B, totals: { ...B.totals, since: B.totals.since + 1, copy: 2 } };
  const { totals } = aggregateSnapshots(A, reset, A.at);
  assert.equal(totals.since, null);
  assert.equal(totals.copy, A.totals.copy + 2);
  assert.equal(totals.l1Hits, A.totals.l1Hits * 2);
  assert.deepEqual(aggregateSnapshots({ ...A, at: A.at - 4000 }, reset, A.at).totals, reset.totals);
  assert.equal(aggregateSnapshots(null, null, A.at).totals.redisReads, null);
});

test("empty windows and missing metrics preserve null", () => {
  const idle = { ...A, requests: 0, qps: 0, p99Ms: null, l1: { hits: 0, misses: 0 } };
  const state = aggregateSnapshots(idle, null, A.at);
  assert.equal(state.instances.A.p99Ms, null);
  assert.equal(state.instances.B.p99Ms, null);
  assert.equal(state.l1.hitRate, null);
  assert.equal(state.errorRate, null);
  assert.equal(state.qps, 0);
  const lost = aggregateSnapshots(null, null, A.at);
  assert.equal(lost.qps, null);
  assert.equal(lost.nodes, null);
  assert.equal(lost.reads.original, null);
});

test("3 seconds is fresh, older samples are excluded, B supplies nodes and routes", () => {
  const state = aggregateSnapshots({ ...A, at: A.at - 1 }, B, A.at + 3000);
  assert.ok(state.instances.A.stale);
  assert.equal(state.instances.A.online, false);
  assert.equal(state.instances.A.qps, null);
  assert.ok(state.instances.B.online);
  assert.equal(state.nodeSource, "B");
  assert.deepEqual(state.nodes, B.nodes);
  assert.equal(state.qps, B.qps);
  assert.deepEqual(state.routes, B.routes);
});

test("merge maxima independently, break rate ties by key, prefer authoritative A routes", () => {
  const a = { ...A, hot: [{ key: "z", rate: 12, level: 1 }, ...A.hot] };
  const b = { ...B, hot: [{ ...A.hot[0], level: 2, rate: 7 }], routes: [] };
  const state = aggregateSnapshots(a, b, A.at);
  assert.deepEqual(state.hot, [{ ...A.hot[0], level: 2 }, a.hot[0]]);
  assert.equal(state.routes[0].key, state.hot[0].key);
  assert.deepEqual(aggregateSnapshots({ ...A, routes: [] }, B, A.at).routes, []);
  assert.deepEqual(aggregateSnapshots({ ...A, routes: null }, B, A.at).routes, B.routes);
});
