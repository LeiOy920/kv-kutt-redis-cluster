"use strict";

// Run via stdin in the existing app-a container. Keep all credentials inside Compose.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { setTimeout: wait } = require("node:timers/promises");
const { defaults } = require("../../contracts");
const { samePolicy } = require("../../dashboard/api");
const { createDashboardServer } = require("../../dashboard/server");
const { createCluster } = require("../cluster");
const { createSql } = require("../../kutt/server/kv/sql");

async function main() {
  const env = process.env;
  assert.equal(env.KV_EXPERIMENT_MODE, "1");
  assert.equal(env.KV_USE_REAL_MODULES, "1");
  assert.equal(env.KV_INSTANCE_ID, "A");
  assert.equal(env.DB_HOST, "sql");
  const bases = ["http://app-a:3000", "http://app-b:3000"];
  const server = createDashboardServer({ KV_INSTANCE_A_URL: bases[0], KV_INSTANCE_B_URL: bases[1],
    KV_ADMIN_TOKEN: env.KV_ADMIN_TOKEN });
  const db = require("../../kutt/server/knex");
  const cluster = createCluster();
  const sql = createSql(db, async () => {});
  const uuid = randomUUID();
  const runId = "t3-http-" + uuid;
  const target = "https://example.org/t3/" + uuid;
  const get = async (url, init) => {
    const r = await fetch(url, { ...init, redirect: "manual", signal: AbortSignal.timeout(9000) });
    if (!r.ok) throw Error("HTTP " + r.status + " on " + new URL(url).pathname);
    return r.json();
  };
  const metrics = () => Promise.all(bases.map(base => get(base + defaults.paths.metrics)));
  let original, current, address, created, modified = false;
  const results = [];
  const state = () => get(dashboard + "/dashboard/api/state");
  let dashboard;
  async function switchTo(config) {
    const prior = await state();
    assert.ok(prior.synced && ["A", "B"].every(id => prior.configs[id].revision === current[id].revision),
      "Configuration changed concurrently");
    await get(dashboard + "/dashboard/api/config", { method: "PUT",
      headers: { "Content-Type": "application/json", "X-KV-Revision-B": String(current.B.revision) },
      body: JSON.stringify({ ...config, revision: current.A.revision }) });
    modified = true;
    current = (await state()).configs;
    assert.ok(samePolicy(current.A, config) && samePolicy(current.B, config));
  }
  async function visit(i) {
    const response = await fetch(bases[i] + "/" + address, { redirect: "manual",
      signal: AbortSignal.timeout(5000) });
    await response.body?.cancel();
    assert.ok(response.status === 302 && response.headers.get("location") === target,
      "Unexpected redirect on " + (i ? "B" : "A"));
  }
  try {
    await new Promise((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
    dashboard = "http://127.0.0.1:" + server.address().port;
    for (const file of ["/", "/app.js", "/vendor/echarts.min.js"]) {
      const asset = await fetch(dashboard + file);
      assert.ok(asset.ok && (await asset.text()).length > 100);
    }
    const start = await state();
    assert.ok(start.synced && start.instances.A.online && start.instances.B.online);
    original = current = start.configs;
    assert.equal(original.A.store, "sql", "Start with the idle SQL baseline");
    // A unique, unowned test link avoids accounts, visit queues and existing dataset rows.
    for (let i = 0; i < 64; i++) {
      const name = "t3" + uuid.replaceAll("-", "").slice(0, 12) + i;
      if ((await cluster.getSlotOwner("link:default:" + name)).nodeId === "m3") {
        address = name;
        break;
      }
    }
    assert.ok(address);
    const key = "link:default:" + address;
    created = await sql.create({ address, uuid, target, expire_in: new Date(Date.now() + 600000) });
    for (const [group, count, route] of [["A",0,"roundRobin"],["B",1,"roundRobin"],
        ["C",2,"roundRobin"],["E",2,"random"],["F",2,"latency"]]) {
      await switchTo({ ...defaults.config, route, replicas: count ? "fixed" : "off",
        fixedKeys: count ? [key] : [], fixedCount: count });
      await visit(0);
      await visit(1);
      const copies = m => m.routes.find(item => item.key === key)?.copies ?? [];
      let ready = false;
      for (let retry = 0; retry < 24; retry++) {
        await wait(250);
        const pair = await metrics();
        if (pair.every(m => copies(m).length === count && m.nodes?.length === 6 &&
            m.nodes.every(n => n.healthy) && m.nodes.every(n => n.role !== "master" || n.readQps != null))) {
          assert.deepEqual(copies(pair[0]), copies(pair[1]));
          ready = true;
          break;
        }
      }
      assert.ok(ready, "A/B did not converge for " + group);
      const before = await metrics();
      for (let i = 0; i < 120; i++) {
        await visit(i % 2);
        await wait(20);
      }
      const after = await metrics();
      const view = await state();
      assert.ok(view.synced && view.instances.A.online && view.instances.B.online);
      assert.equal(copies(view).length, count);
      const nodes = view.nodes.filter(n => n.role === "master").map(n => [n.nodeId, n.readQps]);
      assert.equal(nodes.length, 3);
      assert.ok(nodes.every(([,q]) => Number.isFinite(q)));
      if (group === "C") assert.ok(nodes.every(([,q]) => q > 0), "Missing master traffic");
      const perInstance = after.map((m, i) => {
        assert.equal(m.totals.since, before[i].totals.since);
        const delta = field => m.totals[field] - before[i].totals[field];
        assert.equal(delta("sql") + delta("fallback") + delta("l1Hits"), 0);
        assert.equal(delta("original") + delta("copy"), 60);
        if (route === "roundRobin") assert.equal(delta("copy"), [0,30,40][count]);
        else assert.ok(delta("copy") > 0 && delta("original") > 0);
        return { instance: m.instanceId, original: delta("original"), copy: delta("copy") };
      });
      const row = { group, route, copies: copies(view), perInstance, masterReadQps: Object.fromEntries(nodes),
        checkedRedirects: 120 };
      results.push(row);
      console.log(JSON.stringify(row));
    }
  } finally {
    try {
      if (modified) await switchTo(original.A);
    } finally {
      try {
        if (created) await sql.remove({ id: created.id, uuid, address });
      } finally {
        server.close();
        await Promise.all([cluster.close(), db.destroy()]);
      }
    }
  }
  console.log(JSON.stringify({ runId, address, groups: results.length, restored: true, status: "passed" }));
}

main().catch(error => {
  console.error("T3 HTTP check failed", error.code ?? error.name, error.code === "ERR_ASSERTION" ?
    error.message.slice(0, 180) : error.message.startsWith("HTTP ") ? error.message : "Check the Compose services");
  process.exitCode = 1;
});
