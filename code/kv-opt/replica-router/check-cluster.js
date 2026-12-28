const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { defaults } = require("../../contracts");
const { createRouter } = require(".");

// Same logical keys and slots as E4, isolated Redis storage via T1's bench namespace.
async function checkCluster(cluster, clock = Date) {
  const key = defaults.experiment.e4.fixedKeys[0];
  const entry = {
    key, version: 7, expiresAt: null,
    link: { id: 1, uuid: "t3-check", domain_id: null, address: key.split(":")[2],
      target: "https://example.org/t3-check", banned: false }
  };
  const a = createRouter({ deps: { cluster, clock } });
  const b = createRouter({ deps: { clock } });
  try {
    const owner = await cluster.getSlotOwner(key);
    assert.ok(await cluster.writeIfFresh(key, entry, 60000));
    const nodes = await cluster.collectClusterMetrics();
    assert.equal(nodes.filter(n => n.healthy && n.role === "master").length, 3);
    assert.equal(nodes.filter(n => n.healthy && n.role === "replica").length, 3);
    let previous = [];
    for (const level of [0, 1, 2, 2, 1, 0]) {
      const remaining = await cluster.remainingTtlMs(key);
      const route = await a.reconcile(key, level);
      assert.equal(route.level, level);
      assert.equal(new Set([owner.nodeId, ...route.copies.map(c => c.nodeId)]).size, level + 1);
      for (const copy of route.copies) {
        const ttl = await cluster.remainingTtlMs(copy.key);
        assert.ok(ttl > 0 && ttl <= remaining);
      }
      for (const copy of previous.slice(level)) {
        assert.equal(await cluster.remainingTtlMs(copy.key), 0);
        assert.equal(await cluster.read(copy.key), null);
        assert.equal(await cluster.writeIfFresh(copy.key, { ...entry, version: 6 }, 5000), false);
      }
      previous = route.copies;
    }
    const route = await a.reconcile(key, 2);
    b.setRoutes([route]);
    const reads = { m1: 0, m2: 0, m3: 0 };
    for (let i = 0; i < 60; i++) {
      const router = i % 2 ? b : a;
      const [physical] = router.routeRead(key, "roundRobin");
      const start = performance.now();
      const result = await cluster.read(physical);
      router.recordRead(physical, performance.now() - start, !!result);
      assert.deepEqual(result, entry);
      reads[(await cluster.getSlotOwner(physical)).nodeId]++;
    }
    assert.deepEqual(reads, { m1: 20, m2: 20, m3: 20 });
    // B still knows both addresses. Fence the retired copy as well as the live one.
    assert.equal((await a.reconcile(key, 1)).level, 1);
    assert.equal(await cluster.read(route.copies[1].key), null);
    await cluster.invalidate(key, 8);
    assert.deepEqual(await a.invalidateReplicas(key, 8), { removed: 2, failedKeys: [] });
    for (const copy of route.copies) {
      assert.equal(await cluster.read(copy.key), null);
      assert.equal(await cluster.writeIfFresh(copy.key, entry, 5000), false);
    }
    return { key, owner, copies: route.copies, reads, invalidated: true };
  } finally {
    await Promise.all([a.close(), b.close()]);
  }
}

// Exercise Kutt's actual B.afterCommit -> A.withdraw path. Only the peer
// transport and the deleted SQL row are local stand-ins.
async function checkRestart(cluster, reset) {
  const { createRuntime } = require("../../kutt/server/kv/runtime");
  const address = reset ? "k005001" : "k009001";
  const key = "link:default:" + address;
  const fixture = require("../../contracts/fixtures/entry.json");
  const entry = { ...fixture, key, link: { ...fixture.link, address } };
  const config = { ...defaults.config, replicas: "fixed", fixedKeys: [key], fixedCount: 2 };
  const create = id => createRuntime({
    env: { KV_INSTANCE_ID: id }, config,
    deps: {
      cluster, factories: { createRouter },
      peer: async (op, event) => op === "routes" ? a.routes() : a.withdraw(event),
      readLinkWithVersion: async () => ({ link: null, version: 8 })
    }
  });
  let a = create("A");
  const b = create("B");
  try {
    assert.ok(await cluster.writeIfFresh(key, entry, 60000));
    await a.tick();
    await b.tick();
    const snapshot = b.routes();
    const { copies } = snapshot.items[0];
    assert.equal(copies.length, 2);
    assert.equal((await b.resolve({ address })).target, entry.link.target);
    if (reset) {
      await a.reset();
    } else {
      await a.close();
      a = create("A");
    }
    await b.afterCommit("delete", [{ key, version: 8 }]);
    assert.deepEqual(b.pending(), []);
    assert.equal(await cluster.read(key), null);
    for (const copy of copies) {
      assert.equal(await cluster.read(copy.key), null);
      assert.equal(await cluster.writeIfFresh(copy.key, entry, 1000), false);
      assert.equal(await b.resolve({ address }), null);
    }
    assert.deepEqual(b.routes(), snapshot);
    assert.equal(b.getSnapshot().totals.sql, 2);
    assert.equal(b.getSnapshot().totals.fallback, 2);
    return { key, staleSnapshot: true, rejectedOldWrites: copies.length };
  } finally {
    await Promise.all([a.close(), b.close()]);
  }
}

async function main() {
  if (process.env.KV_EXPERIMENT_MODE !== "1" || !process.env.KV_CLUSTER_NODES) {
    throw Error("Run inside the Compose experiment app-a container");
  }
  const { createCluster } = require("../cluster");
  const bench = { runId: "t3-" + randomUUID(), ttlMs: 60000 };
  const cluster = createCluster({ deps: { bench } });
  try {
    console.log(JSON.stringify({ runId: bench.runId, ...await checkCluster(cluster),
      restart: await checkRestart(cluster, false), reset: await checkRestart(cluster, true)
    }, null, 2));
  } finally {
    await cluster.close();
  }
}

if (require.main === module) main().catch(error => {
  console.error("T3 cluster check failed:", error.code ?? error.message);
  process.exitCode = 1;
});

module.exports = { checkCluster };
