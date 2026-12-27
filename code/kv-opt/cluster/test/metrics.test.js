const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createFakeClock } = require("../../../contracts");
const { createCluster } = require("..");

function node(host, bytes) {
  return {
    options: { host, port: 6379 }, bytes, calls: 0,
    async ping() { return this.down ? "NO" : "PONG"; },
    async info(section) {
      if (this.down) throw Error("offline");
      if (section === "memory") return "used_memory:" + this.bytes + "\r\nused_memory_rss:5000\r\n";
      assert.equal(section, "commandstats");
      return (this.missingHeader ? "" : "# Commandstats\r\n") +
        "cmdstat_hget:calls=300\r\ncmdstat_info:calls=120\r\n" +
        (this.calls === null ? "" : "cmdstat_hmget:calls=" + this.calls + ",usec=110\r\n");
    }
  };
}

test("slot order, noncontiguous master, paired replicas, missing replica and disconnected master", async () => {
  const pair = (start, end, host, replica) => [start, end, [host, 6379], [replica, 6379]];
  const rows = [pair(5461, 10922, "a", "y"), pair(10923, 16383, "b", "z"),
    pair(100, 5460, "c", "x"), pair(0, 99, "c", "x")];
  const pool = ["a", "b", "c", "x", "y", "z"].map((host, i) => node(host, i + 100));
  const client = { cluster: async () => rows, nodes: () => pool };
  const cluster = createCluster({ deps: { client } });
  let data = await cluster.collectClusterMetrics();
  assert.deepEqual(data.map(item => item.usedBytes), [102, 100, 101, 103, 104, 105]);
  assert.deepEqual(data.map(item => item.masterId), [null, null, null, "m1", "m2", "m3"]);
  assert.ok(data.every(item => item.healthy && item.readQps === null));
  pool[0].down = true;
  rows[1].pop();
  await cluster.refreshSlots();
  data = await cluster.collectClusterMetrics();
  assert.deepEqual(data.filter(item => !item.healthy), [
    { nodeId: "m2", role: "master", masterId: null, healthy: false, readQps: null, usedBytes: null },
    { nodeId: "r3", role: "replica", masterId: "m3", healthy: false, readQps: null, usedBytes: null }
  ]);
  assert.deepEqual(await cluster.getMasterNodes(), [true, false, true].map((healthy, i) => ({
    nodeId: "m" + (i + 1), role: "master", healthy
  })));
  client.cluster = async () => { throw Error("discovery temporarily unavailable"); };
  await assert.rejects(cluster.refreshSlots(), { code: "UNAVAILABLE" });
  assert.equal((await cluster.collectClusterMetrics()).filter(row => row.healthy).length, 4);
  await assert.rejects(cluster.getSlotOwner("k596"), { code: "UNAVAILABLE" });
});

test("idle nodes count from zero before the first HMGET burst", async () => {
  const clock = createFakeClock();
  const r1 = node("replica", 1024);
  const cluster = createCluster({ deps: { client: {}, nodes: { r1 }, clock } });
  async function sample() {
    clock.advance(1000);
    return (await cluster.collectClusterMetrics()).find(row => row.nodeId === "r1").readQps;
  }
  r1.calls = null;
  assert.equal(await sample(), null);
  assert.equal(await sample(), 0);
  r1.calls = 20;
  assert.equal(await sample(), 20);
});

test("per-node HMGET delta uses actual time and resets baseline after gaps, restarts or outages", async () => {
  const clock = createFakeClock();
  const m1 = node("a", 1024);
  const nodes = { m1 };
  const cluster = createCluster({ deps: { client: {}, nodes, clock } });
  async function sample(calls, delta = 1000) {
    nodes.m1.calls = calls;
    clock.advance(delta);
    return (await cluster.collectClusterMetrics())[0].readQps;
  }
  assert.equal(await sample(10), null);
  assert.equal(await sample(10), 0);
  assert.equal(await sample(60, 2500), 20);
  assert.equal(await sample(5), null);
  m1.missingHeader = true;
  assert.equal(await sample(11), null);
  m1.missingHeader = false;
  assert.equal(await sample(12), null);
  assert.equal(await sample(22), 10);
  assert.equal(await sample(23, 0), null);
  m1.down = true;
  assert.equal(await sample(33), null);
  m1.down = false;
  assert.equal(await sample(44), null);
  nodes.m1 = node("replacement", 700);
  assert.equal(await sample(80), null);
});

test("total discovery failure still publishes six unavailable nodes", async () => {
  const client = { async cluster() { throw Error("offline"); } };
  const data = await createCluster({ deps: { client } }).collectClusterMetrics();
  assert.equal(data.length, 6);
  assert.ok(data.every(item => !item.healthy && item.readQps === null && item.usedBytes === null));
});
