const test = require("node:test");
const assert = require("node:assert/strict");
const { createController } = require("../../../kutt/server/kv/controller");
const { defaults, createFakeClock, createCluster, createRouter } = require("../../../contracts");
const entry = require("../../../contracts/fixtures/entry.json");
const { createDetector } = require("..");

test("Kutt A uses max(local levels), B follows, and two fresh quiet snapshots withdraw routes", async t => {
  const clock = createFakeClock(0);
  const config = { ...defaults.config, detector: "sliding", replicas: "adaptive" };
  const cluster = createCluster({ deps: { clock } });
  const events = [], warnings = [];
  t.after(() => cluster.close());
  const sides = {};
  for (const id of ["A", "B"]) {
    const detector = createDetector({ config, deps: { clock } });
    const router = createRouter({ config, deps: { clock, cluster } });
    const runs = { event: item => events.push({ id, ...item }) };
    const controller = createController({ detector, router, config, clock, cluster, runs }, {
      instanceId: id, warn: msg => warnings.push(msg),
      peer: name => name === "hot" ? sides.B.controller.hot() : sides.A.controller.snapshot()
    });
    sides[id] = { controller, visit(n) { for (let i = 0; i < n; i++) detector.observe(entry.key); } };
    t.after(async () => { await detector.close(); await router.close(); });
  }
  const { A, B } = sides;
  async function tick() {
    clock.advance(1000);
    await B.controller.tick();
    await A.controller.tick();
    await B.controller.tick();
    assert.deepEqual(B.controller.snapshot(), A.controller.snapshot());
  }
  await cluster.writeIfFresh(entry.key, entry, 60000);
  await tick();
  A.visit(60);
  B.visit(60);
  await tick();
  assert.deepEqual(A.controller.snapshot().items, []); // 60 + 60 is not a local 100
  A.visit(40);
  B.visit(240);
  await tick();
  assert.equal(A.controller.hot().items[0].level, 1);
  assert.equal(B.controller.hot().items[0].level, 2);
  assert.equal(A.controller.snapshot().items[0].copies.length, 2);
  for (let i = 0; i < 11; i++) await tick();
  assert.deepEqual(A.controller.snapshot().items, []);
  assert.deepEqual(events.filter(x => x.event === "exit").map(x => x.id).sort(), ["A", "B"]);
  assert.deepEqual(warnings, []);
});
