const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createFakeClock, buildCopyKey, defaults } = require("../../../contracts");
const { createRouter } = require("..");

const key = "link:default:abc", other = "link:default:xyz";
function item(key) {
  return { key, copies: [1, 2].map(i => ({ key: buildCopyKey(i, 0, key), nodeId: "m" + i })) };
}
const [one, two] = item(key).copies.map(c => c.key);

test("round robin balances each key independently across identical snapshot refreshes", () => {
  const router = createRouter();
  const picks = [];
  for (let i = 0; i < 6; i++) {
    router.setRoutes([item(key), item(other)]);
    picks.push(router.routeRead(key));
    if (i === 1) assert.deepEqual(router.routeRead(other), [other]);
  }
  const cycle = [[key], [one, key], [two, key]];
  assert.deepEqual(picks, [...cycle, ...cycle]);
  assert.deepEqual(router.routeRead(other), [item(other).copies[0].key, other]);
});

test("random gives each candidate a third of the unit interval", () => {
  let n = 0;
  const router = createRouter({ deps: { random: () => n++ / 300 } });
  router.setRoutes([item(key)]);
  const counts = { [key]: 0, [one]: 0, [two]: 0 };
  for (let i = 0; i < 300; i++) counts[router.routeRead(key, "random")[0]]++;
  assert.deepEqual(Object.values(counts), [100, 100, 100]);
});

test("latency probes all candidates, switches by EMA and rotates probes every 20 reads", () => {
  const router = createRouter({ config: { route: "latency" } });
  router.setRoutes([item(key)]);
  const pick = () => router.routeRead(key)[0];
  assert.deepEqual([pick(), pick(), pick()], [key, one, two]);
  router.recordRead(key, 12, true);
  router.recordRead(one, 5, true);
  router.recordRead(two, 9, true);
  assert.equal(pick(), one);
  router.recordRead(one, 20, true); // 8
  assert.equal(pick(), one);
  router.recordRead(one, 20, true); // 10.4
  assert.equal(pick(), two);
  const probes = [];
  for (let n = 7; n <= 60; n++) {
    if (n % 10 === 0) router.setRoutes([item(key)]);
    const result = pick();
    if (n % 20 === 0) probes.push(result);
    else assert.equal(result, two);
  }
  assert.deepEqual(probes, [key, one, two]);
});

test("3-second cooldown filters physical keys, all failures leave a single primary attempt", () => {
  const clock = createFakeClock();
  const router = createRouter({ deps: { clock, random: () => 0.99 } });
  router.setRoutes([item(key)]);
  router.recordRead(two, 0, false);
  clock.advance(defaults.router.cooldownMs - 1);
  assert.deepEqual(router.routeRead(key, "random"), [one, key]);
  router.recordRead(key, 0, false);
  router.recordRead(one, 0, false);
  assert.deepEqual(router.routeRead(key), [key]);
  clock.advance(1);
  for (const strategy of ["random", "roundRobin", "latency"]) {
    assert.deepEqual(router.routeRead(key, strategy), [two, key]);
  }
});

test("a late success from a concurrent read cannot shorten the failed copy's cooldown", () => {
  const clock = createFakeClock();
  const router = createRouter({ deps: { clock, random: () => 0.99 } });
  router.setRoutes([item(key), item(other)]);
  const pick = k => router.routeRead(k, "random")[0];
  // Both reads were dispatched before either result arrived.
  const first = pick(key), second = pick(key);
  assert.deepEqual([first, second], [two, two]);
  clock.advance(50);
  router.recordRead(first, 50, false);
  const deadline = clock.now() + defaults.router.cooldownMs;
  clock.advance(20);
  router.recordRead(second, 70, true);
  assert.equal(pick(key), one);
  assert.equal(pick(other), item(other).copies[1].key);
  clock.set(deadline - 1);
  assert.equal(pick(key), one);
  clock.advance(1);
  assert.equal(pick(key), two);
});

test("removing and restoring a snapshot preserves the original cooldown deadline", () => {
  const clock = createFakeClock();
  const router = createRouter({ deps: { clock, random: () => 0.99 } });
  router.setRoutes([item(key)]);
  router.recordRead(two, 50, false);
  router.setRoutes([]);
  clock.advance(1000);
  router.setRoutes([item(key)]);
  for (const strategy of ["random", "roundRobin", "latency"]) {
    for (let i = 0; i < 3; i++) assert.notEqual(router.routeRead(key, strategy)[0], two);
  }
  clock.advance(defaults.router.cooldownMs - 1000);
  assert.deepEqual(router.routeRead(key, "random"), [two, key]);
});

test("a second failure reported while the copy is withdrawn starts a fresh cooldown", () => {
  const clock = createFakeClock();
  const router = createRouter({ deps: { clock, random: () => 0.99 } });
  router.setRoutes([item(key)]);
  const first = router.routeRead(key, "random")[0];
  const second = router.routeRead(key, "random")[0];
  router.recordRead(first, 0, false);
  router.setRoutes([{ key, copies: item(key).copies.slice(0, 1) }]);
  clock.advance(500);
  router.recordRead(second, 500, false);
  router.setRoutes([item(key)]);
  clock.advance(defaults.router.cooldownMs - 1);
  assert.deepEqual(router.routeRead(key, "random"), [one, key]);
  clock.advance(1);
  assert.deepEqual(router.routeRead(key, "random"), [two, key]);
});

test("snapshots are isolated and atomic, including malformed cross-link copies and expiry", () => {
  const router = createRouter({ deps: { random: () => 0.99 } });
  const snapshot = item(key);
  router.setRoutes([snapshot]);
  snapshot.copies[1].key = "corrupted";
  assert.throws(() => router.setRoutes([item(other), { key, copies: item(other).copies }]), { code: "INVALID" });
  assert.deepEqual(router.routeRead(key, "random"), [two, key]);
  assert.deepEqual(router.routeRead(other), [other]);
  assert.throws(() => router.routeRead(key, "invalid"), { code: "INVALID" });
  router.setRoutes([]);
  assert.deepEqual(router.routeRead(key), [key]);
});

test("a primary failure after withdrawal survives restoration and a late success", () => {
  const clock = createFakeClock();
  const router = createRouter({ deps: { clock, random: () => 0 } });
  router.setRoutes([item(key)]);
  const [first] = router.routeRead(key, "random");
  const [second] = router.routeRead(key, "random");
  assert.equal(first, key);
  router.setRoutes([]);
  clock.advance(100);
  router.recordRead(first, 100, false);
  assert.deepEqual(router.routeRead(key), [key]);
  clock.advance(500);
  router.setRoutes([item(key)]);
  router.recordRead(second, 600, true);
  clock.advance(defaults.router.cooldownMs - 501);
  for (const strategy of ["random", "roundRobin", "latency"]) {
    assert.notEqual(router.routeRead(key, strategy)[0], key);
  }
  clock.advance(1);
  assert.deepEqual(router.routeRead(key, "random"), [key]);
});
