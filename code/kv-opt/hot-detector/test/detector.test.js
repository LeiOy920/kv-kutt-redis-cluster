const test = require("node:test");
const assert = require("node:assert/strict");
const { buildLinkKey, createFakeClock, defaults } = require("../../../contracts");
const timeline = require("../../../contracts/fixtures/hot-timeline.json");
const { createDetector } = require("..");
const { createSketch, positions } = require("../cms");

const { key } = timeline;
const make = (detector, clock) => createDetector({ config: { ...defaults.config, detector }, deps: { clock } });
function hits(detector, count, now, name = key) {
  let result;
  for (let i = 0; i < count; i++) result = detector.observe(name, now);
  return result;
}

test("default off is stateless and close is idempotent", async () => {
  const d = createDetector();
  assert.deepEqual(d.observe(key, 0), { key, count: 0, rate: 0, level: 0, isHot: false, event: null });
  assert.deepEqual(d.tick(1000), []);
  assert.deepEqual(d.getTopK(), []);
  await d.close();
  await d.close();
});

test("invalid detector and invalid timestamps cannot corrupt the window", () => {
  assert.throws(() => make("unknown"), { code: "INVALID" });
  const d = make("sliding");
  for (const now of [-1, NaN, Infinity, "1000"]) {
    assert.throws(() => d.observe(key, now), { code: "INVALID" });
    assert.throws(() => d.tick(now), { code: "INVALID" });
  }
  assert.equal(d.observe(key, 0).count, 1);
});

test("fixed matches the shared timeline, including an empty window and a direct 2 to 0 exit", () => {
  const clock = createFakeClock();
  const d = make(timeline.detector, clock);
  let previous = 0;
  for (const { at, ...step } of timeline.steps) {
    clock.set(at - 1);
    for (let i = 1; i <= step.count; i++) {
      const seen = d.observe(key);
      assert.equal(seen.count, i);
      assert.equal(seen.level, previous);
      assert.equal(seen.event, null);
    }
    assert.deepEqual(d.tick(), []);
    const item = { key, ...step, isHot: step.level > 0 };
    assert.deepEqual(d.tick(at), step.event ? [item] : []);
    assert.deepEqual(d.tick(at), []);
    assert.deepEqual(d.snapshot(), step.level ? [{ ...item, event: null }] : []);
    previous = step.level;
  }
});

test("fixed ranks the last settled window while observe counts the open one", () => {
  const d = make("fixed");
  const X = buildLinkKey(null, "X"), Y = buildLinkKey(null, "Y");
  const ranks = n => d.getTopK(n).map(({ key, rate, level }) => [key, rate, level]);
  hits(d, 400, 9000, X);
  assert.deepEqual(d.getTopK(), []);
  d.tick(10000);
  assert.equal(hits(d, 40, 10500, Y).rate, 4);
  assert.deepEqual(d.tick(11000), []);
  assert.deepEqual(ranks(), [[X, 40, 2]]);
  assert.deepEqual(d.observe(X, 11001), {
    key: X, count: 1, rate: 0.1, level: 2, isHot: true, event: null
  });
  assert.deepEqual(ranks(100), [[X, 40, 2]]);
  assert.deepEqual(d.snapshot(), d.getTopK());
  assert.equal(d.snapshot()[0].count, 400);
  d.tick(20000);
  assert.deepEqual(ranks(), [[Y, 4, 0], [X, 0.1, 2]]);
  assert.deepEqual(d.snapshot().map(item => [item.key, item.rate]), [[X, 0.1]]);
  assert.deepEqual(d.tick(30000).map(item => [item.key, item.event]), [[X, "exit"]]);
  assert.deepEqual(d.getTopK(), []);
});

test("fixed keeps a settled cold key and a silent hot key until the next publication", () => {
  const d = make("fixed");
  hits(d, 120, 100, "hot");
  hits(d, 50, 200, "cold");
  d.tick(10000);
  const previous = d.getTopK();
  hits(d, 310, 15000, "next");
  // The first request of the third window can beat the second timer.
  hits(d, 400, 20000, "future");
  assert.deepEqual(d.getTopK(), previous);
  assert.deepEqual(d.snapshot(), [previous[0]]);
  d.tick(20007);
  assert.deepEqual(d.getTopK().map(x => [x.key, x.count]), [["next", 310], ["hot", 0]]);
  assert.deepEqual(d.snapshot(), d.getTopK());
  assert.deepEqual(d.tick(29999), []);
  assert.deepEqual(d.getTopK(1).map(x => x.key), ["next"]);
  d.tick(30000);
  assert.deepEqual(d.snapshot().map(x => [x.key, x.rate]), [["future", 40], ["next", 0]]);
});

for (const mode of ["fixed", "sliding", "cms"]) {
  test(mode + " uses inclusive promotions, strict demotions and resets interrupted streaks", () => {
    const d = make(mode);
    let at = 0;
    for (const [count, level, event] of [
      [99, 0], [100, 1, "enter"], [299, 1], [300, 2, "change"],
      [239, 2], [240, 2], [239, 2], [239, 1, "change"],
      [79, 1], [80, 1], [79, 1], [79, 0, "exit"]
    ]) {
      at += 10000;
      hits(d, count, at - 1);
      const expected = { key, count, rate: count / 10, level, isHot: level > 0, event: event ?? null };
      assert.deepEqual(d.tick(at), event ? [expected] : []);
      assert.deepEqual(d.tick(at), []);
      assert.deepEqual(d.getTopK(1), [{ ...expected, event: null }]);
    }
  });

  test(mode + " splits adjacent windows even if a request beats the boundary tick", () => {
    const d = make(mode);
    hits(d, 99, 0);
    assert.equal(d.observe(key, 10000).count, 1);
    assert.deepEqual(d.tick(10000), []);
    assert.equal(d.getTopK()[0].count, 99);
    hits(d, 99, 10001);
    assert.equal(d.tick(mode === "fixed" ? 20000 : 11000)[0].count, 100);
  });

  test(mode + " skips missed decisions, rejects time reversal and eventually clears silence", async () => {
    const d = make(mode);
    const step = mode === "fixed" ? 10000 : 1000;
    hits(d, 300, 0);
    assert.equal(d.tick(step)[0].level, 2);
    const jump = 1800000000000;
    assert.deepEqual(d.tick(jump), []);
    assert.equal(d.snapshot()[0].count, 0);
    hits(d, 300, 1);
    assert.deepEqual(d.tick(step * 2), []);
    assert.deepEqual(d.tick(jump + step - 1), []);
    assert.deepEqual(d.tick(jump + step).map(x => x.event), ["exit"]);
    assert.deepEqual(d.tick(jump + 2 * step), []);
    assert.deepEqual(d.getTopK(), []);
    hits(d, 100, jump + 2 * step);
    assert.equal(d.tick(jump + 3 * step)[0].event, "enter");
    await d.close();
    assert.deepEqual(d.snapshot(), []);
    assert.deepEqual(d.getTopK(), []);
  });

  test(mode + " keeps all hot keys independently of top K and returns detached values", () => {
    const d = make(mode);
    const keys = Array.from({ length: 13 }, (_, i) => buildLinkKey(null, "a" + i)).sort();
    for (const name of keys.slice().reverse()) hits(d, 100, 0, name);
    hits(d, 125, 5, keys[12]);
    d.observe("cold", 5);
    d.tick(10000);
    const expected = [keys[12], ...keys.slice(0, 12)];
    assert.deepEqual(d.getTopK().map(x => x.key), expected.slice(0, 10));
    assert.deepEqual(d.getTopK(0), []);
    assert.equal(d.getTopK(100).at(-1).key, "cold");
    assert.deepEqual(d.snapshot().map(x => x.key), expected);
    d.snapshot()[0].level = 0;
    d.getTopK(2)[0].count = 0;
    assert.equal(d.snapshot()[0].count, 225);
    assert.equal(d.snapshot()[0].level, 1);
  });
}

for (const mode of ["sliding", "cms"]) {
  test(mode + " keeps the left edge and expires it one second later without more hits", () => {
    const d = make(mode);
    hits(d, 100, 999);
    assert.equal(d.tick(1000)[0].event, "enter");
    assert.deepEqual(d.tick(10000), []);
    assert.equal(d.snapshot()[0].count, 100);
    assert.deepEqual(d.tick(11000), []);
    assert.equal(d.snapshot()[0].count, 0);
    assert.equal(d.tick(12000)[0].event, "exit");
  });
}

test("CMS minimum rejects a one-row collision, including across an expiry", () => {
  const { width, depth } = defaults.detector.cms;
  const columns = positions(key, width, depth);
  let other;
  for (let i = 0; i < 50000; i++) {
    const name = buildLinkKey(null, "collision" + i);
    const matches = positions(name, width, depth).filter((x, j) => x === columns[j]);
    if (matches.length === 1) { other = name; break; }
  }
  assert.ok(other);
  const d = make("cms");
  hits(d, 500, 100);
  assert.equal(hits(d, 5, 1000, other).count, 5);
  assert.deepEqual(d.tick(2000).map(x => x.key), [key]);
  d.tick(11000);
  assert.equal(d.getTopK()[0].count, 5);
  assert.equal(d.snapshot()[0].count, 0);
});

test("CMS really shares counters on full collisions and subtracts only expired contributions", () => {
  const sketch = createSketch(3, { width: 1, depth: 4 });
  const a = { key: "a" }, b = { key: "b" };
  sketch.add(a, 0);
  sketch.add(a, 0);
  sketch.add(b, 1);
  assert.equal(sketch.read(b, 2), 3);
  assert.equal(sketch.read(a, 1), 2);
  sketch.expire(0);
  assert.equal(sketch.read(b, 2), 1);
});

test("CMS sums a row across time before taking the minimum, even if the clean row changes", () => {
  const sketch = createSketch(3, { width: 2, depth: 2 });
  const offsets = positions(key, 2, 2);
  const query = { key, offsets };
  // The first bucket shares only row 0. The next one shares only row 1.
  sketch.add({ offsets: [offsets[0], offsets[1] ^ 1] }, 0);
  sketch.add({ offsets: [offsets[0] ^ 1, offsets[1]] }, 1);
  assert.equal(sketch.read(query, 0), 0);
  assert.equal(sketch.read(query, 1), 0);
  assert.equal(sketch.read(query, 2), 1);
  sketch.expire(0);
  assert.equal(sketch.read(query, 2), 0);
});

test("CMS admission in a new second does not erase the previous second's pending decisions", () => {
  const d = make("cms");
  const names = Array.from({ length: defaults.detector.cms.candidates }, (_, i) => "k" + i);
  for (const name of names) hits(d, 100, 9500, name);
  hits(d, 101, 10000, "next");
  assert.equal(d.getTopK(1000).length, names.length);
  assert.deepEqual(d.snapshot(), []);
  const changes = d.tick(10050);
  assert.deepEqual(new Set(changes.map(item => item.key)), new Set(names));
  assert.ok(changes.every(item => item.level === 1 && item.event === "enter"));
  assert.deepEqual(d.tick(10099), []);
  assert.deepEqual(d.tick(11000).map(item => item.key), ["next"]);
  assert.equal(d.snapshot().length, names.length + 1);
  d.tick(20000);
  assert.equal(d.tick(21000).length, names.length);
  assert.equal(d.tick(22000)[0].key, "next");
  assert.deepEqual(d.snapshot(), []);
});

test("CMS caps candidates and admits a late hot key in a long tail", () => {
  const d = make("cms");
  hits(d, 110, 1);
  d.tick(1000);
  for (let i = 0; i < 10000; i++) d.observe("cold" + i, 1100);
  const late = buildLinkKey(null, "late");
  hits(d, 310, 1200, late);
  d.tick(2000);
  assert.equal(d.getTopK(10000).length, defaults.detector.cms.candidates);
  assert.deepEqual(d.snapshot().map(x => x.key), [late, key]);
  d.tick(12000);
  assert.equal(d.tick(13000).filter(x => x.event === "exit").length, 2);
  assert.deepEqual(d.getTopK(), []);
});

test("CMS keeps the lifecycle of a displaced hot key outside its 256 candidates", () => {
  const d = make("cms");
  hits(d, 100, 0);
  assert.equal(d.tick(1000)[0].event, "enter");
  for (let i = 0; i < defaults.detector.cms.candidates; i++) {
    hits(d, 301, 1100, buildLinkKey(null, "heavy" + i));
  }
  assert.equal(d.tick(2000).filter(x => x.event === "enter").length, 256);
  assert.equal(d.snapshot().length, 257);
  assert.ok(!d.getTopK(256).some(x => x.key === key));
  assert.deepEqual(d.tick(11000), []);
  assert.deepEqual(d.tick(12000).map(x => [x.key, x.event]), [[key, "exit"]]);
  assert.equal(d.tick(13000).length, 256);
  assert.deepEqual(d.snapshot(), []);
});

test("sliding 12 requests per second with a fake clock enters once and leaves once", () => {
  const clock = createFakeClock(0);
  const d = make("sliding", clock);
  const events = [];
  for (let second = 0; second <= 22; second++) {
    clock.set(second * 1000);
    for (const item of d.tick()) events.push([second, item.event]);
    if (second === 10) {
      assert.deepEqual(d.snapshot(), [{ key, count: 120, rate: 12, level: 1, isHot: true, event: null }]);
    }
    if (second < 10) hits(d, 12);
  }
  assert.deepEqual(events, [[9, "enter"], [15, "exit"]]);
});

test("exact counters agree with a direct recount through repeated rotations and timer jitter", () => {
  const fixed = make("fixed"), sliding = make("sliding");
  const names = Array.from({ length: 32 }, (_, i) => buildLinkKey(i % 2, "t" + i));
  const history = [];
  for (let sec = 0; sec < 140; sec++) {
    const now = sec * 1000;
    // Sometimes traffic from the next second arrives before the timer.
    const boundary = sec % 3 === 0 ? names[sec % names.length] : null;
    if (boundary) {
      fixed.observe(boundary, now);
      sliding.observe(boundary, now);
    }
    for (const d of [sliding, fixed]) {
      d.tick(now + 57);
      if (!sec || (d === fixed && sec % 10)) continue;
      const actual = new Map(d.getTopK(names.length).map(item => [item.key, item.count]));
      for (const name of names) {
        assert.equal(actual.get(name) ?? 0, history.filter(hit => hit === name).length,
          "window ending at " + now + " for " + name);
      }
    }
    if (sec >= 10) history.splice(0, 64);
    if (boundary) history.push(boundary);
    for (let i = boundary ? 1 : 0; i < 64; i++) {
      const name = names[(i * i + 13 * sec + (sec % 5) * i) % names.length];
      fixed.observe(name, now + 60 + i);
      sliding.observe(name, now + 60 + i);
      history.push(name);
    }
  }
});
