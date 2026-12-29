// Supplemental deterministic load cases, separate from E3's fixed trace.
const test = require("node:test");
const assert = require("node:assert/strict");
const { defaults, buildLinkKey } = require("../../../contracts");
const { createDetector } = require("..");

async function replay(detector, distinct, visits) {
  const d = createDetector({ config: { ...defaults.config, detector } });
  const names = Array.from({ length: distinct }, (_, i) =>
    buildLinkKey(null, "k" + String(i + 1).padStart(6, "0")));
  const perSecond = distinct * visits / 10;
  let entries = 0, exits = 0;
  try {
    for (let sec = 0; sec < 10; sec++) {
      for (let i = 0; i < perSecond; i++) {
        const key = names[(sec * perSecond + i) % distinct];
        d.observe(key, sec * 1000 + Math.floor(i * 1000 / perSecond));
      }
      entries += d.tick((sec + 1) * 1000).filter(x => x.event === "enter").length;
    }
    const hot = d.snapshot().length;
    for (let sec = 11; sec <= 21; sec++) {
      exits += d.tick(sec * 1000).filter(x => x.event === "exit").length;
    }
    assert.equal(entries, exits);
    assert.deepEqual(d.getTopK(), []);
    return hot;
  } finally {
    await d.close();
  }
}

test("CMS capacity at simultaneous promotion and collisions just below the threshold", async t => {
  for (const [keys, visits] of [[250, 100], [300, 100], [1000, 99]]) {
    const exact = await replay("sliding", keys, visits);
    const estimated = await replay("cms", keys, visits);
    t.diagnostic(`${keys} keys x ${visits} visits in 10s: sliding=${exact}, cms=${estimated}`);
    assert.equal(exact, visits >= 100 ? keys : 0);
    if (visits >= 100) assert.equal(estimated, Math.min(keys, defaults.detector.cms.candidates));
    else assert.ok(estimated > 0, "near-threshold collisions should be visible for these fixed seeds");
  }
});
