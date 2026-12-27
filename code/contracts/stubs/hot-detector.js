const { defaults } = require("../validation");

function createDetector({ config = defaults.config, deps = {} } = {}) {
  const clock = deps.clock ?? Date;
  const { windowMs, bucketMs, topK, promote, demote, consecutive } = defaults.detector;
  const fixed = config.detector === "fixed";
  const interval = fixed ? windowMs : bucketMs;
  const states = new Map();
  let lastTick = -1;

  function item(key, state, event = null) {
    const { count, level } = state;
    return { key, count, rate: count * 1000 / windowMs, level, isHot: level > 0, event };
  }
  function sorted() {
    return Array.from(states, ([key, state]) => item(key, state))
      .sort((a, b) => b.rate - a.rate || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  }
  return {
    observe(key, now = clock.now()) {
      if (config.detector === "off") return item(key, { count: 0, level: 0 });
      // Exact counters stand in for CMS in this deterministic test double.
      const state = states.get(key) ?? { buckets: new Map(), count: 0, level: 0, low: 0, medium: 0 };
      const bucket = Math.floor(now / bucketMs) * bucketMs;
      state.buckets.set(bucket, (state.buckets.get(bucket) ?? 0) + 1);
      // tick retains its settled count for snapshots, but observe reports the live window.
      state.count = 0;
      for (const count of state.buckets.values()) state.count += count;
      states.set(key, state);
      return item(key, state);
    },
    tick(now = clock.now()) {
      const at = Math.floor(now / interval) * interval;
      if (at <= lastTick || at === 0) return [];
      lastTick = at;
      const changes = [];
      for (const [key, state] of states) {
        state.count = 0;
        for (const [bucket, count] of state.buckets) {
          if (bucket >= at) continue;
          if (bucket >= at - windowMs) state.count += count;
          if (fixed || bucket <= at - windowMs) state.buckets.delete(bucket);
        }
        const previous = state.level;
        const rate = state.count * 1000 / windowMs;
        state.low = rate < demote[0] ? state.low + 1 : 0;
        state.medium = rate < demote[1] ? state.medium + 1 : 0;
        if (rate >= promote[1]) state.level = 2;
        else if (state.low >= consecutive) state.level = 0;
        else if (previous === 2 && state.medium >= consecutive) state.level = 1;
        else if (rate >= promote[0]) state.level = Math.max(previous, 1);
        if (state.level !== previous) {
          changes.push(item(key, state, !previous ? "enter" : !state.level ? "exit" : "change"));
        }
        if (!state.level && !state.count && !state.buckets.size) states.delete(key);
      }
      return changes;
    },
    getTopK(n = topK) { return sorted().slice(0, n); },
    snapshot() { return sorted().filter(value => value.isHot); },
    async close() { states.clear(); }
  };
}

module.exports = { createDetector };
