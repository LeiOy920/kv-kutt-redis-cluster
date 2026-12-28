const { defaults, createKvError } = require("../../contracts/validation");
const { createFixed } = require("./fixed");
const { createSliding } = require("./sliding");
const { createSketch, createCandidates } = require("./cms");
const { windowMs, bucketMs, topK, promote, demote, consecutive } = defaults.detector;

function detection(state, event = null, count = state.count) {
  const { key, level } = state;
  return { key, count, rate: count * 1000 / windowMs, level, isHot: level > 0, event };
}

function decide(state) {
  const rate = state.count * 1000 / windowMs;
  state.low = rate < demote[0] ? state.low + 1 : 0;
  state.medium = rate < demote[1] ? state.medium + 1 : 0;
  const prev = state.level;
  if (rate >= promote[1]) state.level = 2;
  else if (state.low >= consecutive) state.level = 0;
  else if (prev === 2 && state.medium >= consecutive) state.level = 1;
  else if (rate >= promote[0]) state.level = Math.max(1, prev);
  if (state.level === prev) return null;
  return prev === 0 ? "enter" : state.level === 0 ? "exit" : "change";
}

function compare(a, b) {
  return b.count - a.count || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0);
}

function createDetector({ config = defaults.config, deps = {} } = {}) {
  const clock = deps.clock ?? Date;
  const mode = config.detector;
  if (!["off", "fixed", "sliding", "cms"].includes(mode)) {
    throw createKvError("INVALID", "Unknown detector");
  }
  const interval = mode === "fixed" ? windowMs : bucketMs;
  const span = windowMs / interval;
  const size = span + 1;
  const states = new Map();
  let counters, candidates;
  if (mode === "fixed") counters = createFixed(states);
  if (mode === "sliding") counters = createSliding(size, states);
  if (mode === "cms") {
    counters = createSketch(size);
    candidates = createCandidates(states, counters, span);
  }
  let epoch = -1, lastTick = -1;

  function bucketAt(now) {
    if (!Number.isSafeInteger(now) || now < 0) throw createKvError("INVALID", "Invalid detector time");
    return Math.floor(now / interval);
  }

  function advance(next, beforeTick = false) {
    if (next <= epoch) return;
    // Retire each slot at most once even across a very large clock jump.
    if (epoch >= 0) {
      for (let i = Math.max(epoch + 1, next - span); i <= next; i++) counters.expire(i % size);
    }
    epoch = next;
    candidates?.nextBucket(beforeTick);
  }

  function observe(key, now = clock.now()) {
    const next = bucketAt(now);
    if (!counters || next < epoch) return detection(states.get(key) ?? { key, count: 0, level: 0 });
    advance(next, true);
    const known = states.get(key);
    const state = known ?? candidates?.pending(key) ?? {
      key, count: 0, level: 0, low: 0, medium: 0, total: 0, last: -1, previous: -1
    };
    if (state.last !== epoch) {
      state.previous = state.last;
      state.last = epoch;
    }
    const oldest = (epoch + 1) % size;
    counters.add(state, epoch % size);
    const count = counters.read(state, oldest);
    // For fixed windows only tick publishes counts to the ranking and snapshot.
    // The caller of observe still gets the live count and last confirmed level.
    if (mode !== "fixed") state.count = count;
    if (candidates) {
      if (candidates.offer(state, epoch, oldest) && !known) states.set(key, state);
    } else if (!known) states.set(key, state);
    return detection(state, null, count);
  }

  function tick(now = clock.now()) {
    const next = bucketAt(now);
    if (!counters || next <= 0 || next <= lastTick || next < epoch) return [];
    advance(next);
    lastTick = next;
    candidates?.settle();
    const changes = [];
    for (const state of states.values()) {
      // A collision alone must not keep a silent CMS candidate alive.
      const seen = state.last === epoch ? state.previous : state.last;
      state.count = seen >= Math.max(0, epoch - span) ? counters.read(state, epoch % size) : 0;
      const event = decide(state);
      if (event) changes.push(detection(state, event));
      if (!state.level && ((!state.count && state.last < epoch) || (candidates && !candidates.has(state)))) {
        states.delete(state.key);
        candidates?.remove(state);
      }
    }
    return changes;
  }

  function isRanked(state) {
    // A new key is invisible until settlement. A quiet hot key stays until exit.
    return mode !== "fixed" || state.count > 0 || state.level > 0;
  }

  function getTopK(n = topK) {
    if (!(n > 0)) return [];
    if (n > topK) {
      return [...states.values()].filter(isRanked).sort(compare).slice(0, n).map(state => detection(state));
    }
    // Keep the dashboard's small top K without sorting all the cold keys.
    const best = [];
    for (const state of states.values()) {
      if (!isRanked(state)) continue;
      if (best.length === n && compare(state, best[n - 1]) >= 0) continue;
      best.push(state);
      best.sort(compare);
      if (best.length > n) best.pop();
    }
    return best.map(state => detection(state));
  }

  function snapshot() {
    const hot = [];
    for (const state of states.values()) if (state.level) hot.push(detection(state));
    return hot.sort(compare);
  }

  async function close() {
    states.clear();
    candidates = null;
    counters = null;
  }
  return { observe, tick, getTopK, snapshot, close };
}

module.exports = { createDetector };
