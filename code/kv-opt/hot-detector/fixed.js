// A completed aligned window and a new, open window never share a count.
// Keep both until the timer has had a chance to publish the completed one.
function createFixed(states) {
  const buckets = [new Map(), new Map()];
  return {
    add(state, slot) {
      const bucket = buckets[slot];
      bucket.set(state, (bucket.get(state) ?? 0) + 1);
    },
    read(state, exclude) {
      return buckets[1 - exclude].get(state) ?? 0;
    },
    expire(slot) {
      for (const state of buckets[slot].keys()) {
        if (!state.level && !buckets[1 - slot].has(state)) states.delete(state.key);
      }
      buckets[slot].clear();
    }
  };
}

module.exports = { createFixed };
