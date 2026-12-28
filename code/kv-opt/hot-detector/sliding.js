// The ring holds the last complete window plus the open bucket. Both windows
// are available even if the first request of a second beats the timer callback.
function createSliding(size, states) {
  const buckets = Array.from({ length: size }, () => new Map());
  return {
    add(state, slot) {
      const bucket = buckets[slot];
      bucket.set(state, (bucket.get(state) ?? 0) + 1);
      state.total++;
    },
    read(state, exclude) {
      return state.total - (buckets[exclude].get(state) ?? 0);
    },
    expire(slot) {
      const bucket = buckets[slot];
      for (const [state, count] of bucket) {
        state.total -= count;
        if (!state.total && !state.level) states.delete(state.key);
      }
      bucket.clear();
    }
  };
}

module.exports = { createSliding };
