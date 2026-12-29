const { defaults } = require("../../contracts/validation");
const { cms } = defaults.detector;
const hashSeeds = Object.freeze([0x1f2be47c, 0xbd726eb7, 0x5bbaf0ee, 0xf9c17b21]);

// Seeded FNV-1a with a final avalanche to spread similar short codes across
// the low bits of the power-of-two width. Offsets include the row base.
function positions(key, width, depth) {
  const offsets = [];
  for (let row = 0; row < depth; row++) {
    let h = hashSeeds[row];
    for (let i = 0; i < key.length; i++) h = Math.imul(h ^ key.charCodeAt(i), 0x01000193);
    h = Math.imul(h ^ (h >>> 16), 0x85ebca6b);
    h = Math.imul(h ^ (h >>> 13), 0xc2b2ae35);
    offsets.push(row * width + ((h ^ (h >>> 16)) >>> 0) % width);
  }
  return offsets;
}

function createSketch(size, { width, depth } = cms) {
  const cells = width * depth;
  const buckets = Array.from({ length: size }, () => new Uint32Array(cells));
  const totals = new Float64Array(cells);
  return {
    add(state, slot) {
      state.offsets ??= positions(state.key, width, depth);
      const bucket = buckets[slot];
      for (const i of state.offsets) {
        // Saturate instead of wrapping a counter to zero.
        if (bucket[i] < 0xffffffff) {
          bucket[i]++;
          totals[i]++;
        }
      }
    },
    read(state, exclude) {
      const bucket = buckets[exclude];
      let min = Infinity;
      // Take the minimum *after* removing the excluded bucket from each row.
      for (const i of state.offsets) min = Math.min(min, totals[i] - bucket[i]);
      return min;
    },
    expire(slot) {
      const bucket = buckets[slot];
      for (let i = 0; i < cells; i++) totals[i] -= bucket[i];
      bucket.fill(0);
    }
  };
}

// The candidate budget limits names, not observations. Evicted hot keys stay
// in the controller's states map until their own change/exit has been emitted.
function createCandidates(states, sketch, span) {
  const pool = new Set();
  let floor = 0, closing;
  return {
    nextBucket(beforeTick) {
      floor = 0;
      // A request may arrive before the timer. Keep the previous candidate
      // names just until that tick, independent of admission in the new second.
      closing = beforeTick ? new Map(Array.from(pool, s => [s.key, s])) : null;
    },
    pending(key) { return closing?.get(key); },
    settle() {
      if (!closing) return;
      for (const [key, state] of closing) if (!states.has(key)) states.set(key, state);
      closing = null;
    },
    offer(state, epoch, oldest) {
      if (pool.has(state)) return true;
      if (pool.size === cms.candidates) {
        // Within a bucket all estimates are monotone. Skip a full scan when
        // a cold key cannot possibly beat the last observed minimum.
        if (state.count <= floor) return false;
        let victim;
        floor = Infinity;
        for (const other of pool) {
          const freq = other.last <= epoch - span ? 0 : sketch.read(other, oldest);
          if (freq < floor) {
            floor = freq;
            victim = other;
          }
        }
        if (state.count <= floor) return false;
        pool.delete(victim);
        if (!victim.level) states.delete(victim.key);
      }
      pool.add(state);
      return true;
    },
    has(state) { return pool.has(state); },
    remove(state) { pool.delete(state); }
  };
}

module.exports = { createSketch, createCandidates, positions, hashSeeds };
