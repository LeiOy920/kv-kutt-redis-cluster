const { buildCopyKey, parseLinkKey, defaults, createKvError } = require("../../contracts");
const { maxTtlMs, versionGuardMs, refillDeadlineMs } = defaults.cluster;
const { saltAttempts } = defaults.router;

function createPlacement({ cluster, clock, publish }) {
  const states = new Map();
  let nextSweep = 0;

  function getState(key) {
    parseLinkKey(key);
    const now = clock.now();
    if (now >= nextSweep) {
      for (const [id, state] of states) {
        if (!state.tail && !state.copies.length && !state.failed.size && state.keepUntil <= now) {
          states.delete(id);
        }
      }
      nextSweep = now + defaults.controller.tickMs;
    }
    if (!states.has(key)) {
      states.set(key, { copies: [], physical: new Set(), failed: new Set(),
        floor: -1, epoch: 0, keepUntil: 0, tail: null });
    }
    return states.get(key);
  }

  function serial(state, task) {
    const result = (state.tail ?? Promise.resolve()).then(task, task);
    state.tail = result;
    const release = () => { if (state.tail === result) state.tail = null; };
    result.then(release, release);
    return result;
  }

  async function locate(key, index, used) {
    for (let salt = 0; salt < saltAttempts; salt++) {
      const physical = buildCopyKey(index, salt, key);
      const { nodeId } = await cluster.getSlotOwner(physical);
      if (nodeId && !used.has(nodeId)) return { key: physical, nodeId };
    }
  }

  async function retire(state, copies) {
    // A cool-down is not a SQL commit. Never advance the business version here.
    // Without discardCopy retain the keys for late invalidation until Redis expiry.
    if (!cluster.discardCopy) return;
    for (const physical of state.physical) {
      if (copies.some(c => c.key === physical) || state.failed.has(physical)) continue;
      await cluster.discardCopy(physical);
      state.physical.delete(physical);
    }
  }

  async function adjust(key, level, state, epoch) {
    const empty = { key, level: 0, copies: [] };
    const cancelled = () => epoch !== state.epoch;
    if (cancelled()) return empty;
    const start = clock.now();
    const entry = level ? await cluster.read(key) : null;
    const copies = [];
    if (entry && entry.key === key && entry.version >= state.floor &&
        !entry.link.banned && !entry.link.password && !cancelled()) {
      const until = Math.min(entry.expiresAt ?? Infinity, start + maxTtlMs);
      const used = new Set([(await cluster.getSlotOwner(key)).nodeId]);
      let wrote = false;
      for (let index = 1; index <= level && !cancelled(); index++) {
        const copy = await locate(key, index, used);
        if (!copy || cancelled()) continue;
        const physical = copy.key;
        if (state.failed.has(physical)) continue;
        let previous;
        if (state.copies.some(c => c.key === physical)) {
          try {
            previous = await cluster.read(physical);
          } catch (error) {
            if (error.code === "TIMEOUT" || error.code === "UNAVAILABLE") continue;
            throw error;
          }
        }
        if (cancelled()) return empty;
        if (!previous || previous.version !== entry.version) {
          const ttl = Math.min(until - clock.now(), cluster.remainingTtlMs?.(key) ?? maxTtlMs);
          if (ttl <= 0 || clock.now() - start > refillDeadlineMs) break;
          // Include an in-flight or timed-out write in the following invalidation.
          const tracked = state.physical.has(physical);
          state.physical.add(physical);
          state.keepUntil = Math.max(state.keepUntil, clock.now() + maxTtlMs + refillDeadlineMs);
          try {
            if (!await cluster.writeIfFresh(physical, entry, ttl)) {
              if (!tracked) state.physical.delete(physical);
              continue;
            }
          } catch (error) {
            if (error.code === "TIMEOUT" || error.code === "UNAVAILABLE") continue;
            throw error;
          }
          wrote = true;
        }
        copies.push(copy);
        used.add(copy.nodeId);
      }
      if (cancelled()) return empty;
      // Even a commit whose notification is still in transit can change the source.
      if ((wrote && (await cluster.read(key))?.version !== entry.version) ||
          clock.now() >= until || clock.now() - start > refillDeadlineMs) copies.length = 0;
    }
    if (cancelled()) return empty;
    state.copies = copies;
    publish(key, copies);
    await retire(state, copies);
    return cancelled() ? empty : { key, level: copies.length, copies: structuredClone(copies) };
  }

  function reconcile(key, level) {
    if (![0, 1, 2].includes(level)) throw createKvError("INVALID", "Invalid replica level");
    const state = getState(key);
    const epoch = state.epoch;
    return serial(state, () => adjust(key, level, state, epoch));
  }

  function invalidateReplicas(key, version) {
    if (!Number.isSafeInteger(version) || version < 0) throw createKvError("INVALID", "Invalid version");
    const state = getState(key);
    // Fence the producer immediately. Only the physical I/O waits for its turn.
    state.epoch++;
    state.floor = Math.max(state.floor, version);
    state.keepUntil = clock.now() + versionGuardMs;
    state.copies = [];
    publish(key, []);
    return serial(state, async () => {
      let removed = 0;
      for (const physical of state.physical) {
        try {
          // A duplicate or out-of-order notification may leave a newer value
          // intact. Keep its address for the next commit while B can still read it.
          const deleted = await cluster.invalidate(physical, state.floor);
          if (deleted !== false) {
            state.physical.delete(physical);
            removed++;
          }
          state.failed.delete(physical);
        } catch {
          state.failed.add(physical);
        }
      }
      return { removed, failedKeys: [...state.failed] };
    });
  }

  async function drain() {
    await Promise.allSettled([...states.values()].map(state => state.tail));
    states.clear();
  }

  return { reconcile, invalidateReplicas, drain };
}

module.exports = { createPlacement };
