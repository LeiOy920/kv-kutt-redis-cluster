const { buildCopyKey, parseLinkKey, defaults, createKvError } = require("../../contracts");
const { maxTtlMs, versionGuardMs, refillDeadlineMs } = defaults.cluster;
const { saltAttempts } = defaults.router;
const discardDelaysMs = [250, 500, 1000];

function createPlacement({ cluster, clock, publish }) {
  const states = new Map();
  let closing = false;
  let nextSweep = 0;

  function getState(key) {
    parseLinkKey(key);
    const now = clock.now();
    if (now >= nextSweep) {
      for (const [id, state] of states) {
        if (!state.tail && !state.copies.length && !state.failed.size && state.keepUntil <= now) {
          for (const record of state.physical.values()) clearTimeout(record.timer);
          states.delete(id);
        }
      }
      nextSweep = now + defaults.controller.tickMs;
    }
    if (!states.has(key)) {
      states.set(key, { copies: [], physical: new Map(), failed: new Set(),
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

  async function discard(state, physical, record) {
    const epoch = state.epoch;
    clearTimeout(record.timer);
    record.timer = null;
    try {
      // Even after a successful discard, a timed-out write can arrive later.
      // Keep the address for invalidateReplicas to advance its version floor.
      await cluster.discardCopy(physical, record.version);
      record.retired = true;
    } catch (error) {
      if (error.code !== "TIMEOUT" && error.code !== "UNAVAILABLE") throw error;
      if (closing || epoch !== state.epoch) return;
      if (record.retries >= discardDelaysMs.length) {
        record.retired = true; // Stop discarding. Expiry and commit invalidation still apply.
        return;
      }
      const delay = discardDelaysMs[record.retries++];
      const timer = setTimeout(() => {
        if (closing || record.timer !== timer) return;
        serial(state, async () => {
          // A new write can reuse both the physical key and the business version.
          if (closing || state.epoch !== epoch || record.timer !== timer ||
              state.physical.get(physical) !== record) return;
          await discard(state, physical, record);
        });
      }, delay);
      record.timer = timer;
      timer.unref?.();
    }
  }

  async function retire(state, copies) {
    if (!cluster.discardCopy) return;
    for (const [physical, record] of state.physical) {
      if (record.retired || state.failed.has(physical) || copies.some(c => c.key === physical)) continue;
      await discard(state, physical, record);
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
      let until = Math.min(entry.expiresAt ?? Infinity, start + maxTtlMs);
      let checkedTtl = false;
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
          if (!checkedTtl && cluster.remainingTtlMs) {
            // Count the lookup round trip against the lifetime of both copies.
            const requestedAt = clock.now();
            const remaining = await cluster.remainingTtlMs(key);
            if (cancelled()) return empty;
            until = Math.min(until, requestedAt + remaining);
            checkedTtl = true;
          }
          const now = clock.now();
          // The adapter samples Date.now() again when converting a relative TTL
          // to a deadline. Reserve one clock tick for that handoff on wall time.
          const ttl = until - now - (clock === Date ? 1 : 0);
          if (ttl <= 0 || now - start > refillDeadlineMs) break;
          // The same-key queue holds invalidation until this write settles.
          let accepted;
          try {
            accepted = await cluster.writeIfFresh(physical, entry, ttl);
          } catch (error) {
            if (error.code !== "TIMEOUT" && error.code !== "UNAVAILABLE") throw error;
          }
          if (accepted === false) continue;
          // An unknown outcome must be fenced too, but cannot be routed.
          clearTimeout(state.physical.get(physical)?.timer);
          state.physical.set(physical, { version: entry.version, retired: false, retries: 0, timer: null });
          state.keepUntil = Math.max(state.keepUntil, clock.now() + maxTtlMs + refillDeadlineMs);
          if (!accepted) continue;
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
      for (const [physical, record] of state.physical) {
        clearTimeout(record.timer);
        record.timer = null;
        try {
          // A duplicate or out-of-order notification may leave a newer value
          // intact. Keep its address for the next commit while B can still read it.
          const floor = state.floor;
          const deleted = await cluster.invalidate(physical, floor);
          // An empty key may accept an older floor while a timed-out write is pending.
          if (deleted !== false && floor > record.version) {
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
    closing = true;
    for (const state of states.values()) {
      for (const record of state.physical.values()) clearTimeout(record.timer);
    }
    await Promise.allSettled([...states.values()].map(state => state.tail));
    states.clear();
  }

  return { reconcile, invalidateReplicas, drain };
}

module.exports = { createPlacement };
