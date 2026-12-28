const { createRecovery, candidates } = require("./recovery");
const { parseLinkKey, defaults, createKvError } = require("../../contracts");
const { maxTtlMs, versionGuardMs, refillDeadlineMs } = defaults.cluster;
const discardDelaysMs = [250, 500, 1000];

function createPlacement({ cluster, clock, scope, publish }) {
  const recovery = createRecovery(cluster, clock, scope);
  const states = new Map();
  const pendingUntil = clock.now() + refillDeadlineMs;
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
        floor: -1, recoveredFloor: -1, epoch: 0, keepUntil: 0, tail: null });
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
      retryDiscard(state, physical, record, epoch);
    }
  }

  function retryDiscard(state, physical, record, epoch) {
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

  async function retire(state, copies, unavailable) {
    if (!cluster.discardCopy) return;
    for (const [physical, record] of state.physical) {
      if (record.retired || state.failed.has(physical) || copies.some(c => c.key === physical)) continue;
      // Defer cleanup on an unreachable node without losing the bounded retries.
      if (unavailable.has(physical)) retryDiscard(state, physical, record, state.epoch);
      else await discard(state, physical, record);
    }
  }

  // Reserve usable existing addresses before searching for any replacement.
  // In particular copy 2 can remain the only replica after a downgrade.
  async function retain(state, entry, level, used, unavailable, cancelled) {
    const kept = new Map();
    for (const { key } of state.copies) {
      if (kept.size >= level || cancelled()) break;
      const { nodeId } = await cluster.getSlotOwner(key);
      if (!nodeId || used.has(nodeId) || state.failed.has(key)) continue;
      try {
        if ((await cluster.read(key))?.version !== entry.version) continue;
        kept.set(Number(key.split(":")[1]), { key, nodeId });
        used.add(nodeId);
      } catch (error) {
        if (error.code !== "TIMEOUT" && error.code !== "UNAVAILABLE") throw error;
        used.add(nodeId);
        unavailable.add(key);
      }
    }
    return kept;
  }

  async function adjust(key, level, state, epoch) {
    const empty = { key, level: 0, copies: [] };
    const cancelled = () => epoch !== state.epoch;
    if (cancelled()) return empty;
    const start = clock.now();
    const entry = level ? await cluster.read(key) : null;
    const copies = [];
    const unavailable = new Set();
    if (entry && entry.key === key && entry.version >= state.floor &&
        !entry.link.banned && !entry.link.password && !cancelled()) {
      let until = Math.min(entry.expiresAt ?? Infinity, start + maxTtlMs);
      let checkedTtl = false;
      const used = new Set([(await cluster.getSlotOwner(key)).nodeId]);
      const kept = await retain(state, entry, level, used, unavailable, cancelled);
      let wrote = false;
      for (let index = 1; index <= level && kept.size < level && !cancelled(); index++) {
        if (kept.has(index)) continue;
        const { value: copy } = await candidates(cluster, key, index, used).next();
        if (!copy || cancelled()) continue;
        const physical = copy.key;
        if (state.failed.has(physical)) continue;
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
        recovery.note(key, physical);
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
        used.add(copy.nodeId);
        if (!accepted) {
          unavailable.add(physical);
          continue;
        }
        wrote = true;
        kept.set(index, copy);
      }
      for (const index of [1, 2]) if (kept.has(index)) copies.push(kept.get(index));
      if (cancelled()) return empty;
      // Even a commit whose notification is still in transit can change the source.
      if ((wrote && (await cluster.read(key))?.version !== entry.version) ||
          clock.now() >= until || clock.now() - start > refillDeadlineMs) copies.length = 0;
    }
    if (cancelled()) return empty;
    state.copies = copies;
    publish(key, copies);
    await retire(state, copies, unavailable);
    return cancelled() ? empty : { key, level: copies.length, copies: structuredClone(copies) };
  }

  function reconcile(key, level) {
    if (![0, 1, 2].includes(level)) throw createKvError("INVALID", "Invalid replica level");
    const state = getState(key);
    const epoch = state.epoch;
    return serial(state, () => adjust(key, level, state, epoch));
  }

  async function fence(key, state, physical, floor) {
    const record = state.physical.get(physical);
    try {
      let counted;
      if (record) {
        clearTimeout(record.timer);
        record.timer = null;
        counted = floor > record.version;
      } else {
        // Use HGET-based TTL probes so recovery does not appear in read QPS.
        // During the refill window even an empty key can have a delayed write.
        const pending = clock.now() <= pendingUntil;
        counted = cluster.remainingTtlMs
          ? await cluster.remainingTtlMs(physical) > 0
          : !!await cluster.read(physical);
        if (!counted && !pending) {
          state.failed.delete(physical);
          return 0;
        }
      }
      const deleted = await cluster.invalidate(physical, floor);
      state.failed.delete(physical);
      // Out-of-order notifications leave newer records tracked for the next commit.
      if (deleted === false && counted && !record) recovery.note(key, physical);
      if (deleted === false || !counted) return 0;
      state.physical.delete(physical);
      return 1;
    } catch {
      state.failed.add(physical);
      return 0;
    }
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
      const floor = state.floor;
      const targets = new Set([...state.physical.keys(), ...state.failed]);
      const scanned = floor > state.recoveredFloor && await recovery.addTargets(key, targets);
      const counts = await Promise.all(Array.from(targets, physical => fence(key, state, physical, floor)));
      state.recoveredFloor = floor; // Same-version retries already include failed addresses.
      if (scanned && !state.failed.size) recovery.markChecked(key);
      const removed = counts.reduce((sum, n) => sum + n, 0);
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
