const { defaults, buildCopyKey } = require("../../contracts");

const { maxTtlMs, refillDeadlineMs } = defaults.cluster;
const { saltAttempts } = defaults.router;
const lifetime = maxTtlMs + refillDeadlineMs;
const histories = new WeakMap();

// Placement takes the first eligible address. Recovery also considers the
// alternative if the first master was occupied or unavailable at write time.
async function* candidates(cluster, key, index, excluded) {
  const seen = new Set(excluded);
  for (let salt = 0; salt < saltAttempts; salt++) {
    const physical = buildCopyKey(index, salt, key);
    const { nodeId } = await cluster.getSlotOwner(physical);
    if (!nodeId || seen.has(nodeId)) continue;
    seen.add(nodeId);
    yield { key: physical, nodeId };
    if (seen.size >= 3) return;
  }
}

function createRecovery(cluster, clock, scope) {
  const started = clock.now();
  // A config switch can replace the Redis client, but not the Kutt runtime.
  // Never trust a new process, a different clock, or a backwards time jump.
  let history = histories.get(scope);
  if (!history || history.clock !== clock || history.started > started) {
    history = { clock, started, records: new Map(), sweepAt: started };
    if (scope) histories.set(scope, history);
  }
  const legacyPending = history.started + refillDeadlineMs;
  const legacyUntil = history.started + lifetime;
  const recoverUntil = started + lifetime;

  function recordFor(key) {
    const now = clock.now();
    if (now >= history.sweepAt) {
      for (const [id, record] of history.records) {
        if (record.until <= now) history.records.delete(id);
      }
      history.sweepAt = now + defaults.controller.tickMs;
    }
    if (!history.records.has(key)) {
      history.records.set(key, { addresses: new Map(), checked: false, until: legacyUntil });
    }
    return history.records.get(key);
  }

  // Register before dispatch, including writes whose replies may be lost.
  // Only physical addresses are retained, never link data or cluster clients.
  function note(key, physical) {
    const record = recordFor(key);
    const until = clock.now() + lifetime;
    record.until = Math.max(record.until, until);
    record.addresses.set(physical, until);
  }

  async function addTargets(key, targets) {
    const now = clock.now();
    if (now > recoverUntil) return false;
    const record = history.records.get(key);
    if (now <= legacyUntil && !record?.checked) {
      // The old binary may have used ANY salt. First cover that uncertainty,
      // including delayed writes in the first five seconds of this process.
      for (const index of [1, 2]) {
        for (let salt = 0; salt < saltAttempts; salt++) targets.add(buildCopyKey(index, salt, key));
      }
      return now > legacyPending;
    }

    if (!record || record.until <= now) return false;
    // Union with the exact historical addresses. This survives a slot move,
    // a move back, or an unavailable slot table during invalidation.
    for (const [physical, until] of record.addresses) {
      if (until > now) targets.add(physical);
    }
    if (!targets.size) return false;
    try {
      const { nodeId } = await cluster.getSlotOwner(key);
      for (const index of [1, 2]) {
        for await (const copy of candidates(cluster, key, index, [nodeId])) targets.add(copy.key);
      }
    } catch (error) {
      if (error.code !== "TIMEOUT" && error.code !== "UNAVAILABLE") throw error;
      // The complete write history above still covers every attempted address.
    }
    return false;
  }

  function markChecked(key) {
    recordFor(key).checked = true;
  }

  return { note, addTargets, markChecked };
}

module.exports = { createRecovery, candidates };
