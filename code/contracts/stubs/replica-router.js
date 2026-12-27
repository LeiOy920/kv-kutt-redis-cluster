const { defaults, buildCopyKey, createKvError } = require("../validation");

function createRouter({ config = defaults.config, deps = {} } = {}) {
  const { cluster, clock = Date, random = Math.random } = deps;
  const { saltAttempts, cooldownMs, weight, probeEvery } = defaults.router;
  let routes = new Map();
  const pending = new Map();
  const failures = new Map();
  const feedback = new Map();
  const cursors = new Map();

  function serial(key, task) {
    const result = (pending.get(key) ?? Promise.resolve()).then(task, task);
    pending.set(key, result);
    const release = () => { if (pending.get(key) === result) pending.delete(key); };
    result.then(release, release);
    return result;
  }

  async function adjust(key, level) {
    if (![0, 1, 2].includes(level)) throw createKvError("INVALID", "Invalid level");
    const copies = [];
    const entry = level && await cluster.read(key);
    if (entry) {
      const used = new Set([(await cluster.getSlotOwner(key)).nodeId]);
      for (let index = 1; index <= level; index++) {
        for (let salt = 0; salt < saltAttempts; salt++) {
          const physical = buildCopyKey(index, salt, key);
          const { nodeId } = await cluster.getSlotOwner(physical);
          if (used.has(nodeId)) continue;
          const ttl = cluster.remainingTtlMs?.(key) ?? defaults.cluster.maxTtlMs;
          if (await cluster.writeIfFresh(physical, entry, ttl)) {
            copies.push({ key: physical, nodeId });
            used.add(nodeId);
          }
          break;
        }
      }
    }
    // The in-memory cluster can reclaim a copy without inventing a new SQL version.
    for (const old of routes.get(key) ?? []) {
      if (!copies.some(copy => copy.key === old.key)) cluster.discardCopy?.(old.key);
    }
    if (copies.length) routes.set(key, copies);
    else routes.delete(key);
    return { key, copies: structuredClone(copies), level: copies.length };
  }

  async function withdraw(key, version) {
    const keys = new Set([...(failures.get(key) ?? []), ...(routes.get(key) ?? []).map(c => c.key)]);
    routes.delete(key);
    const failedKeys = [];
    for (const physical of keys) {
      try {
        await cluster.invalidate(physical, version);
      } catch {
        failedKeys.push(physical);
      }
    }
    if (failedKeys.length) failures.set(key, failedKeys);
    else failures.delete(key);
    return { removed: keys.size - failedKeys.length, failedKeys };
  }

  return {
    reconcile(key, level) { return serial(key, () => adjust(key, level)); },
    setRoutes(items) {
      routes = new Map(structuredClone(items).map(({ key, copies }) => [key, copies]));
      cursors.clear();
    },
    routeRead(key, strategy = config.route) {
      const candidates = [key, ...(routes.get(key) ?? []).map(c => c.key)]
        .filter(k => (feedback.get(k)?.retryAt ?? 0) <= clock.now());
      if (!candidates.length) return [key];
      const step = cursors.get(key) ?? 0;
      cursors.set(key, step + 1);
      let target;
      if (strategy === "random") target = candidates[Math.floor(random() * candidates.length)];
      else if (strategy === "roundRobin") target = candidates[step % candidates.length];
      else if (strategy === "latency") {
        const latency = k => feedback.get(k)?.average ?? Infinity;
        target = (step + 1) % probeEvery === 0
          ? candidates[(step + 1) / probeEvery % candidates.length]
          : candidates.find(k => !Number.isFinite(latency(k))) ??
            candidates.reduce((a, b) => latency(a) <= latency(b) ? a : b);
      } else throw createKvError("INVALID", "Invalid route strategy");
      return target === key ? [key] : [target, key];
    },
    recordRead(key, elapsedMs, ok) {
      const previous = feedback.get(key)?.average;
      feedback.set(key, {
        retryAt: ok ? 0 : clock.now() + cooldownMs,
        average: !ok ? previous : previous == null ? elapsedMs : previous * (1 - weight) + elapsedMs * weight
      });
    },
    invalidateReplicas(key, version) { return serial(key, () => withdraw(key, version)); },
    async close() {
      await Promise.allSettled(pending.values());
      routes.clear();
      failures.clear();
      feedback.clear();
      cursors.clear();
    }
  };
}

module.exports = { createRouter };
