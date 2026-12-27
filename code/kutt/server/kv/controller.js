const { defaults, parseLinkKey, buildCopyKey } = require("../../../contracts");
const { maxAgeMs } = defaults.controller;

function createController(state, { instanceId, peer, warn }) {
  const { detector, router, config, clock, runs, cluster } = state;
  const routes = new Map();
  let hotAt = 0, routesAt = 0, hotItems = [];
  const hot = () => ({ instanceId, at: hotAt, items: hotItems });
  const snapshot = () => ({ at: routesAt, revision: config.revision, items: Array.from(routes.values()) });
  const fresh = at => Number.isSafeInteger(at) && Math.abs(clock.now() - at) <= maxAgeMs;

  function record(key, action, nodeId, level) {
    runs.event({ at: clock.now(), key, action, nodeId, level });
  }

  function replace(key, copies) {
    const old = routes.get(key)?.copies ?? [];
    if (copies.length) routes.set(key, { key, copies });
    else routes.delete(key);
    for (const copy of old) {
      if (!copies.some(c => c.key === copy.key)) record(key, "remove", copy.nodeId, copies.length);
    }
    for (const copy of copies) {
      if (!old.some(c => c.key === copy.key)) record(key, "create", copy.nodeId, copies.length);
    }
  }

  async function withdraw({ key, version }) {
    const { failedKeys } = await router.invalidateReplicas(key, version);
    replace(key, []);
    if (failedKeys.length) {
      record(key, "fail", null, 0);
      throw Object.assign(new Error("Replica invalidation failed"), { failedKeys });
    }
  }

  async function reconcile(key, level) {
    try {
      const { copies } = await router.reconcile(key, level);
      replace(key, copies);
      if (copies.length < level) record(key, "fail", null, copies.length);
    } catch (err) {
      record(key, "fail", null, routes.get(key)?.copies.length ?? 0);
      throw err;
    }
  }

  async function lead() {
    const targets = new Map();
    if (config.replicas === "fixed") {
      for (const key of config.fixedKeys) targets.set(key, config.fixedCount);
    } else {
      try {
        const remote = await peer("hot");
        if (remote.instanceId !== "B" || !fresh(remote.at) || !fresh(hotAt) ||
            !Array.isArray(remote.items)) throw new Error();
        for (const { key, level } of hotItems.concat(remote.items)) {
          parseLinkKey(key);
          if (![1, 2].includes(level)) throw new Error();
          targets.set(key, Math.max(level, targets.get(key) ?? 0));
        }
      } catch {
        warn("Holding replica decisions, missing or stale hot snapshot");
        return;
      }
    }
    for (const key of routes.keys()) if (!targets.has(key)) targets.set(key, 0);
    for (const [key, level] of targets) {
      try { await reconcile(key, level); }
      catch { warn("Replica reconciliation failed", key); }
    }
    routesAt = clock.now();
  }

  async function follow() {
    let data;
    try {
      data = await peer("routes");
      if (!fresh(data.at) || !Array.isArray(data.items)) throw new Error();
      for (const { key, copies } of data.items) {
        parseLinkKey(key);
        for (const copy of copies) {
          const [, index, salt] = copy.key.split(":");
          if (copy.key !== buildCopyKey(+index, +salt, key)) throw new Error();
        }
      }
    } catch {
      data = { at: 0, items: [] };
      warn("Using primary keys, missing or stale routes");
    }
    router.setRoutes(data.items);
    routes.clear();
    for (const item of data.items) routes.set(item.key, item);
    routesAt = data.at;
  }

  // A slow poll or metrics collection must not extend the lifetime of B's routes.
  function expireRoutes() {
    if (instanceId === "B" && routes.size && !fresh(routesAt)) {
      router.setRoutes([]);
      routes.clear();
    }
  }

  async function tick() {
    const now = clock.now();
    for (const { key, count, rate, level, event } of detector.tick(now)) {
      runs.event({ at: now, key, count, rate, level, event });
    }
    hotItems = detector.snapshot();
    hotAt = now;
    if (config.replicas !== "off") {
      if (instanceId === "A") await lead();
      else await follow();
    }
    if (cluster && !state.isolatedCluster) {
      try { state.nodes = await cluster.collectClusterMetrics(); }
      catch { state.nodes = null; }
    }
  }

  async function reclaim() {
    if (instanceId === "A") {
      for (const key of [...routes.keys()]) await reconcile(key, 0);
    } else router.setRoutes([]);
  }

  return { hot, snapshot, tick, withdraw, reclaim, expireRoutes };
}

module.exports = { createController };
