const { defaults, buildCopyKey, parseLinkKey, createKvError } = require("../../contracts");
const { cooldownMs, weight, probeEvery } = defaults.router;

function createRouting({ clock, random, config }) {
  let routes = new Map();
  const feedback = new Map();

  function makeRoute(key, copies) {
    const keys = [key, ...copies.map(copy => copy.key)];
    const old = routes.get(key);
    // A periodic snapshot must not restart round robin or the latency probe interval.
    if (old && old.keys.length === keys.length && keys.every((k, i) => k === old.keys[i])) return old;
    return { keys, cursor: 0, reads: 0, probe: 0, tried: new Set() };
  }

  function forget(old, next) {
    for (const k of old?.keys ?? []) if (!next?.keys.includes(k)) feedback.delete(k);
  }

  function publish(key, copies) {
    const next = copies.length ? makeRoute(key, copies) : null;
    forget(routes.get(key), next);
    if (next) routes.set(key, next);
    else routes.delete(key);
  }

  function setRoutes(items) {
    const invalid = () => createKvError("INVALID", "Invalid replica snapshot");
    if (!Array.isArray(items)) throw invalid();
    const next = new Map();
    const seen = new Set();
    for (const item of items) {
      const { key, copies } = item ?? {};
      parseLinkKey(key);
      if (seen.has(key) || !Array.isArray(copies) || copies.length > 2) throw invalid();
      seen.add(key);
      const nodes = new Set(), indices = new Set();
      for (const copy of copies) {
        const [, index, salt] = String(copy?.key).split(":");
        if (buildCopyKey(+index, +salt, key) !== copy?.key || indices.has(index) ||
            typeof copy.nodeId !== "string" || !copy.nodeId || nodes.has(copy.nodeId)) throw invalid();
        nodes.add(copy.nodeId);
        indices.add(index);
      }
      if (copies.length) next.set(key, makeRoute(key, copies));
    }
    for (const [key, old] of routes) forget(old, next.get(key));
    routes = next;
  }

  function byLatency(route, keys) {
    const average = k => feedback.get(k)?.average ?? Infinity;
    route.reads++;
    // Mark at dispatch time so simultaneous first reads try different masters.
    const fresh = keys.find(k => !route.tried.has(k));
    if (fresh) {
      route.tried.add(fresh);
      return fresh;
    }
    if (route.reads % probeEvery === 0) return keys[route.probe++ % keys.length];
    return keys.reduce((a, b) => average(a) <= average(b) ? a : b);
  }

  function routeRead(key, strategy = config.route ?? defaults.config.route) {
    if (!["random", "roundRobin", "latency"].includes(strategy)) {
      throw createKvError("INVALID", "Invalid route strategy");
    }
    const route = routes.get(key);
    if (!route) return [key];
    const now = clock.now();
    const keys = route.keys.filter(k => (feedback.get(k)?.retryAt ?? 0) <= now);
    if (!keys.length) return [key];
    let target;
    if (strategy === "random") target = keys[Math.floor(random() * keys.length)];
    if (strategy === "roundRobin") target = keys[route.cursor++ % keys.length];
    if (strategy === "latency") target = byLatency(route, keys);
    return target === key ? [key] : [target, key];
  }

  function recordRead(physical, elapsedMs, ok) {
    // Kutt reports cold reads too. Only keep feedback for active candidates.
    const primary = physical.startsWith(defaults.copyPrefix)
      ? physical.replace(/^copy:[12]:\d+:/, "") : physical;
    const route = routes.get(primary);
    if (!route?.keys.includes(physical)) return;
    const previous = feedback.get(physical)?.average;
    if (!ok) {
      feedback.set(physical, { average: previous, retryAt: clock.now() + cooldownMs });
      route.tried.delete(physical);
    } else if (Number.isFinite(elapsedMs) && elapsedMs >= 0) {
      const average = previous == null ? elapsedMs : previous * (1 - weight) + elapsedMs * weight;
      feedback.set(physical, { average, retryAt: 0 });
    }
  }

  return { publish, setRoutes, routeRead, recordRead };
}

module.exports = { createRouting };
