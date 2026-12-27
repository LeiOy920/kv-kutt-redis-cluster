const { defaults, buildCopyKey, parseLinkKey, createKvError } = require("../../contracts");
const { cooldownMs, weight, probeEvery } = defaults.router;

function createRouting({ clock, random, config }) {
  let routes = new Map();
  const averages = new Map();
  // A physical key can leave and rejoin a route while reads are still in flight.
  const retryAt = new Map();
  let nextSweep = 0;

  function coolDown(physical) {
    const now = clock.now();
    // Bound storage for withdrawn keys without scanning on the read path.
    if (now >= nextSweep) {
      for (const [key, deadline] of retryAt) {
        if (deadline <= now) retryAt.delete(key);
      }
      nextSweep = now + cooldownMs;
    }
    retryAt.set(physical, now + cooldownMs);
  }

  function makeRoute(key, copies) {
    const keys = [key, ...copies.map(copy => copy.key)];
    const old = routes.get(key);
    // A periodic snapshot must not restart round robin or the latency probe interval.
    if (old && old.keys.length === keys.length && keys.every((k, i) => k === old.keys[i])) return old;
    return { keys, cursor: 0, reads: 0, probe: 0, tried: new Set() };
  }

  function forget(old, next) {
    for (const k of old?.keys ?? []) if (!next?.keys.includes(k)) averages.delete(k);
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
    const average = k => averages.get(k) ?? Infinity;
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
    const keys = route.keys.filter(k => (retryAt.get(k) ?? 0) <= now);
    if (!keys.length) return [key];
    let target;
    if (strategy === "random") target = keys[Math.floor(random() * keys.length)];
    if (strategy === "roundRobin") target = keys[route.cursor++ % keys.length];
    if (strategy === "latency") target = byLatency(route, keys);
    return target === key ? [key] : [target, key];
  }

  function recordRead(physical, elapsedMs, ok) {
    const isCopy = physical.startsWith(defaults.copyPrefix);
    const primary = isCopy ? physical.replace(/^copy:[12]:\d+:/, "") : physical;
    const route = routes.get(primary);
    // Ignore cold primary reads, but keep failures from withdrawn copies.
    if (!route && !isCopy) return;
    if (!ok) {
      coolDown(physical);
      route?.tried.delete(physical);
    } else if (route?.keys.includes(physical) && Number.isFinite(elapsedMs) && elapsedMs >= 0) {
      // A concurrent success updates latency only, never the failure deadline.
      const previous = averages.get(physical);
      const average = previous == null ? elapsedMs : previous * (1 - weight) + elapsedMs * weight;
      averages.set(physical, average);
    }
  }

  function clear() {
    routes.clear();
    averages.clear();
    retryAt.clear();
  }

  return { publish, setRoutes, routeRead, recordRead, clear };
}

module.exports = { createRouting };
