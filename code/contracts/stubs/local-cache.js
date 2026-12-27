const { defaults, validateEntry, validateCommitEvent } = require("../validation");
const { createFakeBus } = require("./bus");

function createCache({ config = defaults.config, deps = {} } = {}) {
  const clock = deps.clock ?? Date;
  const bus = deps.bus ?? createFakeBus();
  const values = new Map();
  const versions = new Map();
  const drops = new Set();
  const counts = { hits: 0, misses: 0, evictions: 0, staleRejected: 0 };
  let unsubscribe;
  let generation = 0;

  function invalidate(message) {
    validateCommitEvent(message);
    let removed = 0;
    for (const { key, version } of message.keys) {
      versions.set(key, Math.max(version, versions.get(key) ?? 0));
      if (values.get(key)?.entry.version < version && values.delete(key)) removed++;
    }
    return removed;
  }

  function evict(now) {
    let victim;
    let min = Infinity;
    for (const [key, value] of values) {
      if (value.until <= now) {
        values.delete(key);
        return;
      }
      if (value.hits < min) {
        min = value.hits;
        victim = key;
      }
      if (config.cache !== "lfu") break;
    }
    values.delete(victim);
    counts.evictions++;
  }

  return {
    getLocal(key, now = clock.now()) {
      const value = values.get(key);
      values.delete(key);
      if (!value || value.until <= now) {
        counts.misses++;
        return null;
      }
      counts.hits++;
      value.hits++;
      values.set(key, value);
      return structuredClone(value.entry);
    },
    putLocal(key, entry, { now = clock.now(), level = 0 } = {}) {
      validateEntry(entry);
      if (config.cache === "off" || (config.cache === "hot" && level < 1) ||
          key !== entry.key || entry.link.banned || entry.link.password) return false;
      const ttl = config.invalidation === "pubsub" ? Infinity : config.ttlMs;
      const until = Math.min(now + ttl, entry.expiresAt ?? Infinity);
      if (entry.version < versions.get(key) || until <= now) {
        counts.staleRejected++;
        return false;
      }
      versions.set(key, entry.version);
      values.delete(key);
      if (values.size >= config.capacity) evict(now);
      values.set(key, { entry: structuredClone(entry), until, hits: 0 });
      return true;
    },
    invalidate,
    async publish(message) {
      if (config.invalidation !== "ttl") await bus.publish(message);
    },
    async subscribe() {
      if (config.invalidation === "ttl") return;
      if (unsubscribe) {
        unsubscribe();
        generation++;
        values.clear();
      }
      unsubscribe = bus.subscribe(message => {
        if (!drops.delete(message.eventId)) invalidate(message);
      });
    },
    dropNext(eventId) { drops.add(eventId); },
    generation() { return generation; },
    stats() { return { ...counts, size: values.size }; },
    async close() {
      unsubscribe?.();
      unsubscribe = undefined;
      generation++;
      values.clear();
      versions.clear();
      drops.clear();
    }
  };
}

module.exports = { createCache };
