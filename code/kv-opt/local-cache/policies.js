"use strict";

const {
  defaults,
  createKvError,
  validateEntry,
  validateCommitEvent
} = require("../../contracts");

const CACHE_MODES = ["off", "lru", "lfu", "hot"];
const INVALIDATION_MODES = ["ttl", "pubsub", "hybrid"];

function normalizeConfig(input = defaults.config) {
  if (!input || typeof input !== "object" || Array.isArray(input)) {
    throw createKvError("INVALID", "Expected cache configuration object");
  }
  const config = { ...defaults.config, ...input };
  if (!CACHE_MODES.includes(config.cache)) {
    throw createKvError("INVALID", "Invalid cache policy: " + config.cache);
  }
  if (!INVALIDATION_MODES.includes(config.invalidation)) {
    throw createKvError("INVALID", "Invalid invalidation policy: " + config.invalidation);
  }
  if (!Number.isSafeInteger(config.capacity) || config.capacity <= 0) {
    throw createKvError("INVALID", "Invalid cache capacity");
  }
  if (!Number.isSafeInteger(config.ttlMs) || config.ttlMs <= 0) {
    throw createKvError("INVALID", "Invalid cache ttlMs");
  }
  return config;
}

function parseExpireIn(value) {
  if (value == null) return Infinity;
  if (typeof value === "number") return Number.isFinite(value) ? value : Infinity;
  if (typeof value === "string" && /^\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?$/.test(value)) {
    const parsed = Date.parse(value + "Z");
    return Number.isFinite(parsed) ? parsed : Infinity;
  }
  const parsed = new Date(value).getTime();
  return Number.isFinite(parsed) ? parsed : Infinity;
}

function resolveBusinessUntil(entry) {
  const fromEntry = entry.expiresAt === null ? Infinity : entry.expiresAt;
  const fromLink = parseExpireIn(entry.link?.expire_in);
  return Math.min(fromEntry, fromLink);
}

function createPolicyStore({
  config: rawConfig = defaults.config,
  clock = Date,
  isAvailable = () => true
} = {}) {
  const config = normalizeConfig(rawConfig);
  // Map maintains recency order: least-recently-used at head, most-recently-used at tail.
  const values = new Map();
  // Highest known version per logical key to prevent stale in-flight refills.
  const versions = new Map();
  const counts = {
    hits: 0,
    misses: 0,
    evictions: 0,
    staleRejected: 0
  };

  function evict(now) {
    // Reclaim expired items first without counting them as capacity evictions.
    for (const [key, record] of values) {
      if (record.until <= now) {
        values.delete(key);
        if (values.size < config.capacity) return;
      }
    }
    if (values.size < config.capacity) return;

    let victim;
    if (config.cache === "lfu") {
      // Values iterate from LRU to MRU; strict "<" breaks frequency ties by LRU.
      let minHits = Infinity;
      for (const [key, record] of values) {
        if (record.hits < minHits) {
          minHits = record.hits;
          victim = key;
        }
      }
    } else {
      // Both "lru" and "hot" evict the least-recently-used entry.
      victim = values.keys().next().value;
    }

    if (victim !== undefined && values.delete(victim)) {
      counts.evictions++;
    }
  }

  function getLocal(key, now = clock.now()) {
    if (config.cache === "off" || !isAvailable() || typeof key !== "string") {
      counts.misses++;
      return null;
    }
    const record = values.get(key);
    if (!record) {
      counts.misses++;
      return null;
    }
    if (record.until <= now) {
      values.delete(key);
      counts.misses++;
      return null;
    }
    // Refresh recency position and increment access frequency.
    values.delete(key);
    record.hits++;
    values.set(key, record);
    counts.hits++;
    return structuredClone(record.entry);
  }

  function putLocal(key, entry, { now = clock.now(), level = 0 } = {}) {
    validateEntry(entry);
    if (
      config.cache === "off" ||
      !isAvailable() ||
      (config.cache === "hot" && !(Number.isFinite(level) && level >= 1)) ||
      typeof key !== "string" ||
      key !== entry.key ||
      entry.link.banned ||
      Boolean(entry.link.password)
    ) {
      return false;
    }

    const ttl = config.invalidation === "pubsub" ? Infinity : config.ttlMs;
    const until = Math.min(now + ttl, resolveBusinessUntil(entry));
    const knownVersion = versions.get(key);
    if ((knownVersion !== undefined && entry.version < knownVersion) || until <= now) {
      counts.staleRejected++;
      return false;
    }

    versions.set(key, knownVersion === undefined ? entry.version : Math.max(knownVersion, entry.version));
    const existing = values.get(key);
    const hits = existing && existing.until > now ? existing.hits : 0;
    values.delete(key);
    if (values.size >= config.capacity) {
      evict(now);
    }
    values.set(key, {
      entry: structuredClone(entry),
      until,
      hits
    });
    return true;
  }

  function invalidate(message) {
    validateCommitEvent(message);
    let removed = 0;
    for (const { key, version } of message.keys) {
      const known = versions.get(key);
      if (known === undefined || version > known) {
        versions.set(key, version);
      }
      const current = values.get(key);
      if (current && current.entry.version < version && values.delete(key)) {
        removed++;
      }
    }
    return removed;
  }

  function clearValues() {
    values.clear();
  }

  function clearAll() {
    values.clear();
    versions.clear();
  }

  function stats() {
    return {
      hits: counts.hits,
      misses: counts.misses,
      evictions: counts.evictions,
      size: values.size,
      staleRejected: counts.staleRejected
    };
  }

  return {
    config,
    getLocal,
    putLocal,
    invalidate,
    clearValues,
    clearAll,
    stats
  };
}

module.exports = {
  normalizeConfig,
  createPolicyStore
};
