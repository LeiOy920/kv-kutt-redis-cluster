const { buildLinkKey, defaults, validateEntry } = require("../../../contracts");

function expiry(value) {
  if (value == null) return null;
  if (typeof value === "string" && /^\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?$/.test(value)) {
    return Date.parse(value + "Z"); // SQLite UTC timestamps have no offset
  }
  return new Date(value).getTime();
}

function valid(entry, key, now) {
  if (!entry) return false;
  validateEntry(entry);
  const { link, expiresAt } = entry;
  return entry.key === key && !link.banned && !link.password &&
    (expiresAt === null || expiresAt > now) && (link.expire_in == null || expiry(link.expire_in) > now);
}

function publicEntry(key, version, expiresAt, row) {
  const { id, uuid, address, target, domain_id, user_id, domain, expire_in } = row;
  return { key, version, expiresAt, link: {
    id, uuid, domain_id, address, target, user_id, domain, expire_in, banned: false
  } };
}

async function resolve(state, { domainId = null, address, preview }, sample) {
  const { config, detector, cache, router, clock, readLinkWithVersion } = state;
  if (!address?.trim()) return null;
  const key = buildLinkKey(domainId, address);
  const bypass = preview || state.isolatedCluster || state.pending(key);
  const clustered = config.store === "cluster" && !bypass;
  const store = bypass ? null : clustered ? state.cluster : state.single;
  if (bypass && !preview && config.store !== "sql") sample.fallback = 1;
  const local = clustered && config.cache !== "off";
  const deadline = sample.at + defaults.cluster.refillDeadlineMs;
  let level = 0;
  if (clustered && config.detector !== "off") level = detector.observe(key, sample.at).level;
  if (local) {
    const hit = cache.getLocal(key, sample.at);
    if (valid(hit, key, clock.now())) {
      sample.l1Hits++;
      return hit.link;
    }
    sample.l1Misses++;
  }
  const generation = clustered && cache.generation();
  const canFill = now => now <= deadline && !state.retired;
  function fillLocal(entry) {
    const now = clock.now();
    if (local && canFill(now) && generation === cache.generation() && valid(entry, key, now)) {
      cache.putLocal(key, entry, { now, level });
    }
  }

  let failed = false;
  if (store) {
    if (clustered) state.controller.expireRoutes();
    const candidates = clustered ? router.routeRead(key, config.route) : [key];
    for (const physical of candidates) {
      const start = performance.now();
      sample.redisReads++;
      let entry, ok = false;
      try {
        entry = await store.read(physical);
        ok = valid(entry, key, clock.now());
      } catch {
        failed = true;
      } finally {
        if (clustered) router.recordRead(physical, performance.now() - start, ok);
      }
      if (ok) {
        const source = physical === key ? "original" : "copy";
        sample[source]++;
        state.runs.count(key, source);
        fillLocal(entry);
        return entry.link;
      }
      if (physical !== key || failed) sample.fallback = 1;
    }
  }

  sample.sql++;
  const { link, version } = await readLinkWithVersion(domainId, address);
  if (!link) return null;
  const expiresAt = expiry(link.expire_in);
  const now = clock.now();
  if (expiresAt !== null && !(expiresAt > now)) return null;
  if (store && !failed && !link.password && !link.banned && canFill(now)) {
    const entry = publicEntry(key, version, expiresAt, link);
    const ttlMs = Math.min(defaults.cluster.maxTtlMs, (expiresAt ?? Infinity) - now);
    try {
      const accepted = clustered ? await store.writeIfFresh(key, entry, ttlMs)
        : await store.writeIfFresh(key, entry, ttlMs, deadline);
      if (accepted) fillLocal(entry);
    } catch {
      sample.fallback = 1;
    }
  }
  return expiresAt !== null && expiresAt <= clock.now() ? null : link;
}

module.exports = { resolve };
