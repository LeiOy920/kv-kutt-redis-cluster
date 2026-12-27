const defaults = require("./defaults.json");

const ERROR_CODES = Object.freeze({
  TIMEOUT: "TIMEOUT", UNAVAILABLE: "UNAVAILABLE", INVALID: "INVALID", STALE: "STALE"
});

function createKvError(code, message, cause) {
  if (!Object.hasOwn(ERROR_CODES, code)) throw createKvError("INVALID", "Unknown error code");
  return Object.assign(new Error(message, { cause }), { code });
}

function check(condition, message) {
  if (!condition) throw createKvError("INVALID", message);
}

const integer = value => Number.isSafeInteger(value) && value >= 0;
const text = value => typeof value === "string" && value.trim().length > 0;
const object = value => value !== null && typeof value === "object" && !Array.isArray(value);

function buildLinkKey(domainId, address) {
  const domain = domainId == null || domainId === "" ? "default" : String(domainId);
  check(text(address), "Missing address");
  try {
    return defaults.linkPrefix + encodeURIComponent(domain) + ":" + encodeURIComponent(address);
  } catch (cause) {
    throw createKvError("INVALID", "Invalid key component", cause);
  }
}

function parseLinkKey(key) {
  check(text(key) && key.startsWith(defaults.linkPrefix), "Expected link key");
  const parts = key.slice(defaults.linkPrefix.length).split(":");
  check(parts.length === 2 && parts.every(Boolean), "Invalid link key");
  let domain, address;
  try {
    [domain, address] = parts.map(decodeURIComponent);
  } catch (cause) {
    throw createKvError("INVALID", "Malformed escape", cause);
  }
  check(buildLinkKey(domain, address) === key, "Noncanonical link key");
  return { domainId: domain === "default" ? null : domain, address };
}

function buildCopyKey(copyIndex, salt, primaryKey) {
  check([1, 2].includes(copyIndex) && integer(salt) && salt < defaults.router.saltAttempts,
    "Invalid copy index or salt");
  parseLinkKey(primaryKey);
  return defaults.copyPrefix + copyIndex + ":" + salt + ":" + primaryKey;
}

function getPrimaryKey(key) {
  const copy = typeof key === "string" && /^copy:([12]):(\d+):(.+)$/.exec(key);
  if (!copy) {
    parseLinkKey(key);
    return key;
  }
  check(buildCopyKey(+copy[1], +copy[2], copy[3]) === key, "Invalid copy key");
  return copy[3];
}

const choices = {
  store: ["sql", "single", "cluster"],
  detector: ["off", "fixed", "sliding", "cms"],
  replicas: ["off", "fixed", "adaptive"],
  route: ["random", "roundRobin", "latency"],
  cache: ["off", "lru", "lfu", "hot"],
  invalidation: ["ttl", "pubsub", "hybrid"]
};

function validateConfig(input) {
  const fields = Object.keys(defaults.config);
  check(object(input) && Object.keys(input).length === fields.length &&
    fields.every(field => Object.hasOwn(input, field)), "Expected complete v1 configuration");
  for (const [field, allowed] of Object.entries(choices)) {
    check(allowed.includes(input[field]), "Invalid " + field);
  }
  const { store, detector, replicas, cache, fixedKeys, fixedCount } = input;
  check(integer(input.revision), "Invalid revision");
  for (const field of ["capacity", "ttlMs"]) {
    check(integer(input[field]) && input[field] > 0, "Invalid " + field);
  }
  check(Array.isArray(fixedKeys) && [0, 1, 2].includes(fixedCount), "Invalid fixed replica settings");
  for (const key of fixedKeys) parseLinkKey(key);
  check(store === "cluster" || [detector, replicas, cache].every(value => value === "off"),
    "Optimizations require cluster");
  check(detector !== "off" || (replicas !== "adaptive" && cache !== "hot"),
    "Adaptive replicas and hot cache require detection");
  check(replicas !== "fixed" || (fixedKeys.length && fixedCount > 0), "Missing fixed replicas");
  return input;
}

function validateEntry(entry) {
  check(object(entry) && integer(entry.version) &&
    (entry.expiresAt === null || integer(entry.expiresAt)), "Invalid entry metadata");
  const link = entry.link;
  check(object(link) && integer(link.id) && text(link.uuid) && text(link.target) &&
    (link.domain_id === null || integer(link.domain_id) || text(link.domain_id)) &&
    typeof link.banned === "boolean", "Invalid link record");
  check(entry.key === buildLinkKey(link.domain_id, link.address), "Mismatched entry key");
  return entry;
}

function validateCommitEvent(event) {
  check(object(event) && text(event.eventId) && ["A", "B"].includes(event.source) &&
    integer(event.committedAt) && ["create", "update", "rename", "delete", "ban", "expire"].includes(event.op),
    "Invalid commit metadata");
  check(Array.isArray(event.keys) && event.keys.length > 0 &&
    (event.op !== "rename" || event.keys.length === 2), "Missing affected keys");
  const seen = new Set();
  for (const item of event.keys) {
    check(object(item) && integer(item.version) && !seen.has(item.key), "Invalid key version");
    parseLinkKey(item.key);
    seen.add(item.key);
  }
  return event;
}

module.exports = {
  defaults, ERROR_CODES, createKvError, buildLinkKey, parseLinkKey, buildCopyKey, getPrimaryKey,
  validateConfig, validateEntry, validateCommitEvent
};
