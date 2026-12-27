const {
  defaults, createKvError, getPrimaryKey, validateEntry
} = require("../../contracts");

// Only reads issue HMGET, including misses. TIME checks admission and expiry
// on the server even when a request spent time in a network queue.
const script = `
local op, key = ARGV[1], KEYS[1]
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
if op == 'read' then
  local fields = redis.call('HMGET', key, 'until', 'data')
  if tonumber(fields[1] or '0') > now then return fields[2] end
  return nil
end
if op == 'ttl' then
  local until_ms = tonumber(redis.call('HGET', key, 'until') or '0')
  return until_ms > now and until_ms - now or 0
end
local floor = tonumber(redis.call('HGET', key, 'version') or '-1')
if op == 'discard' then
  if floor < 0 or (ARGV[2] ~= '' and tonumber(ARGV[2]) < floor) then return 0 end
  local until_ms = tonumber(redis.call('HGET', key, 'until') or '0')
  redis.call('HDEL', key, 'data', 'until')
  return until_ms > now and 1 or 0
end
local version = tonumber(ARGV[2])
if version < floor then return 0 end
if op == 'invalidate' then
  if version == floor then return 0 end
  redis.call('HDEL', key, 'data', 'until')
else
  if tonumber(ARGV[4]) <= now or tonumber(ARGV[6]) < now then return 0 end
  redis.call('HSET', key, 'data', ARGV[5], 'until', ARGV[4])
end
redis.call('HSET', key, 'version', ARGV[2])
redis.call('PEXPIRE', key, ARGV[3])
return 1`;

function checkEntry(key, entry) {
  if (validateEntry(entry).key !== key) throw createKvError("INVALID", "Wrong physical key");
}

function createMapping(run, clock, bench) {
  const { versionGuardMs, maxTtlMs, refillDeadlineMs } = defaults.cluster;
  // Benchmark records have a private namespace and hash to the original slot.
  const physical = key => bench ? "bench:" + bench.runId + ":{" + key + "}" : key;
  const guard = bench ? bench.ttlMs + versionGuardMs : versionGuardMs;
  const execute = (key, ...args) => run(script, 1, physical(key), ...args);

  return {
    async read(key) {
      const logical = getPrimaryKey(key);
      const data = await execute(key, "read");
      if (data == null) return null;
      let entry;
      try { entry = JSON.parse(data); }
      catch (cause) { throw createKvError("INVALID", "Malformed mapping", cause); }
      checkEntry(logical, entry);
      if (entry.link.banned || entry.link.password) throw createKvError("INVALID", "Protected mapping");
      return entry.expiresAt !== null && entry.expiresAt <= clock.now() ? null : entry;
    },

    async remainingTtlMs(key) {
      getPrimaryKey(key);
      const ms = Number(await execute(key, "ttl"));
      return Number.isSafeInteger(ms) ? Math.max(0, ms) : 0;
    },

    async discardCopy(key, version) {
      if (getPrimaryKey(key) === key) throw createKvError("INVALID", "Expected a copy");
      if (version !== undefined && (!Number.isSafeInteger(version) || version < 0)) {
        throw createKvError("INVALID", "Invalid version");
      }
      return !!await execute(key, "discard", version ?? "");
    },

    async writeIfFresh(key, entry, ttlMs) {
      checkEntry(getPrimaryKey(key), entry);
      if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0 || entry.link.banned || entry.link.password) return false;
      const now = clock.now();
      const until = Math.min(now + Math.min(ttlMs, bench?.ttlMs ?? maxTtlMs), entry.expiresAt ?? Infinity);
      if (until <= now) return false;
      return !!await execute(key, "write", entry.version, guard, until, JSON.stringify(entry), now + refillDeadlineMs);
    },

    async invalidate(key, version) {
      getPrimaryKey(key);
      if (!Number.isSafeInteger(version) || version < 0) throw createKvError("INVALID", "Invalid version");
      return !!await execute(key, "invalidate", version, guard);
    }
  };
}

module.exports = { createMapping };
