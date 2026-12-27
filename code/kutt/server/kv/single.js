const Redis = require("ioredis");
const { defaults, validateEntry } = require("../../../contracts");

// Keep the floor longer than the data. Redis TIME makes expiry independent of
// command queueing and Lua serializes reads, conditional writes and invalidations.
const script = `
local op, key = ARGV[1], KEYS[1]
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
if op == 'read' then
  if tonumber(redis.call('HGET', key, 'until') or '0') > now then
    return redis.call('HGET', key, 'data')
  end
  return nil
end
local floor = tonumber(redis.call('HGET', key, 'version') or '-1')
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

function createSingle(env, clock = Date) {
  const client = new Redis({
    host: env.KV_SINGLE_REDIS_HOST || "127.0.0.1",
    port: Number(env.KV_SINGLE_REDIS_PORT || 6379),
    password: env.KV_SINGLE_REDIS_PASSWORD || undefined,
    lazyConnect: true, maxRetriesPerRequest: 1, connectTimeout: 800, commandTimeout: 1500,
    retryStrategy: times => Math.min(times * 100, 1000), autoResendUnfulfilledCommands: false
  });
  client.on("error", () => {}); // command failures are handled by the resolver
  const { maxTtlMs, versionGuardMs, refillDeadlineMs } = defaults.cluster;
  const run = (key, ...args) => client.eval(script, 1, key, ...args);
  return {
    async read(key) {
      const data = await run(key, "read");
      return data ? validateEntry(JSON.parse(data)) : null;
    },
    async invalidate(key, version) {
      return !!await run(key, "invalidate", version, versionGuardMs);
    },
    async writeIfFresh(key, entry, ttlMs, deadline = clock.now() + refillDeadlineMs) {
      validateEntry(entry);
      if (key !== entry.key || entry.link.banned || entry.link.password) return false;
      const until = Math.min(clock.now() + Math.min(maxTtlMs, ttlMs), entry.expiresAt ?? Infinity);
      return !!await run(key, "write", entry.version, versionGuardMs, until, JSON.stringify(entry), deadline);
    },
    async close() { client.disconnect(); }
  };
}

module.exports = { createSingle };
