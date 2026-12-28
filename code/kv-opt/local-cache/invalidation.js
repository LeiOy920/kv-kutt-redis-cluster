"use strict";

const Redis = require("ioredis");
const {
  defaults,
  ERROR_CODES,
  createKvError,
  validateCommitEvent
} = require("../../contracts");

function wrapRedisError(message, cause) {
  if (cause && Object.hasOwn(ERROR_CODES, cause.code)) return cause;
  const isTimeout =
    cause?.code === "ETIMEDOUT" || /timed? ?out/i.test(String(cause?.message || ""));
  return createKvError(isTimeout ? "TIMEOUT" : "UNAVAILABLE", message, cause);
}

function buildRedisOptions(env = process.env) {
  const port = Number(env.REDIS_PORT || 6379);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw createKvError("INVALID", "Invalid REDIS_PORT");
  }
  const db = env.REDIS_DB !== undefined && env.REDIS_DB !== "" ? Number(env.REDIS_DB) : 0;
  if (!Number.isInteger(db) || db < 0) {
    throw createKvError("INVALID", "Invalid REDIS_DB");
  }
  return {
    host: env.REDIS_HOST || "127.0.0.1",
    port,
    db,
    ...(env.REDIS_PASSWORD ? { password: env.REDIS_PASSWORD } : {}),
    lazyConnect: true,
    connectTimeout: 1500,
    commandTimeout: 1500,
    maxRetriesPerRequest: 1,
    // Re-subscribe explicitly on reconnect so L1 flush & generation increment
    // happen strictly after the channel subscription is active again.
    autoResubscribe: false,
    retryStrategy: times => Math.min(times * 100, 1000)
  };
}

async function ensureReady(client, timeoutMs = 1500) {
  if (!client || client.status === "ready") return;
  if (client.status === "wait" && typeof client.connect === "function") {
    await client.connect();
    return;
  }
  if (
    client.status === "connecting" ||
    client.status === "connect" ||
    client.status === "reconnecting"
  ) {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        cleanup();
        reject(Object.assign(new Error("Redis connection timed out"), { code: "ETIMEDOUT" }));
      }, timeoutMs);
      timer.unref?.();
      const onReady = () => {
        cleanup();
        resolve();
      };
      const onError = err => {
        cleanup();
        reject(err);
      };
      const onEnd = () => {
        cleanup();
        reject(new Error("Redis connection closed before ready"));
      };
      function cleanup() {
        clearTimeout(timer);
        client.off?.("ready", onReady);
        client.off?.("error", onError);
        client.off?.("end", onEnd);
      }
      client.once("ready", onReady);
      client.once("error", onError);
      client.once("end", onEnd);
    });
    return;
  }
  if (typeof client.connect === "function") {
    await client.connect();
  }
}

function createInvalidator({
  config,
  deps = {},
  onInvalidate,
  onClearValues
}) {
  const env = deps.env ?? process.env;
  const channel = deps.channel || defaults.channel;
  const bus = deps.bus ?? null;
  const makeRedis =
    deps.createRedis ??
    ((_role, options) => new Redis(options));

  const drops = new Set();
  let generation = 0;
  let unsubscribeBus;
  let pubClient;
  let subClient;
  let cleanupSubListeners;
  let closed = false;

  function teardownSub() {
    if (unsubscribeBus) {
      unsubscribeBus();
      unsubscribeBus = undefined;
    }
    if (cleanupSubListeners) {
      cleanupSubListeners();
      cleanupSubListeners = undefined;
    }
    if (subClient) {
      const client = subClient;
      subClient = undefined;
      try {
        client.disconnect?.();
      } catch {
        // Ignore teardown errors on already-closed sockets.
      }
    }
  }

  function teardownPub() {
    if (pubClient) {
      const client = pubClient;
      pubClient = undefined;
      try {
        client.disconnect?.();
      } catch {
        // Ignore teardown errors on already-closed sockets.
      }
    }
  }

  function handleIncomingEvent(event) {
    if (closed) return;
    validateCommitEvent(event);
    if (drops.delete(event.eventId)) return;
    onInvalidate(event);
  }

  async function publish(message) {
    validateCommitEvent(message);
    if (config.cache === "off" || config.invalidation === "ttl") return;
    if (closed) throw createKvError("UNAVAILABLE", "Local cache is closed");

    if (bus) {
      await bus.publish(message);
      return;
    }

    try {
      if (!pubClient) {
        const options = buildRedisOptions(env);
        pubClient = makeRedis("pub", options);
        pubClient.on?.("error", () => {});
      }
      await ensureReady(pubClient);
      await pubClient.publish(channel, JSON.stringify(message));
    } catch (cause) {
      throw wrapRedisError("Failed to publish invalidation event to queue-redis", cause);
    }
  }

  async function subscribe() {
    if (config.cache === "off" || config.invalidation === "ttl") return;
    if (closed) throw createKvError("UNAVAILABLE", "Local cache is closed");

    const wasSubscribed = Boolean(unsubscribeBus || subClient);
    if (wasSubscribed) {
      teardownSub();
      onClearValues();
      generation++;
    }

    if (bus) {
      unsubscribeBus = bus.subscribe(message => {
        handleIncomingEvent(message);
      });
      return;
    }

    const options = buildRedisOptions(env);
    const client = makeRedis("sub", options);
    const onError = () => {};
    client.on?.("error", onError);

    const onMessage = (incomingChannel, payload) => {
      if (closed || subClient !== client || incomingChannel !== channel) return;
      let parsed;
      try {
        parsed = typeof payload === "string" ? JSON.parse(payload) : payload;
        validateCommitEvent(parsed);
      } catch {
        return;
      }
      if (drops.delete(parsed.eventId)) return;
      onInvalidate(parsed);
    };

    const onClose = () => {
      if (closed || subClient !== client) return;
      // Clear cached values immediately so stale L1 entries are not served while offline.
      onClearValues();
    };

    const onReady = () => {
      if (closed || subClient !== client) return;
      Promise.resolve(client.subscribe(channel))
        .then(() => {
          if (closed || subClient !== client) return;
          onClearValues();
          generation++;
        })
        .catch(() => {});
    };

    client.on?.("message", onMessage);

    try {
      await ensureReady(client);
      await client.subscribe(channel);
    } catch (cause) {
      client.off?.("message", onMessage);
      client.off?.("error", onError);
      try {
        client.disconnect?.();
      } catch {
        // Ignore cleanup errors after failed initial subscribe.
      }
      throw wrapRedisError("Failed to subscribe to queue-redis invalidation channel", cause);
    }

    if (closed) {
      client.off?.("message", onMessage);
      client.off?.("error", onError);
      client.disconnect?.();
      return;
    }

    subClient = client;
    client.on?.("close", onClose);
    client.on?.("ready", onReady);
    cleanupSubListeners = () => {
      client.off?.("message", onMessage);
      client.off?.("close", onClose);
      client.off?.("ready", onReady);
      client.off?.("error", onError);
    };
  }

  function dropNext(eventId) {
    if (typeof eventId !== "string" || !eventId.trim()) {
      throw createKvError("INVALID", "Expected non-empty eventId");
    }
    drops.add(eventId);
  }

  async function close() {
    if (closed) return;
    closed = true;
    teardownSub();
    teardownPub();
    generation++;
    drops.clear();
  }

  return {
    publish,
    subscribe,
    dropNext,
    generation: () => generation,
    close
  };
}

module.exports = {
  buildRedisOptions,
  createInvalidator
};
