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
    // Re-subscribe explicitly so L1 stays paused until SUBSCRIBE succeeds,
    // then clear L1 and increment generation atomically before resuming L1.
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

function sanitizeErrorReason(err) {
  if (!err) return "UNKNOWN";
  if (typeof err.code === "string" && err.code) return err.code;
  const msg = String(err.message || "UNKNOWN").replace(/[\r\n]+/g, " ").trim();
  return msg.slice(0, 120) || "UNKNOWN";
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
  const warn = deps.warn ?? console.warn;
  const makeRedis =
    deps.createRedis ??
    ((_role, options) => new Redis(options));

  const retryBaseMs =
    Number.isFinite(deps.resubscribeRetryMs) && deps.resubscribeRetryMs > 0
      ? deps.resubscribeRetryMs
      : 200;
  const retryMaxMs = Math.max(
    retryBaseMs,
    Number.isFinite(deps.resubscribeMaxRetryMs) && deps.resubscribeMaxRetryMs > 0
      ? deps.resubscribeMaxRetryMs
      : 1000
  );

  const drops = new Set();
  let generation = 0;
  let subscribeCalled = false;
  let subscriptionActive = false;
  let resubscribeTimer = null;
  let resubscribing = false;
  let retryAttempt = 0;
  let unsubscribeBus;
  let pubClient;
  let subClient;
  let cleanupSubListeners;
  let closed = false;

  function clearRetryTimer() {
    if (resubscribeTimer) {
      clearTimeout(resubscribeTimer);
      resubscribeTimer = null;
    }
  }

  function isAvailable() {
    if (closed || config.cache === "off") return false;
    if (config.invalidation === "ttl") return true;
    // Allow standalone synchronous cache tests before subscribe() is ever called;
    // once subscribe() has been invoked, pause L1 reads & writes whenever disconnected
    // or while resubscription has not yet succeeded.
    return !subscribeCalled || subscriptionActive;
  }

  function teardownSub() {
    clearRetryTimer();
    resubscribing = false;
    retryAttempt = 0;
    subscriptionActive = false;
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

  function scheduleResubscribe(targetClient) {
    if (closed || subClient !== targetClient || subscriptionActive || resubscribeTimer) {
      return;
    }
    const delay = Math.min(retryBaseMs * 2 ** Math.min(retryAttempt, 5), retryMaxMs);
    resubscribeTimer = setTimeout(() => {
      resubscribeTimer = null;
      void attemptResubscribe(targetClient);
    }, delay);
    resubscribeTimer.unref?.();
  }

  async function attemptResubscribe(targetClient) {
    if (closed || subClient !== targetClient || subscriptionActive) return;
    if (resubscribing) return;
    clearRetryTimer();
    resubscribing = true;
    try {
      if (targetClient.status !== "ready") {
        await ensureReady(targetClient);
      }
      if (closed || subClient !== targetClient) return;
      await targetClient.subscribe(channel);
      if (closed || subClient !== targetClient) return;
      retryAttempt = 0;
      onClearValues();
      generation++;
      subscriptionActive = true;
    } catch (err) {
      if (closed || subClient !== targetClient) return;
      subscriptionActive = false;
      onClearValues();
      retryAttempt++;
      warn("KV local-cache resubscribe failed", sanitizeErrorReason(err));
      scheduleResubscribe(targetClient);
    } finally {
      resubscribing = false;
      if (!closed && subClient === targetClient && !subscriptionActive && !resubscribeTimer) {
        scheduleResubscribe(targetClient);
      }
    }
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
    subscribeCalled = true;
    subscriptionActive = false;

    if (wasSubscribed) {
      teardownSub();
      onClearValues();
      generation++;
    }

    if (bus) {
      unsubscribeBus = bus.subscribe(message => {
        handleIncomingEvent(message);
      });
      subscriptionActive = true;
      return;
    }

    const options = buildRedisOptions(env);
    const client = makeRedis("sub", options);
    const onError = () => {};
    client.on?.("error", onError);

    const onMessage = (incomingChannel, payload) => {
      if (closed || subClient !== client || !subscriptionActive || incomingChannel !== channel) {
        return;
      }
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

    const onDisconnect = () => {
      if (closed || subClient !== client) return;
      // Pause L1 reads/writes immediately and flush cached values while disconnected.
      subscriptionActive = false;
      onClearValues();
      scheduleResubscribe(client);
    };

    const onReady = () => {
      if (closed || subClient !== client) return;
      // Connection is ready again, keep L1 paused until SUBSCRIBE succeeds.
      subscriptionActive = false;
      void attemptResubscribe(client);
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
    subscriptionActive = true;
    retryAttempt = 0;
    client.on?.("close", onDisconnect);
    client.on?.("reconnecting", onDisconnect);
    client.on?.("end", onDisconnect);
    client.on?.("ready", onReady);
    cleanupSubListeners = () => {
      client.off?.("message", onMessage);
      client.off?.("close", onDisconnect);
      client.off?.("reconnecting", onDisconnect);
      client.off?.("end", onDisconnect);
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
    isAvailable,
    generation: () => generation,
    close
  };
}

module.exports = {
  buildRedisOptions,
  createInvalidator
};
