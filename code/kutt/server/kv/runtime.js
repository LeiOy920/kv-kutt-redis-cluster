const path = require("node:path");
const fs = require("node:fs");
const { AsyncLocalStorage } = require("node:async_hooks");
const contracts = require("../../../contracts");
const { defaults, validateConfig, createKvError } = contracts;
const { createSingle } = require("./single");
const { createRuns } = require("./runs");
const { createController } = require("./controller");
const { createMetrics } = require("./metrics");
const { createPeer, register } = require("./http");
const { resolve } = require("./resolve");

function factories(env) {
  const modules = {
    createCluster: "kv-opt/cluster", createDetector: "kv-opt/hot-detector",
    createRouter: "kv-opt/replica-router", createCache: "kv-opt/local-cache",
    createDashboard: "dashboard"
  };
  const result = {};
  for (const [name, folder] of Object.entries(modules)) {
    const file = path.resolve(__dirname, "../../..", folder, "index.js");
    const enabled = env.KV_USE_REAL_MODULES === "1" && fs.existsSync(file);
    result[name] = enabled ? require(file)[name] : contracts[name];
  }
  return result;
}

function createRuntime({ env = process.env, config, deps = {} } = {}) {
  const instanceId = env.KV_INSTANCE_ID || "A";
  if (!["A", "B"].includes(instanceId)) throw createKvError("INVALID", "Invalid instance");
  const clock = deps.clock ?? Date;
  const warn = deps.warn ?? console.warn;
  const peer = deps.peer ?? createPeer(env);
  const context = new AsyncLocalStorage();
  const runs = createRuns(env.KV_RESULTS_DIR || path.resolve(__dirname, "../../../../results"), instanceId);
  const modules = { ...factories(env), ...deps.factories };
  const initial = config ?? { ...defaults.config, store: env.KV_STORE ||
    (env.KV_EXPERIMENT_MODE === "1" ? "cluster" : "sql") };
  const dashboard = modules.createDashboard({ config: initial, deps });
  const retries = new Map();
  // A mapping Redis can outlive a switch to the SQL baseline. Remember writes
  // while each store is inactive and advance its floors before using it again.
  const inactive = { cluster: new Map(), single: new Map() };
  let sequence = 0, timer, ticking, switching = false;
  let state = build(initial);

  function build(input, since = clock.now()) {
    const config = structuredClone(validateConfig(input));
    const options = { config, deps: { ...deps, clock, instanceId } };
    const cluster = config.store === "cluster" ? deps.cluster ?? modules.createCluster(options) : null;
    const single = config.store === "single" ? deps.single ?? createSingle(env, clock) : null;
    // The contract double owns a process-local Map. A peer's writes cannot
    // invalidate it, so never serve its values in a multi-process deployment.
    const isolatedCluster = !!(cluster && env.KV_PEER_URL && !deps.cluster &&
      modules.createCluster === contracts.createCluster);
    if (isolatedCluster) warn("KV cluster adapter missing, routing peer deployment reads to SQL");
    const next = {
      clock, config, cluster, isolatedCluster, single, runs, since, nodes: null, metrics: createMetrics(since),
      readLinkWithVersion: deps.readLinkWithVersion,
      pending(key) {
        for (const task of retries.keys()) if (task.keys.includes(key)) return true;
        return false;
      },
      detector: modules.createDetector(options),
      router: modules.createRouter({ config, deps: { ...options.deps, cluster } }),
      cache: modules.createCache(options)
    };
    next.controller = createController(next, { instanceId, peer, warn });
    return next;
  }

  async function dispose(old) {
    old.retired = true;
    const items = [old.detector, old.cache, old.router];
    if (!deps.cluster && old.cluster) items.push(old.cluster);
    if (!deps.single && old.single) items.push(old.single);
    for (const item of items) {
      try { await item.close(); } catch { warn("KV module close failed"); }
    }
  }

  function getSnapshot() {
    const { config, metrics, detector, controller, cache, nodes } = state;
    const at = clock.now();
    return {
      schema: defaults.schema, instanceId, at, revision: config.revision,
      ...metrics.snapshot(at, cache.stats().size), nodes,
      hot: detector.getTopK(defaults.detector.topK).map(({ key, level, rate }) => ({ key, level, rate })),
      routes: controller.snapshot().items
    };
  }

  // Retry just the failed stage. Replaying a publish for an unrelated failure
  // would undo the deliberately dropped notification in E6.
  async function attempt(task) {
    try {
      await task.run();
      retries.delete(task);
    } catch (err) {
      retries.set(task, err.failedKeys ?? task.keys);
      warn("KV invalidation pending", task.stage, task.eventId, retries.get(task));
    }
  }

  async function withdraw(event) {
    if (instanceId !== "A") throw createKvError("INVALID", "Leader required");
    const failedKeys = [];
    for (const item of event.keys) {
      try { await state.controller.withdraw(item); }
      catch (err) { failedKeys.push(...(err.failedKeys ?? [item.key])); }
    }
    if (failedKeys.length) {
      throw Object.assign(createKvError("UNAVAILABLE", "Replica invalidation failed"), { failedKeys });
    }
    return { ok: true };
  }

  function remember(store, keys, at) {
    const pending = inactive[store];
    for (const { key, version } of keys) {
      const highest = Math.max(pending.get(key)?.version ?? 0, version);
      pending.delete(key); // an in-progress replay must revisit this key
      pending.set(key, { version: highest, at });
    }
  }

  async function afterCommit(op, keys) {
    const request = context.getStore();
    const eventId = request?.eventId || instanceId + "-" + ++sequence;
    const event = { eventId, op, source: instanceId, committedAt: clock.now(), keys };
    const current = state;
    for (const store of Object.keys(inactive)) {
      if (!current[store]) remember(store, keys, event.committedAt);
    }
    const stage = (stage, run, affected = keys) =>
      attempt({ stage, eventId, run, keys: affected.map(item => item.key) });
    await stage("local", () => state.cache.invalidate(event));
    const name = current.config.store;
    if (name !== "sql") for (const item of keys) {
      await stage("primary", async () => {
        if (!state[name]) return remember(name, [item], clock.now());
        await state[name].invalidate(item.key, item.version);
      }, [item]);
    }
    if (current.cluster) {
      await stage("replicas", () => instanceId === "A" ? withdraw(event) : peer("invalidate", event));
    }
    await stage("publish", () => state.cache.publish(event));
    if (request && !request.res.headersSent && keys.length <= 2) {
      const data = Buffer.from(JSON.stringify(event)).toString("base64url");
      if (data.length <= 4096) request.res.setHeader("X-KV-Commit", data);
    }
    return event;
  }

  async function cycle() {
    for (const pending of Object.values(inactive)) {
      for (const [key, { at }] of pending) {
        if (clock.now() - at < defaults.cluster.versionGuardMs) break;
        pending.delete(key);
      }
    }
    for (const task of [...retries.keys()]) await attempt(task);
    await state.controller.tick();
  }

  function tick() {
    if (!ticking) ticking = cycle().finally(() => { ticking = null; });
    return ticking;
  }

  function schedule() {
    if (timer) return;
    timer = setInterval(() => tick().catch(() => warn("KV control tick failed")), defaults.controller.tickMs);
    timer.unref();
  }

  async function stop() {
    clearInterval(timer);
    timer = null;
    await ticking;
  }

  async function start() {
    if (timer) return;
    if (state.config.cache !== "off") await state.cache.subscribe();
    schedule();
  }

  async function switchTo(input, reset) {
    validateConfig(input);
    if (switching || input.revision !== state.config.revision) throw createKvError("STALE", "Configuration changed");
    switching = true;
    const resume = !!timer;
    let next;
    try {
      await stop();
      for (const task of [...retries.keys()]) await attempt(task);
      if (retries.size && input.store !== "sql") throw createKvError("UNAVAILABLE", "Invalidation pending");
      const config = { ...input, revision: input.revision + (reset ? 0 : 1) };
      next = build(config, Math.max(clock.now(), state.since + 1));
      if (resume && config.cache !== "off") await next.cache.subscribe();
      await state.controller.reclaim();
      const pending = inactive[config.store];
      if (pending) {
        for (const [key, { version }] of pending) await next[config.store].invalidate(key, version);
        pending.clear();
      }
      const old = state;
      state = next;
      await dispose(old);
      return structuredClone(state.config);
    } catch (error) {
      if (next) await dispose(next);
      throw error;
    } finally {
      switching = false;
      if (resume) schedule();
    }
  }

  const runtime = {
    register: app => register(app, runtime, { env, dashboard, context, runs }),
    getConfig: () => structuredClone(state.config), getSnapshot,
    applyConfig: input => switchTo(input, false), reset: () => switchTo(state.config, true),
    hot: () => state.controller.hot(), routes: () => state.controller.snapshot(),
    dropNext: id => state.cache.dropNext(id), afterCommit, withdraw,
    pending: () => Array.from(retries.values()).flat(),
    async resolve(input) {
      const current = state;
      const sample = current.metrics.begin(clock.now());
      let error = true;
      try {
        const link = await resolve(current, input, sample);
        error = false;
        return link;
      } finally {
        current.metrics.finish(sample, clock.now(), error);
      }
    },
    start, stop, tick,
    async close() {
      await stop();
      runs.close();
      await dispose(state);
      await dashboard.close();
    }
  };
  return runtime;
}

module.exports = { createRuntime };
