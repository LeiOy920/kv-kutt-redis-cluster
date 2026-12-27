const Redis = require("ioredis");
const { createKvError, ERROR_CODES } = require("../../contracts");
const { createMapping } = require("./mapping");
const { masters, parseSlots, nodeClients, createSampler } = require("./metrics");

function slotFor(key) {
  if (typeof key !== "string") throw createKvError("INVALID", "Expected a string key");
  const start = key.indexOf("{");
  const end = key.indexOf("}", start + 1);
  const value = start >= 0 && end > start + 1 ? key.slice(start + 1, end) : key;
  let crc = 0;
  for (const byte of Buffer.from(value)) {
    crc ^= byte << 8;
    for (let bit = 0; bit < 8; bit++) {
      crc = ((crc << 1) ^ (crc & 0x8000 ? 0x1021 : 0)) & 0xffff;
    }
  }
  return crc % 16384;
}

function connectCluster(env) {
  const nodes = (env.KV_CLUSTER_NODES || "").split(",").map(endpoint => {
    const parts = /^([^\s:]+):(\d+)$/.exec(endpoint.trim());
    if (!parts || +parts[2] < 1 || +parts[2] > 65535) {
      throw createKvError("INVALID", "Expected KV_CLUSTER_NODES as host:port,...");
    }
    return { host: parts[1], port: +parts[2] };
  });
  return new Redis.Cluster(nodes, {
    lazyConnect: true, enableOfflineQueue: false, maxRedirections: 3,
    // Keep INFO available when the cluster is down. Mapping commands then
    // report CLUSTERDOWN instead of waiting for a healthy cluster to connect.
    enableReadyCheck: false,
    slotsRefreshInterval: 5000, slotsRefreshTimeout: 800,
    redisOptions: {
      password: env.KV_CLUSTER_PASSWORD || undefined,
      connectTimeout: 800, commandTimeout: 1500, maxRetriesPerRequest: 1,
      autoResendUnfulfilledCommands: false
    }
  });
}

function createCluster({ config, deps = {} } = {}) {
  const clock = deps.clock ?? Date;
  const client = deps.client ?? connectCluster(deps.env ?? process.env);
  const sample = createSampler(clock);
  let table, loading, connecting, closed = false;
  let lastTopology;

  function invalidateTable() { table = undefined; }
  // ioredis normally follows MOVED internally and emits refresh afterwards.
  client.on?.("refresh", invalidateTable);
  client.on?.("error", invalidateTable);

  async function command(send) {
    if (closed) throw createKvError("UNAVAILABLE", "Cluster closed");
    try {
      if (!deps.client && client.status !== "ready") {
        if (client.status === "wait") {
          connecting = client.connect().finally(() => { connecting = undefined; });
        }
        if (connecting) await connecting;
        if (client.status !== "ready") throw createKvError("UNAVAILABLE", "Cluster reconnecting");
      }
      return await send();
    } catch (cause) {
      if (Object.hasOwn(ERROR_CODES, cause.code)) throw cause;
      if (/MOVED|CLUSTERDOWN/.test(cause.message)) invalidateTable();
      const code = cause.code === "ETIMEDOUT" || /timed? ?out/i.test(cause.message) ? "TIMEOUT" : "UNAVAILABLE";
      throw createKvError(code, "Redis Cluster request failed", cause);
    }
  }

  async function loadSlots() {
    const supplied = deps.slotTable;
    const data = typeof supplied === "function" ? await supplied() : supplied ?? await client.cluster("SLOTS");
    return Array.isArray(data) ? parseSlots(data) : data;
  }

  async function topology() {
    if (closed) throw createKvError("UNAVAILABLE", "Cluster closed");
    if (table) return table;
    if (!loading) {
      loading = command(loadSlots).then(value => (table = value)).finally(() => { loading = undefined; });
    }
    return loading;
  }

  async function nodes() {
    if (closed) throw createKvError("UNAVAILABLE", "Cluster closed");
    if (deps.nodes) return deps.nodes;
    try {
      lastTopology = await topology();
    } catch {
      // The last endpoints are only for probing, never for routing after MOVED.
      if (!lastTopology) return {};
    }
    return nodeClients(lastTopology, client.nodes?.("all") ?? []);
  }

  return {
    ...createMapping((...args) => command(() => client.eval(...args)), clock, deps.bench),

    async getSlotOwner(key) {
      const slot = slotFor(key);
      const current = await topology();
      if (current.getSlotOwner) return current.getSlotOwner(key);
      const owner = current.ranges.find(range => range.start <= slot && slot <= range.end);
      if (!owner) throw createKvError("UNAVAILABLE", "Unassigned slot");
      return { slot, nodeId: owner.nodeId };
    },

    async refreshSlots() {
      invalidateTable();
      await topology();
    },

    async getMasterNodes() {
      const pool = await nodes();
      return Promise.all(masters.map(async nodeId => {
        let healthy = false;
        try { healthy = await pool[nodeId]?.ping() === "PONG"; } catch { /* unreachable */ }
        return { nodeId, role: "master", healthy };
      }));
    },

    async collectClusterMetrics() { return sample(await nodes()); },

    async close() {
      if (closed) return;
      closed = true;
      client.off?.("refresh", invalidateTable);
      client.off?.("error", invalidateTable);
      // Cluster.disconnect also tears down the per-node pool and refresh timer.
      for (const node of new Set(Object.values(deps.nodes ?? {}))) node?.disconnect?.();
      client.disconnect?.();
    }
  };
}

module.exports = { createCluster };
