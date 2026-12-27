const { createKvError } = require("../../contracts");

const masters = ["m1", "m2", "m3"];
const nodeIds = [...masters, "r1", "r2", "r3"];

// Redis may split a master's slots across multiple non-contiguous ranges.
// Number each distinct master only once, at its first slot.
function parseSlots(rows) {
  const owners = new Map();
  const endpoints = new Map();
  const ranges = [];
  let next = 0;
  for (const [start, end, master, replica] of [...rows].sort((a, b) => a[0] - b[0])) {
    if (start !== next || !Number.isInteger(end) || end < start || !master) {
      throw createKvError("UNAVAILABLE", "Incomplete cluster slot table");
    }
    const identity = master[2] || master[0] + ":" + master[1];
    if (!owners.has(identity)) owners.set(identity, owners.size + 1);
    const index = owners.get(identity);
    endpoints.set("m" + index, master);
    if (replica) endpoints.set("r" + index, replica);
    ranges.push({ start, end, nodeId: "m" + index });
    next = end + 1;
  }
  if (next !== 16384 || owners.size !== 3) {
    throw createKvError("UNAVAILABLE", "Expected three masters covering all 16384 slots");
  }
  return { ranges, endpoints };
}

// Reuse ioredis' per-node connections. A missing replica in CLUSTER SLOTS
// remains in the report even if ioredis has already dropped its connection.
function nodeClients(table, pool) {
  const byAddress = new Map(pool.map(node => [node.options.host + ":" + node.options.port, node]));
  const result = {};
  for (const [id, [host, port]] of table.endpoints ?? []) {
    result[id] = byAddress.get(host + ":" + port);
  }
  return result;
}

function numberField(section, pattern) {
  const n = Number(pattern.exec(section)?.[1]);
  return Number.isSafeInteger(n) ? n : null;
}

function hmgetCalls(stats) {
  if (!/^# Commandstats\b/m.test(stats)) return null;
  // Redis omits commands that have never run, including HMGET on idle replicas.
  if (!/^cmdstat_hmget:/m.test(stats)) return 0;
  return numberField(stats, /^cmdstat_hmget:calls=(\d+)(?:,|$)/m);
}

function createSampler(clock) {
  const previous = new Map();

  async function sample(nodeId, client) {
    const master = nodeId.startsWith("m");
    const row = {
      nodeId, role: master ? "master" : "replica", masterId: master ? null : "m" + nodeId.slice(1),
      healthy: false, readQps: null, usedBytes: null
    };
    try {
      if (!client) { previous.delete(nodeId); return row; }
      const [stats, memory] = await Promise.all([client.info("commandstats"), client.info("memory")]);
      const at = clock.now();
      const calls = hmgetCalls(stats);
      const last = previous.get(nodeId);
      if (calls !== null && last?.client === client && last.calls !== null &&
          calls >= last.calls && at > last.at) {
        row.readQps = (calls - last.calls) * 1000 / (at - last.at);
      }
      previous.set(nodeId, { client, calls, at });
      row.usedBytes = numberField(memory, /^used_memory:(\d+)$/m);
      row.healthy = true;
    } catch {
      previous.delete(nodeId);
    }
    return row;
  }

  return nodes => Promise.all(nodeIds.map(id => sample(id, nodes[id])));
}

module.exports = { masters, parseSlots, nodeClients, createSampler };
