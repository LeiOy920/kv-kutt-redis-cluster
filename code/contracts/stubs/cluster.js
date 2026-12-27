const { defaults, createKvError, getPrimaryKey, validateEntry } = require("../validation");
const table = require("../fixtures/slot-table.json");

function slotFor(key) {
  // Redis CRC16/XMODEM. Only the first brace pair can supply a nonempty tag.
  const start = key.indexOf("{");
  const end = key.indexOf("}", start + 1);
  const value = start >= 0 && end > start + 1 ? key.slice(start + 1, end) : key;
  let crc = 0;
  for (const byte of Buffer.from(value)) {
    crc ^= byte << 8;
    for (let i = 0; i < 8; i++) {
      crc = ((crc << 1) ^ (crc & 0x8000 ? 0x1021 : 0)) & 0xffff;
    }
  }
  return crc % 16384;
}

function createFakeSlotTable() {
  const { ranges, samples } = structuredClone(table);
  return {
    ranges, samples,
    getSlotOwner(key) {
      const slot = slotFor(key);
      const owner = ranges.find(range => range.start <= slot && range.end >= slot);
      if (!owner) throw createKvError("UNAVAILABLE", "Unassigned slot");
      return { slot, nodeId: owner.nodeId };
    }
  };
}

function createCluster({ deps = {} } = {}) {
  const clock = deps.clock ?? Date;
  const slots = deps.slotTable ?? createFakeSlotTable();
  const records = new Map();
  const masters = slots.ranges.map(({ nodeId }) => ({ nodeId, role: "master", healthy: true }));

  // Keep a version floor even when the value has expired. No await inside a mutation.
  function current(key, now) {
    const record = records.get(key);
    if (!record || now >= record.guardUntil) {
      records.delete(key);
      return null;
    }
    if (now >= record.until) record.entry = null;
    return record;
  }

  return {
    async getSlotOwner(key) { return slots.getSlotOwner(key); },
    async getMasterNodes() { return structuredClone(masters); },
    async read(key) { return structuredClone(current(key, clock.now())?.entry ?? null); },
    remainingTtlMs(key) {
      getPrimaryKey(key);
      const now = clock.now();
      const record = current(key, now);
      return record?.entry ? record.until - now : 0;
    },
    // Cooling is not a SQL mutation. Retain the version so reheating at the same version works.
    discardCopy(key, version) {
      if (getPrimaryKey(key) === key) throw createKvError("INVALID", "Expected a copy");
      if (version !== undefined && (!Number.isSafeInteger(version) || version < 0)) {
        throw createKvError("INVALID", "Invalid version");
      }
      const record = current(key, clock.now());
      if (!record || (version !== undefined && version < record.version)) return false;
      const active = !!record.entry;
      record.entry = null;
      return active;
    },
    async writeIfFresh(key, entry, ttlMs) {
      validateEntry(entry);
      if (getPrimaryKey(key) !== entry.key) throw createKvError("INVALID", "Wrong physical key");
      const now = clock.now();
      const until = Math.min(entry.expiresAt ?? Infinity, now + Math.min(ttlMs, defaults.cluster.maxTtlMs));
      if (!Number.isSafeInteger(ttlMs) || until <= now || entry.link.banned || entry.link.password ||
          entry.version < current(key, now)?.version) return false;
      records.set(key, {
        entry: structuredClone(entry), version: entry.version, until,
        guardUntil: now + defaults.cluster.versionGuardMs
      });
      return true;
    },
    async invalidate(key, version) {
      if (!Number.isSafeInteger(version) || version < 0) throw createKvError("INVALID", "Invalid version");
      const now = clock.now();
      if (version <= current(key, now)?.version) return false;
      records.set(key, { version, entry: null, until: now, guardUntil: now + defaults.cluster.versionGuardMs });
      return true;
    },
    async collectClusterMetrics() {
      return masters.flatMap(({ nodeId, healthy }) => {
        const missing = { healthy, readQps: null, usedBytes: null };
        return [
          { nodeId, role: "master", masterId: null, ...missing },
          { nodeId: "r" + nodeId.slice(1), role: "replica", masterId: nodeId, ...missing }
        ];
      });
    },
    async close() { records.clear(); }
  };
}

module.exports = { createCluster, createFakeSlotTable };
