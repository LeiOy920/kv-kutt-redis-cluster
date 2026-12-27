const { createRuntime } = require("./runtime");
const { createSql } = require("./sql");
const knex = require("../knex");
const env = require("../env");
const redis = require("../redis");
const utils = require("../utils");

const sql = createSql(knex, (op, keys) => runtime.afterCommit(op, keys));
const runtime = createRuntime({ deps: { readLinkWithVersion: sql.readLinkWithVersion } });

async function changeParent(table, id, changes, changeLinks) {
  const update = changes && { ...changes, updated_at: utils.dateToUTC(new Date()) };
  const row = await sql.parent(table, id, update, changeLinks);
  if (row && env.REDIS_ENABLED) {
    const remove = table === "users" ? redis.remove.user : redis.remove.domain;
    await remove(row).catch(() => console.warn("Kutt parent cache invalidation failed"));
  }
  return row;
}

module.exports = Object.assign(runtime, { sql, changeParent });
