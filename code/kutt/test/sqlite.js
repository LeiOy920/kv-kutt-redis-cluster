// Prefer Kutt's pinned native driver. On Node 24 without its binary, adapt
// only the binding surface Knex uses, retaining the real SQLite database.
const Driver = require("better-sqlite3");
try {
  new Driver(":memory:").close();
} catch (error) {
  if (!/bindings file|NODE_MODULE_VERSION/.test(error.message)) throw error;
  const { DatabaseSync } = require("node:sqlite");
  require.cache[require.resolve("better-sqlite3")].exports = class {
    constructor(file) { this.db = new DatabaseSync(file); }
    prepare(sql) {
      const statement = this.db.prepare(sql);
      return {
        reader: statement.columns().length > 0,
        all: bindings => statement.all(...bindings).map(row => ({ ...row })),
        run: bindings => statement.run(...bindings)
      };
    }
    close() { this.db.close(); }
  };
}

Object.assign(process.env, {
  DB_CLIENT: "better-sqlite3", DB_FILENAME: ":memory:", REDIS_ENABLED: "false",
  JWT_SECRET: "test-only", KV_EXPERIMENT_MODE: "1", KV_USE_REAL_MODULES: "0",
  KV_INSTANCE_ID: "A", KV_STORE: "cluster", DEFAULT_DOMAIN: "kutt.test"
});

const db = require("../server/knex");
module.exports = db;
