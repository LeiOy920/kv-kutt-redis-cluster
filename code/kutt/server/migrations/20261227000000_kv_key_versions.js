exports.up = knex => knex.schema.createTable("kv_key_versions", table => {
  table.text("key").primary();
  table.bigInteger("version").notNullable().defaultTo(0);
  table.timestamp("updated_at").defaultTo(knex.fn.now());
});

exports.down = knex => knex.schema.dropTable("kv_key_versions");
