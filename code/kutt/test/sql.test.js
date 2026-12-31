const { test, before, after } = require("node:test");
const assert = require("node:assert/strict");
const path = require("node:path");
const db = require("./sqlite");
const kv = require("../server/kv");
const query = require("../server/queries");
const domains = require("../server/handlers/domains.handler");
const users = require("../server/handlers/users.handler");
const links = require("../server/handlers/links.handler");
const queue = require("../server/queues");
const { buildLinkKey, validateCommitEvent } = require("../../contracts");
const { bumpVersions } = require("../server/kv/sql");

const events = [];
const afterCommit = kv.afterCommit;
kv.afterCommit = async (...args) => {
  const event = await afterCommit(...args);
  events.push(validateCommitEvent(event));
  return event;
};
const target = "https://example.org/destination";
const create = (address, data) => query.link.create({ address, target, ...data });
const read = (address, domain = null) => kv.sql.readLinkWithVersion(domain, address);
const response = {
  status() { return this; }, send(value) { return value; },
  redirect(url) { return url; }, render(view) { return view; }
};
async function owner(name) {
  const [row] = await db("users").insert({ email: name + "@example.org", password: "test" }, "*");
  return row;
}

before(async () => {
  await db.migrate.latest(require("../knexfile").migrations);
  await owner("admin");
});
after(async () => {
  await kv.close();
  await db.destroy();
});

test("Knex locates Kutt migrations independently of the caller's working directory", () => {
  assert.equal(require("../knexfile").migrations.directory, path.resolve(__dirname, "../server/migrations"));
});

test("migration, create, update, rename, ban, delete and recreate retain per-key floors", async () => {
  assert.ok(await db.schema.hasTable("kv_key_versions"));
  await db("links").insert({ address: "legacy", target });
  assert.equal((await read("legacy")).version, 0);
  const { id } = await create("abc");
  assert.equal((await read("abc")).version, 1);
  await query.link.update({ id }, { target: target + "2" });
  assert.equal((await read("abc")).link.target, target + "2");
  await query.link.update({ id }, { address: "xyz" });
  assert.deepEqual(events.at(-1).keys, [
    { key: "link:default:abc", version: 3 }, { key: "link:default:xyz", version: 1 }
  ]);
  assert.deepEqual(await read("abc"), { link: null, version: 3 });
  await query.link.update({ id }, { banned: true });
  await query.link.remove({ id });
  assert.deepEqual(await read("xyz"), { link: null, version: 3 });
  await create("abc");
  assert.equal((await read("abc")).version, 4);
  assert.deepEqual(events.slice(-6).map(e => e.op), ["create", "update", "rename", "ban", "delete", "create"]);
});

test("transaction failure rolls back both link and floor and emits nothing", async () => {
  const count = events.length;
  await db.raw(`CREATE TRIGGER abort_version AFTER INSERT ON kv_key_versions
    WHEN NEW.key = 'link:default:rollback' BEGIN SELECT RAISE(ABORT, 'forced'); END`);
  await assert.rejects(create("rollback"), /forced/);
  assert.deepEqual(await read("rollback"), { link: null, version: 0 });
  await assert.rejects(db.transaction(async trx => {
    await bumpVersions(trx, ["link:default:abc"]);
    throw Error("rollback");
  }), /rollback/);
  assert.equal((await read("abc")).version, 4);
  assert.equal(events.length, count);
});

test("expiry only deletes the captured set and bumps all affected keys", async () => {
  for (const address of ["old1", "old2"]) await create(address, { expire_in: "2020-01-01 00:00:00" });
  await query.link.batchRemove({ expire_in: ["<", "2021-01-01 00:00:00"] });
  assert.equal(events.at(-1).op, "expire");
  assert.equal(events.at(-1).keys.length, 2);
  for (const address of ["old1", "old2"]) assert.deepEqual(await read(address), { link: null, version: 2 });
  assert.ok((await read("abc")).link);
});

test("domain ownership removal retains domain_id, reassignment bumps both, admin ban/delete cover children", async () => {
  const user = await owner("domain");
  const domain = await query.domain.add({ address: "custom.test", user_id: user.id });
  const link = await create("tenant", { domain_id: domain.id });
  await domains.remove({ params: { id: domain.uuid }, user }, response);
  assert.equal((await read("tenant", domain.id)).version, 2);
  assert.equal((await read("tenant")).version, 0);
  assert.equal((await db("domains").where({ id: domain.id }).first()).user_id, null);
  await query.link.update({ id: link.id }, { domain_id: null });
  assert.deepEqual(events.at(-1).keys.map(item => item.key), [buildLinkKey(domain.id, "tenant"), "link:default:tenant"]);
  await query.link.update({ id: link.id }, { domain_id: domain.id });
  const params = { id: domain.id };
  await domains.ban({ params, user: { id: 1 }, body: { links: true } }, response);
  assert.ok((await read("tenant", domain.id)).link.banned);
  await domains.removeAdmin({ params, query: { links: true } }, response);
  assert.deepEqual(await read("tenant", domain.id), { link: null, version: 6 });
});

test("user ban and both deletion handlers collect keys before FK cascade", async () => {
  for (const admin of [true, false]) {
    const user = await owner("cascade" + admin);
    const params = { id: user.id };
    for (const suffix of ["a", "b"]) await create(suffix + admin, { user_id: user.id });
    await users.ban({ params, user: { id: 1 }, body: { links: true } }, response);
    assert.equal(events.at(-1).op, "ban");
    assert.ok((await read("a" + admin)).link.banned);
    if (admin) await users.removeByAdmin({ params }, response);
    else await users.remove({ user }, response);
    assert.equal(events.at(-1).op, "delete");
    assert.equal(events.at(-1).keys.length, 2);
    assert.deepEqual(await read("a" + admin), { link: null, version: 3 });
  }
});

test("redirect preserves domain homepage, isolation, preview, protection, ban, expiry and visit queue", async t => {
  const domain = await query.domain.add({ address: "other.test", homepage: "https://example.org/home" });
  await create("same", { user_id: 1 });
  await create("same", { domain_id: domain.id, target: target + "2" });
  await create("protected1", { password: "correct" });
  await create("expired", { expire_in: "2021-02-03 10:00:00" });
  const banned = await create("blocked");
  await query.link.update({ id: banned.id }, { banned: true });
  const add = t.mock.method(queue.visit, "add", () => {});
  function redirect(id, host = "kutt.test", extra = {}) {
    return links.redirect({
      params: { id }, path: "/" + id, headers: { host, "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36", ...extra },
      get: () => null
    }, response);
  }
  assert.equal(await redirect("same"), target);
  assert.equal(await redirect("same"), target);
  assert.equal(await redirect("same", "other.test"), target + "2");
  assert.equal(await redirect("missing", "other.test"), domain.homepage);
  assert.equal(await redirect("missing"), "/404");
  assert.equal(await redirect("expired"), "/404");
  assert.equal(await redirect("blocked"), "/banned");
  const render = t.mock.method(response, "render");
  await redirect("protected1+");
  assert.equal(render.mock.calls[0].arguments[0], "protected");
  assert.equal(await redirect("protected1", "kutt.test", {
    authorization: "Basic " + Buffer.from(":correct").toString("base64")
  }), target);
  assert.deepEqual(await redirect("same+"), { target });
  assert.equal(add.mock.callCount(), 2);
  assert.equal(add.mock.calls[1].arguments[0].link.user_id, 1);
});

test("paused read from the migrated database cannot refill v7 after an actual v8 commit", async t => {
  const { createRuntime } = require("../server/kv/runtime");
  const { createSql } = require("../server/kv/sql");
  const { createCluster, createCache, defaults } = require("../../contracts");
  const config = { ...defaults.config, cache: "lru" };
  const cluster = createCluster(), cache = createCache({ config });
  const paused = Promise.withResolvers(), resume = Promise.withResolvers();
  const runtime = createRuntime({ config, env: {}, deps: {
    cluster, factories: { createCache: () => cache },
    async readLinkWithVersion(domain, address) {
      const result = await sql.readLinkWithVersion(domain, address);
      paused.resolve(result);
      await resume.promise;
      return result;
    }
  } });
  t.after(() => runtime.close());
  const sql = createSql(db, runtime.afterCommit);
  const address = "race", key = buildLinkKey(null, address);
  const { id } = await sql.create({ address, target });
  for (let i = 2; i <= 7; i++) await sql.update({ id }, { target: target + i }, ["links.*"]);
  const slow = runtime.resolve({ address });
  assert.equal((await paused.promise).version, 7);
  await sql.update({ id }, { target: target + 8 }, ["links.*"]);
  assert.equal((await read(address)).version, 8);
  resume.resolve();
  await slow;
  assert.equal(cache.getLocal(key), null);
  assert.equal(await cluster.read(key), null);
  assert.equal((await runtime.resolve({ address })).target, target + 8);
  assert.equal((await cluster.read(key)).version, 8);
  assert.equal(cache.getLocal(key).version, 8);
});
