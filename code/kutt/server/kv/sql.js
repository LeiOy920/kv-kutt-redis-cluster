const { buildLinkKey } = require("../../../contracts");

const keyOf = row => buildLinkKey(row.domain_id, row.address);
const versions = "kv_key_versions";

// Stable lock ordering and a single atomic UPSERT per batch. Rows survive link deletion.
async function bumpVersions(trx, keys) {
  const unique = [...new Set(keys)];
  const ordered = [...unique].sort();
  const result = new Map();
  for (let i = 0; i < ordered.length; i += 300) {
    const rows = await trx(versions)
      .insert(ordered.slice(i, i + 300).map(key => ({ key, version: 1 })))
      .onConflict("key").merge({
        version: trx.raw("?? + 1", [versions + ".version"]),
        updated_at: trx.fn.now()
      }).returning(["key", "version"]);
    for (const row of rows) result.set(row.key, Number(row.version));
  }
  return unique.map(key => ({ key, version: result.get(key) }));
}

function createSql(db, afterCommit) {
  function readLinkWithVersion(domainId, address) {
    const key = buildLinkKey(domainId, address);
    // One statement also gives a consistent snapshot under PostgreSQL READ COMMITTED.
    return db.transaction(async trx => {
      const row = await trx.from(trx.raw("(select 1 as anchor) as lookup"))
        .leftJoin("links", function() {
          this.onVal("links.address", address);
          if (domainId == null) this.onNull("links.domain_id");
          else this.onVal("links.domain_id", domainId);
        })
        .leftJoin("domains", "links.domain_id", "domains.id")
        .leftJoin(versions, function() { this.onVal(versions + ".key", key); })
        .first("links.*", "domains.address as domain", versions + ".version");
      const { version, ...link } = row;
      return { link: link.id == null ? null : link, version: Number(version ?? 0) };
    });
  }

  async function mutate(work) {
    const { value, op, keys } = await db.transaction(async trx => {
      const { value, op, rows } = await work(trx);
      return { value, op, keys: await bumpVersions(trx, rows.map(keyOf)) };
    });
    if (keys.length) await afterCommit(op, keys);
    return value;
  }

  function collect(trx, match) {
    const query = trx("links").orderBy("id").forUpdate();
    for (const [field, value] of Object.entries(match)) {
      query.andWhere(field, ...(Array.isArray(value) ? value : [value]));
    }
    return query;
  }

  function create(data) {
    return mutate(async trx => {
      const [link] = await trx("links").insert(data, "*");
      return { op: "create", rows: [link], value: link };
    });
  }

  function update(match, changes, selectable) {
    return mutate(async trx => {
      const before = await collect(trx, match).select("id", "address", "domain_id");
      const ids = before.map(row => row.id);
      await trx("links").whereIn("id", ids).update(changes);
      const after = await trx("links").whereIn("links.id", ids).select(selectable)
        .leftJoin("domains", "links.domain_id", "domains.id").orderBy("links.id");
      const renamed = before.some((row, i) => keyOf(row) !== keyOf(after[i]));
      const op = renamed ? "rename" : changes.banned ? "ban" : "update";
      return { op, rows: before.concat(after), value: after };
    });
  }

  function remove(match, batch = false) {
    return mutate(async trx => {
      const query = collect(trx, match);
      const rows = await (batch ? query.select("id", "address", "domain_id") : query.limit(1));
      if (rows.length) await trx("links").whereIn("id", rows.map(row => row.id)).del();
      const value = rows.length ? { isRemoved: true, link: rows[0] }
        : { isRemoved: false, error: "Could not find the link.", link: null };
      return { op: batch ? "expire" : "delete", rows, value };
    });
  }

  // Lock the parent before enumerating children so a concurrent FK insert cannot
  // slip between the scan and a cascading DELETE. Domain ownership is independent.
  function parent(table, id, changes, changeLinks = false) {
    return mutate(async trx => {
      const target = trx(table).where({ id });
      const owner = await target.clone().forUpdate().first();
      if (!owner) return { rows: [], value: null };
      const foreignKey = table === "users" ? "user_id" : "domain_id";
      const rows = await collect(trx, { [foreignKey]: id }).select("id", "address", "domain_id");
      const links = trx("links").whereIn("id", rows.map(row => row.id));
      if (!changes) {
        if (changeLinks && table === "domains") await links.del();
        await target.del();
        return { op: "delete", rows, value: owner };
      }
      await target.update(changes);
      if (changeLinks) await links.update(changes);
      return { op: changes.banned ? "ban" : "update", rows, value: { ...owner, ...changes } };
    });
  }

  return { create, update, remove, parent, readLinkWithVersion };
}

module.exports = { bumpVersions, createSql };
