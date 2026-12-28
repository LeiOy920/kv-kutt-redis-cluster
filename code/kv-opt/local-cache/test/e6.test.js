"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const http = require("node:http");
const { once } = require("node:events");
const { spawn } = require("node:child_process");
const {
  defaults,
  buildLinkKey,
  validateConfig,
  validateEntry,
  createCluster,
  createFakeBus
} = require("../../../contracts");
const bench = require("../../../contracts/bench");
const { createCache } = require("..");
const { runE6 } = require("../e6");

const ADMIN_TOKEN = "e6-admin-token";
const INTERNAL_TOKEN = "e6-internal-token";
const API_KEY = "e6-api-key";

async function startDualClusterHarness(initialConfig) {
  const bus = createFakeBus();
  const cluster = createCluster();
  const dbLinks = new Map();
  const keyVersions = new Map();
  let nextId = 1;

  for (const rank of [1, 2, 3]) {
    const address = "k" + String(rank).padStart(6, "0");
    dbLinks.set(address, {
      id: nextId++,
      uuid: "uuid-" + address,
      address,
      target: defaults.experiment.targetPrefix + address,
      domain_id: null,
      domain: null,
      banned: false,
      password: null,
      expire_in: null
    });
    keyVersions.set(buildLinkKey(null, address), 1);
  }

  function bumpVersion(key) {
    const next = (keyVersions.get(key) ?? 0) + 1;
    keyVersions.set(key, next);
    return next;
  }

  function expiryMs(value) {
    if (value == null) return null;
    const t = new Date(value).getTime();
    return Number.isFinite(t) ? t : null;
  }

  const instances = {};
  const servers = {};
  const urls = {};

  async function createInstance(id) {
    let config = structuredClone(validateConfig(initialConfig));
    let cache = createCache({ config, deps: { bus } });
    if (config.cache !== "off") await cache.subscribe();
    let l1Hits = 0;
    let l1Misses = 0;

    async function rebuild(nextConfig, bumpRevision) {
      validateConfig(nextConfig);
      const updated = {
        ...structuredClone(nextConfig),
        revision: bumpRevision ? config.revision + 1 : config.revision
      };
      const nextCache = createCache({ config: updated, deps: { bus } });
      if (updated.cache !== "off") await nextCache.subscribe();
      const prevCache = cache;
      config = updated;
      cache = nextCache;
      l1Hits = 0;
      l1Misses = 0;
      await prevCache.close();
      return structuredClone(config);
    }

    async function afterCommit(op, keys, requestedEventId) {
      const event = {
        eventId: requestedEventId || `${id}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
        op,
        source: id,
        committedAt: Date.now(),
        keys
      };
      cache.invalidate(event);
      for (const item of keys) {
        await cluster.invalidate(item.key, item.version);
      }
      await cache.publish(event);
      return event;
    }

    async function resolveLink(address) {
      const key = buildLinkKey(null, address);
      const localEnabled = config.store === "cluster" && config.cache !== "off";
      const now = Date.now();
      if (localEnabled) {
        const hit = cache.getLocal(key, now);
        if (hit && !hit.link.banned && !hit.link.password && (hit.expiresAt === null || hit.expiresAt > now)) {
          l1Hits++;
          return hit.link;
        }
        l1Misses++;
      }

      const gen = cache.generation();
      if (config.store === "cluster") {
        const cached = await cluster.read(key);
        if (cached && !cached.link.banned && !cached.link.password) {
          if (localEnabled && gen === cache.generation()) {
            cache.putLocal(key, cached, { now: Date.now(), level: 1 });
          }
          return cached.link;
        }
      }

      const row = dbLinks.get(address) ?? null;
      const version = keyVersions.get(key) ?? 0;
      if (!row) return null;
      const expiresAt = expiryMs(row.expire_in);
      if (expiresAt !== null && expiresAt <= Date.now()) return null;

      if (config.store === "cluster" && !row.banned && !row.password) {
        const entry = validateEntry({
          key,
          version,
          expiresAt,
          link: {
            id: row.id,
            uuid: row.uuid,
            domain_id: row.domain_id,
            address: row.address,
            target: row.target,
            domain: row.domain,
            expire_in: row.expire_in,
            banned: false
          }
        });
        const ttl = Math.min(defaults.cluster.maxTtlMs, (expiresAt ?? Infinity) - Date.now());
        const ok = await cluster.writeIfFresh(key, entry, ttl);
        if (ok && localEnabled && gen === cache.generation()) {
          cache.putLocal(key, entry, { now: Date.now(), level: 1 });
        }
      }
      return structuredClone(row);
    }

    instances[id] = {
      getConfig: () => structuredClone(config),
      applyConfig: next => rebuild(next, true),
      reset: () => rebuild(config, false),
      getSnapshot: () => ({
        instanceId: id,
        revision: config.revision,
        l1: { hits: l1Hits, misses: l1Misses, size: cache.stats().size },
        totals: { l1Hits, l1Misses }
      }),
      close: () => cache.close()
    };

    const server = http.createServer(async (req, res) => {
      const parsedUrl = new URL(req.url, "http://127.0.0.1");
      const pathname = parsedUrl.pathname;
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const rawBody = Buffer.concat(chunks).toString("utf8");
      const body = rawBody ? JSON.parse(rawBody) : {};

      const sendJson = (code, payload) => {
        res.statusCode = code;
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify(payload));
      };

      // Internal control endpoints used by bench.js (reset, drop-next)
      if (pathname === defaults.paths.reset && req.method === "POST") {
        if (req.headers["x-kv-internal-token"] !== INTERNAL_TOKEN) return sendJson(403, { error: "forbidden" });
        return sendJson(200, await instances[id].reset());
      }
      if (pathname === defaults.paths.dropNext && req.method === "POST") {
        if (req.headers["x-kv-internal-token"] !== INTERNAL_TOKEN) return sendJson(403, { error: "forbidden" });
        cache.dropNext(body.eventId);
        return sendJson(200, { armed: true });
      }
      if (pathname === defaults.paths.config && req.method === "GET") {
        return sendJson(200, instances[id].getConfig());
      }
      if (pathname === defaults.paths.metrics && req.method === "GET") {
        return sendJson(200, instances[id].getSnapshot());
      }

      // Management API endpoints used by bench.mutate
      if (pathname.startsWith("/api/v2/links")) {
        if (req.headers["x-api-key"] !== API_KEY) {
          return sendJson(401, { error: "unauthorized" });
        }
        const reqEventId = req.headers["x-kv-event-id"];
        const setCommitHeader = event => {
          res.setHeader("X-KV-Commit", Buffer.from(JSON.stringify(event)).toString("base64url"));
        };

        if (req.method === "GET" && pathname === "/api/v2/links") {
          const search = parsedUrl.searchParams.get("search") || "";
          const list = [...dbLinks.values()].filter(l => l.address.includes(search));
          return sendJson(200, { total: list.length, data: list });
        }

        if (req.method === "POST" && pathname === "/api/v2/links") {
          const address = body.customurl;
          const record = {
            id: nextId++,
            uuid: "uuid-" + address + "-" + nextId,
            address,
            target: body.target,
            domain_id: null,
            domain: null,
            banned: false,
            password: body.password || null,
            expire_in: body.expire_in || null
          };
          dbLinks.set(address, record);
          const key = buildLinkKey(null, address);
          const event = await afterCommit("create", [{ key, version: bumpVersion(key) }], reqEventId);
          setCommitHeader(event);
          return sendJson(201, record);
        }

        const banMatch = /^\/api\/v2\/links\/admin\/ban\/([a-zA-Z0-9_-]+)$/.exec(pathname);
        if (req.method === "POST" && banMatch) {
          const record = [...dbLinks.values()].find(l => l.uuid === banMatch[1]);
          record.banned = true;
          const key = buildLinkKey(null, record.address);
          const event = await afterCommit("ban", [{ key, version: bumpVersion(key) }], reqEventId);
          setCommitHeader(event);
          return sendJson(200, { message: "banned" });
        }

        const idMatch = /^\/api\/v2\/links\/([a-zA-Z0-9_-]+)$/.exec(pathname);
        if (idMatch) {
          const record = [...dbLinks.values()].find(l => l.uuid === idMatch[1]);
          if (!record) return sendJson(404, { error: "not found" });

          if (req.method === "PATCH") {
            if (body.address && body.address !== record.address) {
              const oldKey = buildLinkKey(null, record.address);
              const newKey = buildLinkKey(null, body.address);
              dbLinks.delete(record.address);
              record.address = body.address;
              dbLinks.set(record.address, record);
              const event = await afterCommit(
                "rename",
                [
                  { key: oldKey, version: bumpVersion(oldKey) },
                  { key: newKey, version: bumpVersion(newKey) }
                ],
                reqEventId
              );
              setCommitHeader(event);
              return sendJson(200, record);
            }
            record.target = body.target;
            const key = buildLinkKey(null, record.address);
            const event = await afterCommit("update", [{ key, version: bumpVersion(key) }], reqEventId);
            setCommitHeader(event);
            return sendJson(200, record);
          }

          if (req.method === "DELETE") {
            dbLinks.delete(record.address);
            const key = buildLinkKey(null, record.address);
            const event = await afterCommit("delete", [{ key, version: bumpVersion(key) }], reqEventId);
            setCommitHeader(event);
            return sendJson(200, { message: "deleted" });
          }
        }
      }

      if (req.method === "GET" && /^\/[^/]+$/.test(pathname)) {
        const address = decodeURIComponent(pathname.slice(1));
        const link = await resolveLink(address);
        if (!link) {
          res.statusCode = 302;
          res.setHeader("Location", "/404");
          return res.end();
        }
        if (link.banned) {
          res.statusCode = 302;
          res.setHeader("Location", "/banned");
          return res.end();
        }
        if (link.password) {
          res.statusCode = 200;
          return res.end("password-required");
        }
        res.statusCode = 302;
        res.setHeader("Location", link.target);
        return res.end();
      }

      res.statusCode = 404;
      res.end("not found");
    });

    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    servers[id] = server;
    urls[id] = `http://127.0.0.1:${server.address().port}`;
  }

  await createInstance("A");
  await createInstance("B");

  return {
    instances: [urls.A, urls.B],
    runtimes: instances,
    dbLinks,
    async applyConfig(nextConfig) {
      for (const id of ["A", "B"]) {
        await instances[id].applyConfig(nextConfig);
      }
    },
    async close() {
      for (const id of ["A", "B"]) {
        servers[id]?.close();
        await instances[id]?.close();
      }
      await cluster.close();
    }
  };
}

test("e6.js evaluates all 6 scenarios (ttl/pubsub/hybrid x normal/drop) and outputs valid CSV + JSON", async t => {
  const prevEnv = {
    KV_EXPERIMENT_MODE: process.env.KV_EXPERIMENT_MODE,
    KV_ADMIN_TOKEN: process.env.KV_ADMIN_TOKEN,
    KV_INTERNAL_TOKEN: process.env.KV_INTERNAL_TOKEN,
    KV_API_KEY: process.env.KV_API_KEY
  };
  Object.assign(process.env, {
    KV_EXPERIMENT_MODE: "1",
    KV_ADMIN_TOKEN: ADMIN_TOKEN,
    KV_INTERNAL_TOKEN: INTERNAL_TOKEN,
    KV_API_KEY: API_KEY
  });

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "kv-t4-e6-"));
  const initialConfig = {
    ...defaults.config,
    cache: "lru",
    invalidation: "ttl",
    ttlMs: 120
  };
  const harness = await startDualClusterHarness(initialConfig);

  t.after(async () => {
    await harness.close();
    fs.rmSync(tmpRoot, { recursive: true, force: true });
    for (const [k, v] of Object.entries(prevEnv)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  });

  const scenarios = [
    { group: "A", invalidation: "ttl", loss: "normal", expectUnrecovered: false, expectStale: true },
    { group: "A", invalidation: "ttl", loss: "drop", expectUnrecovered: false, expectStale: true },
    { group: "B", invalidation: "pubsub", loss: "normal", expectUnrecovered: false, expectStale: false },
    { group: "B", invalidation: "pubsub", loss: "drop", expectUnrecovered: true, expectStale: true },
    { group: "C", invalidation: "hybrid", loss: "normal", expectUnrecovered: false, expectStale: false },
    { group: "C", invalidation: "hybrid", loss: "drop", expectUnrecovered: false, expectStale: true }
  ];

  for (const item of scenarios) {
    const config = {
      ...defaults.config,
      cache: "lru",
      invalidation: item.invalidation,
      ttlMs: 120
    };
    await harness.applyConfig(config);
    await bench.reset({ instances: harness.instances });

    const runId = `test-E6-${item.group}-${item.loss}-r1`;
    const outDir = path.join(tmpRoot, runId);
    const plan = {
      runId,
      experiment: "E6",
      group: item.group,
      repeat: 1,
      mode: "local",
      seed: 42,
      datasetSize: 3,
      users: 2,
      readPct: 100,
      traffic: "zipf",
      alpha: 1.2,
      warmupSec: 0,
      durationSec: 1,
      instances: harness.instances,
      config,
      loss: item.loss,
      pollMs: 15,
      observationMs: 360
    };

    const summary = await runE6(plan, outDir);
    assert.equal(summary.status, "passed");
    assert.equal(summary.runId, runId);
    assert.equal(summary.metrics.unrecovered, item.expectUnrecovered);

    if (item.expectUnrecovered) {
      assert.equal(summary.metrics.staleRatio, 1);
      assert.ok(summary.limitations.includes("截至观察结束未恢复"));
    } else {
      assert.equal(summary.limitations.length, 0);
      if (item.expectStale) {
        assert.ok(summary.metrics.staleRatio > 0 && summary.metrics.staleRatio < 1);
        assert.ok(summary.metrics.maxStaleMs > 0 && summary.metrics.maxStaleMs <= 160);
      } else {
        assert.equal(summary.metrics.staleRatio, 0);
        assert.equal(summary.metrics.maxStaleMs, 0);
      }
    }

    // Verify reads.csv matches summary.json sample count and schema required by metrics.py
    const csvLines = fs
      .readFileSync(path.join(outDir, "reads.csv"), "utf8")
      .trim()
      .split("\n");
    assert.equal(
      csvLines[0],
      "eventId,committedAt,startMs,endMs,instanceId,version,status,classification"
    );
    assert.equal(csvLines.length - 1, summary.metrics.samples);
    for (const line of csvLines.slice(1)) {
      const cols = line.split(",");
      assert.equal(cols.length, 8);
      const committedAt = Number(cols[1]);
      const startMs = Number(cols[2]);
      const endMs = Number(cols[3]);
      assert.ok(startMs > committedAt, "pre-commit samples must be discarded");
      assert.ok(endMs >= startMs, "endMs must be >= startMs");
      assert.equal(cols[4], "B");
      assert.equal(cols[6], "302");
      assert.ok(["stale", "fresh"].includes(cols[7]));
    }

    // Verify non-overwrite protection
    await assert.rejects(() => runE6(plan, outDir), /already exist/);
  }

  // Also test CLI invocation via child_process (`node e6.js --plan ... --out ...`)
  const cliConfig = { ...defaults.config, cache: "lru", invalidation: "hybrid", ttlMs: 120 };
  await harness.applyConfig(cliConfig);
  await bench.reset({ instances: harness.instances });
  const cliDir = path.join(tmpRoot, "cli-E6-C-normal-r1");
  fs.mkdirSync(cliDir, { recursive: true });
  const cliPlanPath = path.join(cliDir, "plan.json");
  fs.writeFileSync(
    cliPlanPath,
    JSON.stringify({
      runId: "cli-E6-C-normal-r1",
      experiment: "E6",
      group: "C",
      repeat: 1,
      mode: "local",
      seed: 42,
      datasetSize: 3,
      users: 2,
      readPct: 100,
      traffic: "zipf",
      alpha: 1.2,
      warmupSec: 0,
      durationSec: 1,
      instances: harness.instances,
      config: cliConfig,
      loss: "normal",
      pollMs: 15,
      observationMs: 120
    })
  );
  const cliScript = path.resolve(__dirname, "../e6.js");
  function runCli(args) {
    return new Promise((resolve, reject) => {
      const child = spawn(process.execPath, [cliScript, ...args], {
        env: process.env,
        stdio: ["ignore", "pipe", "pipe"]
      });
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", chunk => { stdout += chunk; });
      child.stderr.on("data", chunk => { stderr += chunk; });
      child.on("error", reject);
      child.on("close", status => resolve({ status, stdout, stderr }));
    });
  }
  const proc = await runCli(["--plan", cliPlanPath, "--out", cliDir]);
  assert.equal(proc.status, 0, proc.stderr);
  assert.equal(JSON.parse(fs.readFileSync(path.join(cliDir, "summary.json"), "utf8")).status, "passed");

  // Missing arguments exit non-zero and report failure on stderr
  const badProc = await runCli([]);
  assert.notEqual(badProc.status, 0);
  assert.match(badProc.stderr, /Usage|failed/);
});

test("dual-instance real local-cache regression: update, rename, delete, ban, reverse B->A, and password bypass", async t => {
  const prevEnv = {
    KV_EXPERIMENT_MODE: process.env.KV_EXPERIMENT_MODE,
    KV_ADMIN_TOKEN: process.env.KV_ADMIN_TOKEN,
    KV_INTERNAL_TOKEN: process.env.KV_INTERNAL_TOKEN,
    KV_API_KEY: process.env.KV_API_KEY
  };
  Object.assign(process.env, {
    KV_EXPERIMENT_MODE: "1",
    KV_ADMIN_TOKEN: ADMIN_TOKEN,
    KV_INTERNAL_TOKEN: INTERNAL_TOKEN,
    KV_API_KEY: API_KEY
  });

  const config = { ...defaults.config, cache: "lru", invalidation: "pubsub", ttlMs: 3000 };
  const harness = await startDualClusterHarness(config);
  t.after(async () => {
    await harness.close();
    for (const [k, v] of Object.entries(prevEnv)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  });

  const [urlA, urlB] = harness.instances;
  const getRedirect = async (base, addr) => {
    const r = await fetch(`${base}/${addr}`, { redirect: "manual" });
    return { status: r.status, location: r.headers.get("location") };
  };

  // 1. Warm k000001 on both A and B (verify L1 hits increment)
  assert.deepEqual(await getRedirect(urlA, "k000001"), {
    status: 302,
    location: "https://example.org/v1/k000001"
  });
  assert.deepEqual(await getRedirect(urlB, "k000001"), {
    status: 302,
    location: "https://example.org/v1/k000001"
  });
  assert.deepEqual(await getRedirect(urlB, "k000001"), {
    status: 302,
    location: "https://example.org/v1/k000001"
  });
  assert.equal(harness.runtimes.B.getSnapshot().totals.l1Hits, 1);

  // 2. Reverse write (B mutates -> A reads immediately updated target)
  await bench.mutate({
    instances: harness.instances,
    instanceId: "B",
    op: "update",
    key: "link:default:k000001",
    target: "https://example.org/reverse-from-B"
  });
  assert.deepEqual(await getRedirect(urlA, "k000001"), {
    status: 302,
    location: "https://example.org/reverse-from-B"
  });

  // 3. Rename on A (k000001 -> k000099): old code 302 -> /404 on B, new code 302 -> target on B
  await bench.mutate({
    instances: harness.instances,
    instanceId: "A",
    op: "rename",
    key: "link:default:k000001",
    address: "k000099"
  });
  assert.deepEqual(await getRedirect(urlB, "k000001"), { status: 302, location: "/404" });
  assert.deepEqual(await getRedirect(urlB, "k000099"), {
    status: 302,
    location: "https://example.org/reverse-from-B"
  });

  // 4. Ban on A (k000002): B immediately redirects to /banned and does not cache banned link
  assert.equal((await getRedirect(urlB, "k000002")).location, "https://example.org/v1/k000002");
  await bench.mutate({
    instances: harness.instances,
    instanceId: "A",
    op: "ban",
    key: "link:default:k000002"
  });
  assert.deepEqual(await getRedirect(urlB, "k000002"), { status: 302, location: "/banned" });

  // 5. Delete on A (k000003): B immediately redirects to /404
  assert.equal((await getRedirect(urlB, "k000003")).location, "https://example.org/v1/k000003");
  await bench.mutate({
    instances: harness.instances,
    instanceId: "A",
    op: "delete",
    key: "link:default:k000003"
  });
  assert.deepEqual(await getRedirect(urlB, "k000003"), { status: 302, location: "/404" });

  // 6. Password-protected link is never cached in L1
  harness.dbLinks.set("secret1", {
    id: 999,
    uuid: "uuid-secret1",
    address: "secret1",
    target: "https://example.org/private",
    domain_id: null,
    domain: null,
    banned: false,
    password: "hashed-password",
    expire_in: null
  });
  const sizeBefore = harness.runtimes.B.getSnapshot().l1.size;
  const protectedRes = await fetch(`${urlB}/secret1`, { redirect: "manual" });
  assert.equal(protectedRes.status, 200);
  assert.equal(harness.runtimes.B.getSnapshot().l1.size, sizeBefore);
});
