"use strict";

const fs = require("node:fs/promises");
const { parseArgs, isDeepStrictEqual } = require("node:util");
const { defaults, buildLinkKey, parseLinkKey, validateCommitEvent, validateConfig } = require("./validation");
const { auth, paths, experiment } = defaults;
const links = "/api/v2/links";

class BenchError extends Error {}
function ensure(ok, message) {
  if (!ok) throw new BenchError(message);
}

function instances({ instances = experiment.instances }) {
  ensure(Array.isArray(instances) && instances.length, "missing instances");
  return instances.map(value => {
    ensure(typeof value === "string" && URL.canParse(value), "invalid instance URL");
    const url = new URL(value);
    ensure(["http:", "https:"].includes(url.protocol) && !url.username && !url.password &&
      url.pathname === "/" && !url.search && !url.hash, "expected HTTP instance origin");
    return url.origin;
  });
}

function instance(options, id) {
  const index = ["A", "B"].indexOf(id);
  const base = instances(options)[index];
  ensure(base, "unknown or missing instance");
  return base;
}

function requireExperiment(options) {
  ensure((options.experimentMode ?? process.env[auth.experimentEnv]) === "1",
    "requires KV_EXPERIMENT_MODE=1");
}

function validateId(id) {
  ensure(typeof id === "string" && /^[a-zA-Z0-9_.:-]{1,128}$/.test(id), "invalid eventId");
}

// Do not follow redirects with credentials, or relay response bodies and fetch errors to stderr.
async function request(base, path, { method = "GET", headers, body, status = 200 } = {}) {
  const stage = method + " " + (path.startsWith(links) ? links : path);
  try {
    const response = await fetch(base + path, {
      method, headers: { Accept: "application/json", ...headers,
        ...(body && { "Content-Type": "application/json" }) },
      body: JSON.stringify(body), redirect: "manual", signal: AbortSignal.timeout(15000)
    });
    const text = await response.text();
    ensure(response.status === status, stage + " HTTP " + response.status + ", expected " + status);
    return { headers: response.headers, data: status === 302 ? null : JSON.parse(text) };
  } catch (error) {
    if (error instanceof BenchError) throw error;
    throw new BenchError(stage + (error instanceof SyntaxError ? " invalid JSON" : " request failed"));
  }
}

async function management(base, { apiKey = process.env.KV_API_KEY }) {
  let headers;
  if (apiKey) headers = { "X-API-Key": apiKey };
  else {
    const { KV_ADMIN_EMAIL: email, KV_ADMIN_PASSWORD: password } = process.env;
    ensure(email && password, "set KV_API_KEY or KV_ADMIN_EMAIL and KV_ADMIN_PASSWORD");
    const { data } = await request(base, "/api/v2/auth/login", { method: "POST", body: { email, password } });
    ensure(typeof data?.token === "string" && data.token, "login missing token");
    headers = { Cookie: "token=" + data.token };
  }
  return (suffix, method, body, eventId) => request(base, links + suffix, {
    method, body, status: method === "POST" && suffix === "" ? 201 : 200,
    headers: { ...headers, ...(eventId && { [auth.eventIdHeader]: eventId }) }
  });
}

// Kutt search is a substring match on several columns. Only touch the exact
// default-domain address owned by the authenticated account.
async function* list(api, search) {
  let skip = 0;
  while (true) {
    const { data: page } = await api("?" + new URLSearchParams({ limit: 50, skip, search }));
    ensure(Array.isArray(page?.data), "invalid link listing");
    for (const link of page.data) if (!link.domain && link.domain_id == null) yield link;
    skip += page.data.length;
    if (!page.data.length || skip >= Number(page.total ?? skip)) break;
  }
}

function linkId(link) {
  const id = link.uuid ?? link.id;
  ensure(typeof id === "string" && /^[a-zA-Z0-9_-]+$/.test(id), "invalid link ID");
  return id;
}

async function seed(options = {}) {
  const size = options.limit ?? options.datasetSize ?? experiment.datasetSize;
  ensure(Number.isSafeInteger(size) && size > 0 && size <= 999999, "invalid dataset size");
  const prefix = options.targetPrefix ?? experiment.targetPrefix;
  const api = await management(instance(options, "A"), options);
  const existing = new Map();
  for await (const link of list(api, "k")) {
    if (/^k\d{6}$/.test(link.address)) existing.set(link.address, link);
  }
  const result = { created: 0, updated: 0, skipped: 0 };
  // Finish the listing before writes change page offsets. Bound in-flight writes
  // and stop scheduling more work on the first error.
  for (let start = 1; start <= size; start += 10) {
    await Promise.all(Array.from({ length: Math.min(10, size - start + 1) }, async (_, i) => {
      const address = "k" + String(start + i).padStart(6, "0");
      const target = prefix + address;
      const link = existing.get(address);
      if (!link) {
        await api("", "POST", { customurl: address, target });
        result.created++;
      } else if (link.target === target || link.password || link.banned || link.expire_in) {
        result.skipped++;
      } else {
        await api("/" + linkId(link), "PATCH", { target });
        result.updated++;
      }
    }));
  }
  return result;
}

async function mutate(options) {
  const { instanceId = "A", key, op, target, address, eventId, safeSyntheticOnly = true } = options;
  const parsed = parseLinkKey(key);
  ensure(["create", "update", "rename", "delete", "ban"].includes(op), "invalid mutation");
  ensure(parsed.domainId === null, "only default domain supported");
  const keys = [key];
  if (op === "rename") keys.push(buildLinkKey(null, address));
  if (safeSyntheticOnly !== false || eventId !== undefined) {
    ensure(keys.every(k => /^link:default:k\d{6}$/.test(k)), "synthetic keys required");
  }
  if (op === "create" || op === "update") ensure(typeof target === "string" && target, "missing target");
  if (eventId !== undefined) validateId(eventId);
  requireExperiment(options);
  const api = await management(instance(options, instanceId), options);
  let result;
  if (op === "create") {
    result = await api("", "POST", { customurl: parsed.address, target }, eventId);
  } else {
    let id;
    for await (const link of list(api, parsed.address)) {
      if (link.address !== parsed.address) continue;
      ensure(!link.password || !["update", "rename"].includes(op), "cannot edit protected link");
      id = linkId(link);
      break;
    }
    ensure(id, "link lookup failed");
    if (op === "ban") result = await api("/admin/ban/" + id, "POST", {}, eventId);
    else if (op === "delete") result = await api("/" + id, "DELETE", undefined, eventId);
    else result = await api("/" + id, "PATCH", op === "rename" ? { address } : { target }, eventId);
  }
  const encoded = result.headers.get("X-KV-Commit");
  ensure(encoded, "missing X-KV-Commit after write");
  let event;
  try {
    const bytes = Buffer.from(encoded, "base64url");
    if (bytes.toString("base64url") !== encoded) throw new Error();
    event = validateCommitEvent(JSON.parse(bytes));
    validateId(event.eventId);
  } catch {
    throw new BenchError("invalid X-KV-Commit after write");
  }
  ensure(event.op === op && event.source === instanceId && (!eventId || event.eventId === eventId) &&
    isDeepStrictEqual(event.keys.map(item => item.key), keys), "X-KV-Commit does not match mutation");
  // Only return contract fields, even if a server includes additional metadata.
  return { eventId: event.eventId, op, source: instanceId, committedAt: event.committedAt,
    keys: event.keys.map(({ key, version }) => ({ key, version })) };
}

function internal(base, path, body, { internalToken = process.env[auth.internalEnv] }) {
  const headers = internalToken ? { [auth.internalHeader]: internalToken } : {};
  return request(base, path, { method: "POST", headers, body });
}

async function armDrop(options) {
  const { instanceId = "B", eventId } = options;
  requireExperiment(options);
  validateId(eventId);
  const { data } = await internal(instance(options, instanceId), paths.dropNext, { eventId }, options);
  ensure(data?.armed === true, "drop-next was not armed");
  return { armed: true };
}

async function control(options, action) {
  requireExperiment(options);
  const { runId, experiment } = options;
  const isReset = action === "reset";
  const body = isReset ? {} : { action, runId, experiment };
  const bases = instances(options);
  await Promise.all(bases.map(base => internal(base, isReset ? paths.reset : paths.run, body, options)));
  return { action, ...body, instances: bases.length };
}

const reset = (options = {}) => control(options, "reset");
const startRun = options => control(options, "start");
const stopRun = options => control(options, "stop");

async function check(options = {}) {
  const token = options.adminToken ?? process.env[auth.adminEnv];
  const headers = token ? { [auth.adminHeader]: token } : {};
  const expected = (options.targetPrefix ?? experiment.targetPrefix) + "k000001";
  const configs = await Promise.all(instances(options).map(async (base, i) => {
    const [{ data: metrics }, { data: config }] = await Promise.all([
      request(base, paths.metrics, { headers }), request(base, paths.config, { headers })
    ]);
    validateConfig(config);
    if (metrics?.instanceId != null) {
      ensure(metrics.instanceId === ["A", "B"][i], "unexpected instance identity at position " + (i + 1));
    }
    ensure(metrics?.revision === config.revision, "metrics/config revision mismatch on instance " + (i + 1));
    const sample = await request(base, "/k000001", { status: 302 });
    ensure(sample.headers.get("Location") === expected, "wrong Location on instance " + (i + 1));
    return config;
  }));
  ensure(configs.every(config => isDeepStrictEqual(config, configs[0])), "instance config/revision mismatch");
  return { instances: configs.length, revision: configs[0].revision, store: configs[0].store, sample: 302 };
}

async function readJson(file, label) {
  try {
    const value = JSON.parse((await fs.readFile(file, "utf8")).replace(/^\uFEFF/, ""));
    if (value && typeof value === "object" && !Array.isArray(value)) return value;
  } catch {}
  throw new BenchError("invalid or missing " + label + " JSON");
}

async function main() {
  let stage = "arguments";
  try {
    const { values } = parseArgs({ options: {
      plan: { type: "string" }, op: { type: "string" }, limit: { type: "string" }, input: { type: "string" }
    } });
    const operations = { seed, reset, check, mutate, "start-run": startRun, "stop-run": stopRun };
    ensure(Object.hasOwn(operations, values.op), "unknown --op");
    stage = values.op;
    // Credentials, safety flags and instance routing cannot be overridden by mutation JSON.
    const { instances, runId, experiment, datasetSize, targetPrefix } = await readJson(values.plan, "plan");
    ensure(Array.isArray(instances) && instances.length, "plan requires instances");
    const options = { instances, runId, experiment, datasetSize, targetPrefix };
    if (values.limit !== undefined) options.limit = Number(values.limit);
    if (stage === "mutate") {
      const { instanceId, op, key, target, address, eventId } = await readJson(values.input, "input");
      Object.assign(options, { instanceId, op, key, target, address, eventId });
    }
    console.log(JSON.stringify(await operations[stage](options)));
  } catch (error) {
    console.error("bench " + stage + " failed: " + (error instanceof BenchError || error.code === "INVALID"
      ? error.message : "invalid arguments or operation failed"));
    process.exitCode = 1;
  }
}

module.exports = { seed, reset, check, mutate, armDrop, startRun, stopRun };
if (require.main === module) main();
