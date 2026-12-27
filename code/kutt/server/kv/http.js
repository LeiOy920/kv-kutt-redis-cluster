const { defaults: { paths, auth }, validateCommitEvent, createKvError } = require("../../../contracts");

const validId = id => typeof id === "string" && /^[a-zA-Z0-9_.:-]{1,128}$/.test(id);

function register(app, runtime, { env, dashboard, context, runs }) {
  const experiment = env[auth.experimentEnv] === "1";
  const guard = (header, token) => (req, res, next) => {
    if (experiment && (!token || req.get(header) === token)) return next();
    res.status(403).json({ code: "FORBIDDEN", message: "Forbidden" });
  };
  app.put(paths.config, guard(auth.adminHeader, env[auth.adminEnv]));
  const { getSnapshot, getConfig, applyConfig } = runtime;
  dashboard.register(app, { getSnapshot, getConfig, applyConfig });

  const internal = guard(auth.internalHeader, env[auth.internalEnv]);
  function endpoint(method, path, handler) {
    app[method](path, internal, async (req, res) => {
      try {
        res.json(await handler(req.body));
      } catch (error) {
        const status = error.code === "INVALID" ? 400 : error.code === "STALE" ? 409 : 503;
        res.status(status).json(status === 503
          ? { code: "UNAVAILABLE", message: "Dependency unavailable" }
          : { code: error.code, message: error.message });
      }
    });
  }
  endpoint("get", paths.hot, runtime.hot);
  endpoint("get", paths.routes, runtime.routes);
  endpoint("post", paths.invalidate, body => runtime.withdraw(validateCommitEvent(body)));
  endpoint("post", paths.reset, runtime.reset);
  endpoint("post", paths.dropNext, body => {
    if (!validId(body?.eventId)) throw createKvError("INVALID", "Invalid event ID");
    runtime.dropNext(body.eventId);
    return { armed: true };
  });
  endpoint("post", paths.run, body => runs.control(body));

  // Preserve Kutt management response bodies. Experiment clients can recover the
  // SQL commit time and versions via a response header for single-link mutations.
  if (experiment) app.use((req, res, next) => {
    if (req.method === "GET" || req.method === "HEAD") return next();
    const eventId = req.get(auth.eventIdHeader);
    if (eventId && !validId(eventId)) return res.status(400).json({ code: "INVALID", message: "Invalid event ID" });
    context.run({ eventId, res }, next);
  });
}

function createPeer(env) {
  return async (name, body) => {
    if (!env.KV_PEER_URL) throw createKvError("UNAVAILABLE", "No peer URL");
    const headers = { "Content-Type": "application/json" };
    if (env[auth.internalEnv]) headers[auth.internalHeader] = env[auth.internalEnv];
    const response = await fetch(new URL(paths[name], env.KV_PEER_URL), {
      method: body ? "POST" : "GET", headers, body: JSON.stringify(body),
      redirect: "error", signal: AbortSignal.timeout(900)
    });
    if (!response.ok) throw createKvError("UNAVAILABLE", "Peer unavailable");
    return response.json();
  };
}

module.exports = { register, createPeer };
