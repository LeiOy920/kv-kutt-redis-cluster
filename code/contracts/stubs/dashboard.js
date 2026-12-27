const { defaults, validateConfig, createKvError } = require("../validation");
const metrics = require("../fixtures/metrics.json");

// In-process test double. The host must authorize writes before these handlers.
function createDashboard({ config = defaults.config, deps = {} } = {}) {
  let current = structuredClone(validateConfig(config));
  let writing = false;

  function endpoint(handler) {
    return async (req, res) => {
      try {
        const data = await handler(req);
        if (data == null) throw createKvError("UNAVAILABLE", "Missing data");
        return res.status(200).json(structuredClone(data));
      } catch (error) {
        const code = error?.code;
        if (code === "INVALID" || code === "STALE") {
          return res.status(code === "INVALID" ? 400 : 409).json({ code, message: error.message });
        }
        return res.status(503).json({
          code: code === "TIMEOUT" ? code : "UNAVAILABLE", message: "Dependency unavailable"
        });
      }
    };
  }

  return {
    register(app, overrides = {}) {
      const {
        getSnapshot = () => ({ ...metrics, revision: current.revision }),
        getConfig = () => current,
        applyConfig = async input => ({ ...input, revision: input.revision + 1 })
      } = { ...deps, ...overrides };
      app.get(defaults.paths.metrics, endpoint(() => getSnapshot()));
      app.get(defaults.paths.config, endpoint(() => getConfig()));
      app.put(defaults.paths.config, endpoint(async req => {
        const input = structuredClone(validateConfig(req.body));
        const previous = getConfig();
        if (!previous) throw createKvError("UNAVAILABLE", "Missing config");
        const nextRevision = previous.revision + 1;
        if (writing || input.revision !== previous.revision) {
          throw createKvError("STALE", "Configuration changed");
        }
        writing = true;
        try {
          const result = await applyConfig(input);
          const updated = result === undefined ? { ...input, revision: nextRevision } : result;
          if (updated?.revision !== nextRevision) {
            throw createKvError("UNAVAILABLE", "Revision not applied");
          }
          current = structuredClone(validateConfig(updated));
          return current;
        } finally {
          writing = false;
        }
      }));
    },
    async close() {}
  };
}

module.exports = { createDashboard };
