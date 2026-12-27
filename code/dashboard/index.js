const { defaults, validateConfig, createKvError } = require("../contracts");
const { failure, readConfig, publicSnapshot } = require("./api");

// The Kutt host installs its experiment/token guard before register().
function createDashboard({ config = defaults.config, deps = {} } = {}) {
  validateConfig(config);
  let writing = false;

  function endpoint(handler) {
    return async (req, res) => {
      try {
        return res.status(200).json(await handler(req));
      } catch (err) {
        const { status, error } = failure(err);
        return res.status(status).json(error);
      }
    };
  }

  return {
    register(app, overrides = {}) {
      const source = { ...deps, ...overrides };
      const getConfig = () => readConfig(source);
      app.get(defaults.paths.metrics, endpoint(async () => publicSnapshot(await source.getSnapshot())));
      app.get(defaults.paths.config, endpoint(getConfig));
      app.put(defaults.paths.config, endpoint(async req => {
        const input = structuredClone(validateConfig(req.body));
        if (writing) throw createKvError("STALE", "Busy");
        writing = true;
        try {
          const previous = await getConfig();
          if (input.revision !== previous.revision) throw createKvError("STALE", "Revision changed");
          const result = await source.applyConfig(input);
          const updated = result === undefined ? await getConfig() : result;
          if (updated?.revision !== previous.revision + 1) {
            throw createKvError("UNAVAILABLE", "Revision not applied");
          }
          return readConfig({ getConfig: () => updated });
        } finally {
          writing = false;
        }
      }));
    },
    async close() {}
  };
}

module.exports = { createDashboard };
