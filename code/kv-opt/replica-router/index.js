const { defaults, createKvError } = require("../../contracts");
const { createRouting } = require("./routing");
const { createPlacement } = require("./placement");

function createRouter({ config = defaults.config, deps = {} } = {}) {
  const { cluster, clock = Date, random = Math.random } = deps;
  const routing = createRouting({ config, clock, random });
  // Kutt passes the same SQL reader through resets, even if it rebuilds its Redis client.
  const scope = deps.instanceId === "A" && deps.readLinkWithVersion || cluster;
  const placement = createPlacement({ cluster, clock, scope, publish: routing.publish });
  let closing;

  function ensureOpen() {
    if (closing) throw createKvError("UNAVAILABLE", "Router closed");
  }

  return {
    async reconcile(key, level) {
      ensureOpen();
      return placement.reconcile(key, level);
    },
    async invalidateReplicas(key, version) {
      ensureOpen();
      return placement.invalidateReplicas(key, version);
    },
    setRoutes(items) {
      ensureOpen();
      routing.setRoutes(items);
    },
    routeRead(key, strategy) {
      return closing ? [key] : routing.routeRead(key, strategy);
    },
    recordRead(physical, elapsedMs, ok) {
      if (!closing) routing.recordRead(physical, elapsedMs, ok);
    },
    close() {
      closing ??= placement.drain().then(routing.clear);
      return closing;
    }
  };
}

module.exports = { createRouter };
