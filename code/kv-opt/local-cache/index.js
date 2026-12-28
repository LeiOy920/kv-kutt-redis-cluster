"use strict";

const { defaults } = require("../../contracts");
const { createPolicyStore } = require("./policies");
const { createInvalidator } = require("./invalidation");

function createCache({ config = defaults.config, deps = {} } = {}) {
  const clock = deps.clock ?? Date;
  const store = createPolicyStore({ config, clock });
  const invalidator = createInvalidator({
    config: store.config,
    deps,
    onInvalidate: event => store.invalidate(event),
    onClearValues: () => store.clearValues()
  });

  return {
    getLocal: store.getLocal,
    putLocal: store.putLocal,
    invalidate: store.invalidate,
    publish: invalidator.publish,
    subscribe: invalidator.subscribe,
    generation: invalidator.generation,
    stats: store.stats,
    dropNext: invalidator.dropNext,
    async close() {
      await invalidator.close();
      store.clearAll();
    }
  };
}

module.exports = { createCache };
