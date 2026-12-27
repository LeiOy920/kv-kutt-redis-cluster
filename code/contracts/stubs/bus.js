const { validateCommitEvent } = require("../validation");

function createFakeBus() {
  const listeners = new Set();
  const drops = new Set();
  return {
    subscribe(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    dropNext(eventId) { drops.add(eventId); },
    async publish(event) {
      validateCommitEvent(event);
      if (drops.delete(event.eventId)) return;
      await Promise.all([...listeners].map(listener => listener(structuredClone(event))));
    }
  };
}

module.exports = { createFakeBus };
