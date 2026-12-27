const { createKvError } = require("../validation");

function createFakeClock(initialMs = 0) {
  let time;
  function set(ms) {
    if (!Number.isSafeInteger(ms) || ms < 0) throw createKvError("INVALID", "Invalid time");
    time = ms;
    return time;
  }
  set(initialMs);
  return { now: () => time, set, advance: ms => set(time + ms) };
}

module.exports = { createFakeClock };
