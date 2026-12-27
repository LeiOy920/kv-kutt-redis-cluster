const { test } = require("node:test");
const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const path = require("node:path");

test("failed KV startup closes the runtime and exits without logging the cause", () => {
  const result = spawnSync(process.execPath, ["-e", `
    require("./test/sqlite");
    const runtime = require("./server/kv");
    runtime.start = async () => { throw new Error("sensitive test detail"); };
    const close = runtime.close;
    runtime.close = async () => { await close(); console.log("closed"); };
    process.argv[1] = require.resolve("./server/server");
    require("node:module").runMain();
  `], { cwd: path.join(__dirname, ".."), encoding: "utf8", timeout: 15000 });
  assert.equal(result.status, 1);
  assert.match(result.stdout, /closed/);
  assert.match(result.stderr, /startup failed/);
  assert.doesNotMatch(result.stderr, /sensitive test detail|unhandled/i);
});
