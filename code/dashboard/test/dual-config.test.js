const test = require("node:test");
const assert = require("node:assert/strict");
const { defaults } = require("../../contracts");
const { applyDualConfig } = require("../api");
const { createDashboardServer } = require("../server");
const next = { ...defaults.config, detector: "cms" };

function client(options = {}) {
  return {
    config: { ...defaults.config, ...options.initial }, reads: 0, writes: [],
    async getConfig() {
      this.reads++;
      if (options.offline) throw new Error();
      return this.config;
    },
    async putConfig(input) {
      this.writes.push(input);
      assert.equal(input.revision, this.config.revision);
      if (options.fail === this.writes.length) throw new Error("private error");
      if (options.noop) return input;
      this.config = { ...input, revision: input.revision + 1 };
      if (options.lostAck && this.writes.length === 1) throw new Error("ack lost");
      return this.config;
    }
  };
}

test("uses each local revision, then verifies the applied policies on both sides", async () => {
  const a = client(), b = client({ initial: { revision: 5 } });
  const result = await applyDualConfig(a, b, next, 5);
  assert.ok(result.ok);
  assert.equal(result.instances.A.config.revision, 1);
  assert.equal(result.instances.B.config.revision, 6);
  assert.equal(a.reads, 2);
  assert.equal(b.reads, 2);
  assert.equal(b.writes[0].revision, 5);
  assert.equal(result.rollback.attempted, false);
});

for (const id of ["A", "B"]) {
  test(id + " fails, restore peer with its new revision and re-read both", async () => {
    const good = client(), bad = client({ fail: 1 });
    const [a, b] = id === "A" ? [bad, good] : [good, bad];
    const result = await applyDualConfig(a, b, next);
    assert.equal(result.status, 503);
    assert.deepEqual(result.rollback, { attempted: true, succeeded: true });
    assert.deepEqual(good.writes[1], { ...defaults.config, revision: 1 });
    assert.equal(good.reads, 3);
    assert.equal(bad.reads, 3);
    assert.doesNotMatch(JSON.stringify(result), /private/);
    assert.ok((await applyDualConfig(a, b, { ...next, revision: a.config.revision })).ok);
  });
}

test("failed compensation reports the actual split state", async () => {
  const result = await applyDualConfig(client({ fail: 2 }), client({ fail: 1 }), next);
  assert.deepEqual(result.rollback, { attempted: true, succeeded: false });
  assert.equal(result.instances.A.config.detector, "cms");
  assert.equal(result.instances.B.config.detector, "off");
  assert.equal(result.status, 503);
});

test("verified PUT revision permits compensation if the follow-up GETs are unavailable", async () => {
  const a = client();
  const read = a.getConfig.bind(a);
  a.getConfig = async () => {
    if (a.writes.length === 1) throw new Error("verification unavailable");
    return read();
  };
  const result = await applyDualConfig(a, client({ fail: 1 }), next);
  assert.equal(result.rollback.succeeded, true);
  assert.equal(a.writes[1].revision, 1);
  assert.equal(result.instances.A.config.revision, 2);
});

test("a newer external revision is never overwritten during recovery", async () => {
  const a = client();
  a.putConfig = async input => {
    a.writes.push(input);
    a.config = { ...input, revision: 2 };
    return { ...input, revision: 1 };
  };
  const result = await applyDualConfig(a, client({ fail: 1 }), next);
  assert.equal(result.ok, false);
  assert.equal(result.rollback.attempted, false);
  assert.equal(a.writes.length, 1);
  assert.equal(result.instances.A.config.revision, 2);
});

test("200 without applying and lost PUT acknowledgements are detected by re-reading", async () => {
  for (const options of [{ noop: true }, { lostAck: true }]) {
    const result = await applyDualConfig(client(), client(options), next);
    assert.equal(result.ok, false);
    assert.equal(result.rollback.succeeded, true);
  }
});

test("invalid, unavailable, drifted and out-of-date inputs stop before PUT", async () => {
  for (const [input, options, status] of [
    [{ ...next, unknown: true }, {}, 400], [next, { offline: true }, 503],
    [next, { initial: { store: "sql" } }, 409], [{ ...next, revision: 1 }, {}, 409],
    [next, { initial: { revision: 1 } }, 409]
  ]) {
    const a = client(), b = client(options);
    assert.equal((await applyDualConfig(a, b, input, 0)).status, status);
    assert.equal(a.writes.length + b.writes.length, 0);
    assert.equal(a.reads + b.reads, 2);
  }
});

test("formal benchmarks reject writes before contacting either instance", async t => {
  const server = createDashboardServer({ KV_DASHBOARD_READONLY: "1" });
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const url = "http://127.0.0.1:" + server.address().port;
  for (const mode of ["real", "mock"]) {
    const reply = await fetch(url + "/dashboard/api/config?mode=" + mode, {
      method: "PUT", body: JSON.stringify(next)
    });
    assert.equal(reply.status, 403);
  }
});
