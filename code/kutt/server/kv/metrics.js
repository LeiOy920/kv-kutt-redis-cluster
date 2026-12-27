const { defaults } = require("../../../contracts");

const counts = () => ({
  original: 0, copy: 0, sql: 0, fallback: 0, redisReads: 0, l1Hits: 0, l1Misses: 0
});
const fields = Object.keys(counts());
const { windowMs } = defaults.metrics;

function createMetrics(since) {
  const totals = { since, ...counts() };
  let samples = [], first = 0;

  function prune(now) {
    while (first < samples.length && samples[first].at <= now - windowMs) first++;
    if (first > 1024 && first * 2 > samples.length) {
      samples = samples.slice(first);
      first = 0;
    }
  }

  return {
    begin(at) { return { at, ...counts() }; },
    finish(sample, now, error) {
      for (const field of fields) totals[field] += sample[field];
      samples.push({ ...sample, at: now, ms: now - sample.at, error });
      prune(now);
    },
    snapshot(now, size) {
      prune(now);
      const window = counts(), durations = [];
      let errors = 0;
      for (let i = first; i < samples.length; i++) {
        const sample = samples[i];
        for (const field of fields) window[field] += sample[field];
        if (sample.error) errors++;
        durations.push(sample.ms);
      }
      durations.sort((a, b) => a - b);
      const requests = durations.length;
      const { l1Hits: hits, l1Misses: misses, original, copy, sql, fallback } = window;
      return {
        windowMs, requests, errors, qps: requests * 1000 / windowMs,
        errorRate: requests ? errors / requests : null,
        p99Ms: durations[Math.ceil(requests * 0.99) - 1] ?? null,
        l1: { hits, misses, hitRate: hits + misses ? hits / (hits + misses) : null, size },
        reads: { original, copy, sql, fallback }, totals: { ...totals }
      };
    }
  };
}

module.exports = { createMetrics };
