const blue = "#328bf4", purple = "#8955e3", teal = "#14b697", orange = "#f69c35";
const muted = "#748a96";
const label = { color: muted, fontSize: 11, hideOverlap: true };
const shared = {
  animation: false,
  textStyle: { fontFamily: "Nunito, Microsoft YaHei, sans-serif", color: muted },
  tooltip: { trigger: "axis", renderMode: "richText", confine: true },
  legend: { top: 0, itemWidth: 16, itemHeight: 9, textStyle: { fontSize: 11, color: muted } },
  grid: { top: 56, bottom: 30, left: 43, right: 42 }
};
function axis(name, right = false) {
  return {
    name, nameTextStyle: { color: muted }, type: "value", min: 0, splitNumber: 4, axisLabel: label,
    splitLine: { show: !right, lineStyle: { color: "#e9eff3", type: "dashed" } }
  };
}
function categories(data) {
  return { type: "category", data, axisTick: { show: false }, axisLabel: label,
    axisLine: { lineStyle: { color: "#d8e2e7" } } };
}

export function createCharts() {
  const chart = id => window.echarts.init(document.getElementById(id));
  const traffic = chart("traffic"), cache = chart("cacheChart"), load = chart("load");
  const history = [];
  const resize = new ResizeObserver(() => [traffic, cache, load].forEach(c => c.resize()));
  for (const c of [traffic, cache, load]) resize.observe(c.getDom());

  function line(name, field, color, yAxisIndex = 0) {
    return {
      name, type: "line", yAxisIndex, data: history.map(item => item[field]),
      connectNulls: false, showSymbol: history.length < 3, symbolSize: 6,
      itemStyle: { color }, lineStyle: { width: 2.5, type: yAxisIndex ? "dashed" : "solid" }
    };
  }
  function sample(data, time) {
    const { A, B } = data.instances;
    // Manual refreshes and the polling timer can land in the same second.
    if (history.at(-1)?.time === time) history.pop();
    history.push({ time, qa: A.qps, qb: B.qps, pa: A.p99Ms, pb: B.p99Ms,
      rate: data.l1.hitRate == null ? null : +(data.l1.hitRate * 100).toFixed(2) });
    if (history.length > 60) history.shift();
    const xAxis = { ...categories(history.map(item => item.time)), boundaryGap: false };
    traffic.setOption({
      ...shared, xAxis, yAxis: [axis("req/s"), axis("ms", true)],
      series: [line("A  QPS", "qa", blue), line("B  QPS", "qb", purple),
        line("A  P99", "pa", teal, 1), line("B  P99", "pb", orange, 1)]
    });
    cache.setOption({
      ...shared, grid: { top: 20, bottom: 28, left: 42, right: 30 }, legend: { show: false },
      xAxis, yAxis: { ...axis(""), max: 100, interval: 25, axisLabel: { ...label, formatter: "{value}%" } },
      series: [{ ...line("命中率 (%)", "rate", purple), areaStyle: { opacity: .1 } }]
    });
    const nodes = data.nodes ?? [];
    const bar = (name, color, values, yAxisIndex) => ({
      type: "bar", name, data: values, yAxisIndex, barMaxWidth: 26, itemStyle: { color, borderRadius: [5, 5, 0, 0] }
    });
    load.setOption({
      ...shared, xAxis: categories(nodes.map(n => n.nodeId)), yAxis: [axis("req/s"), axis("MB", true)],
      series: [bar("读 QPS", blue, nodes.map(n => n.readQps), 0),
        bar("内存", purple, nodes.map(n => n.usedBytes == null ? null : +(n.usedBytes / 1e6).toFixed(2)), 1)]
    });
  }
  return { sample, clear() { history.length = 0; for (const c of [traffic, cache, load]) c.clear(); } };
}
