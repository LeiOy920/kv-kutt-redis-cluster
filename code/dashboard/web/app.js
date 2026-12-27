import { createCharts } from "./charts.js";

const el = id => document.getElementById(id);
const num = value => value == null ? "无样本" : value.toLocaleString("zh-CN", { maximumFractionDigits: 2 });
const pct = value => value == null ? "无样本" : num(value * 100) + "%";
const time = at => at == null ? "—" : new Date(at).toLocaleTimeString("zh-CN", { hour12: false });
const charts = createCharts();
const form = el("settings"), fields = form.elements;
const modes = document.querySelectorAll("[data-mode]");
let mode = new URLSearchParams(location.search).get("mode");
if (!["mock", "real"].includes(mode)) mode = null;
let latest, draft, pending = false, dirty = false, pollId = 0;

function element(tag, text, cls = "") {
  const item = document.createElement(tag);
  item.textContent = text;
  item.className = cls;
  return item;
}
function row(...items) {
  const div = element("div", "", "row");
  div.append(...items);
  return div;
}
function message(id, text, bad = false) {
  el(id).hidden = !text;
  el(id).classList.toggle("bad", bad);
  el(id).textContent = text;
}
function overview(data) {
  const warnings = [];
  for (const [id, s] of Object.entries(data.instances)) {
    const state = s.online ? "在线" : s.stale ? "数据过期" : "断连";
    if (!s.online) warnings.push("实例 " + id + " " + state);
    const value = element("strong", num(s.qps), "value");
    value.append(element("small", "req/s"));
    el(id).classList.toggle("offline", !s.online);
    el(id).replaceChildren(
      row(element("h3", "实例 " + id), element("span", state, "tag" + (s.online ? "" : " bad"))),
      value, row(element("small", "采样 " + time(s.at)),
        element("b", "P99  " + num(s.p99Ms) + (s.p99Ms == null ? "" : " ms")))
    );
  }
  message("alert", warnings.length ? warnings.join("、") + "。仅统计在线实例，缺测处留空。" : "");
  el("totalTitle").textContent = warnings.length ? "在线 QPS" : "合计 QPS";
  el("clock").textContent = time(data.at) + " 更新 · 每秒采样";
  el("qps").textContent = num(data.qps);
  el("errorRate").textContent = pct(data.errorRate);
  const { hits, misses, hitRate } = data.l1;
  el("hitRate").textContent = pct(hitRate);
  el("queries").textContent = hits == null || misses == null ? "—" : num(hits) + " / " + num(hits + misses);
}
function sources({ l1, reads }) {
  const values = [l1.hits, reads.original, reads.copy, reads.sql];
  const total = values.every(Number.isFinite) ? values.reduce((a, b) => a + b) : null;
  const strip = element("div", "", "strip");
  const labels = row();
  ["L1", "原键", "副本", "SQL"].forEach((name, i) => {
    const part = element("span", ""), dot = element("i", "", "dot");
    part.style.background = dot.style.background = ["#8955e3", "#328bf4", "#14b697", "#f69c35"][i];
    part.style.width = (total ? 100 * values[i] / total : 0) + "%";
    strip.append(part);
    const label = element("small", name + " " + num(values[i]));
    label.prepend(dot);
    labels.append(label);
  });
  el("sources").replaceChildren(row(element("b", "读取来源（次）"),
    element("small", "额外回退 " + num(reads.fallback) + " 次")), strip, labels);
}
function cluster({ nodes, nodeSource }) {
  el("nodeSource").textContent = nodeSource ? "采自实例 " + nodeSource : "无节点样本";
  const topology = el("topology");
  topology.replaceChildren();
  el("load").hidden = !nodes?.length;
  if (!nodes?.length) {
    topology.append(element("div", "暂无集群节点数据", "empty"));
    return;
  }
  function node(n, role) {
    const item = element("div", role + " " + (n?.nodeId ?? "—"), "node");
    const state = n?.healthy == null ? "缺测" : n.healthy ? "健康" : "异常";
    item.append(element("span", state, n?.healthy ? "tag" : "tag bad"));
    return item;
  }
  for (const master of nodes.filter(n => n.role === "master")) {
    const pair = element("div", "", "pair");
    pair.append(node(master, "主"), node(nodes.find(n => n.masterId === master.nodeId), "从"));
    topology.append(pair);
  }
}
function keys({ hot, routes }) {
  const routesByKey = new Map(routes?.map(item => [item.key, item.copies]));
  const rows = new Map(hot?.slice(0, 10).map(item => [item.key, item]));
  for (const key of routesByKey.keys()) if (!rows.has(key)) rows.set(key, null);
  el("keys").replaceChildren();
  if (!rows.size) {
    const cell = element("td", hot == null || routes == null ? "暂无热点或路由样本" : "当前没有热点键或逻辑副本");
    cell.colSpan = 5;
    const tr = element("tr", "");
    tr.append(cell);
    el("keys").append(tr);
  }
  for (const [key, item] of rows) {
    const tr = element("tr", "");
    const copies = routesByKey.get(key);
    const names = element("td", copies?.length ? "" : routes == null ? "缺测" : "暂无副本");
    const targets = element("td", "");
    for (const copy of copies ?? []) {
      const physical = element("div", copy.key);
      physical.append(element("span", " → " + copy.nodeId, "mobileTarget"));
      names.append(physical);
      targets.append(element("div", copy.nodeId));
    }
    const rate = element("td", item ? num(item.rate) : "—");
    rate.append(element("span", " req/s", "mobileTarget"));
    tr.append(element("td", key), rate,
      element("td", item ? "L" + item.level : "—"), names, targets);
    el("keys").append(tr);
  }
}

function constrain() {
  const { store, detector, replicas, cache, fixedKeys, fixedCount, route, capacity, invalidation, ttlMs } = fields;
  const cluster = store.value === "cluster";
  for (const f of [detector, replicas, cache]) {
    f.disabled = !cluster;
    if (!cluster) f.value = "off";
  }
  const off = detector.value === "off";
  for (const [f, value] of [[replicas, "adaptive"], [cache, "hot"]]) {
    f.querySelector('[value="' + value + '"]').disabled = off;
    if (off && f.value === value) f.value = "off";
  }
  const fixed = replicas.value === "fixed";
  fixedKeys.disabled = fixedCount.disabled = !fixed;
  fixedKeys.required = fixedCount.options[0].disabled = fixed;
  if (fixed && fixedCount.value === "0") fixedCount.value = "1";
  route.disabled = replicas.value === "off";
  capacity.disabled = invalidation.disabled = cache.value === "off";
  ttlMs.disabled = capacity.disabled || invalidation.value === "pubsub";
}
function controls() {
  const { configs: { A, B }, readonly, synced } = latest;
  const rev = config => config ? "v" + config.revision : "未知";
  el("versions").textContent = "A " + rev(A) + " · B " + rev(B);
  el("actual").textContent = JSON.stringify({ A, B }, null, 2);
  const locked = readonly || !synced || pending;
  form.querySelector("fieldset").disabled = locked;
  el("frame").disabled = el("cycle").disabled = readonly || pending || !latest.frame;
  for (const button of modes) button.disabled = pending;
  const changed = draft && (draft.A !== A?.revision || draft.B !== B?.revision);
  el("lock").textContent = readonly ? "正式压测只读模式，已锁定策略与演示控件。" :
    !A || !B ? "未取得双端配置，已锁定写入。" :
    !synced ? "两端策略不一致，请停止压测并核对下方实际配置。" :
    dirty && changed ? "编辑期间版本已变化，请重新读取后再提交。" : "";
  form.querySelector('[type="submit"]').disabled = !!(dirty && changed);
  if (!dirty && A) {
    draft = { A: A.revision, B: B?.revision };
    for (const [name, value] of Object.entries(A)) {
      if (name !== "revision") fields[name].value = Array.isArray(value) ? value.join(", ") : value;
    }
    constrain();
  }
}
form.oninput = () => { dirty = true; constrain(); };
el("reset").onclick = () => { dirty = false; poll(); };

function endpoint(path) {
  return "/dashboard/api/" + path + (mode ? "?mode=" + mode : "");
}
function showMode() {
  for (const b of modes) b.setAttribute("aria-pressed", String(b.dataset.mode === mode));
  el("badge").textContent = mode === "mock" ? "模拟数据" : "真实联调";
  el("badge").className = "tag " + (mode === "mock" ? "mock" : "blue");
  el("demo").hidden = mode !== "mock";
}
function render(data) {
  latest = data;
  if (data.mode) {
    mode = data.mode;
    showMode();
  }
  if (data.frame) {
    el("frame").value = data.frame.frame;
    el("cycle").textContent = data.frame.auto ? "暂停播放" : "自动播放";
    el("cycle").className = data.frame.auto ? "danger" : "success";
  }
  overview(data);
  cluster(data);
  sources(data);
  keys(data);
  controls();
  charts.sample(data, time(data.at));
}
function disconnected() {
  const empty = { online: false, at: null, qps: null, p99Ms: null };
  return { at: Date.now(), instances: { A: empty, B: empty }, l1: {}, reads: {}, configs: {}, synced: false };
}
async function poll() {
  const id = ++pollId;
  let data;
  try {
    const response = await fetch(endpoint("state"), { signal: AbortSignal.timeout(980) });
    if (!response.ok) throw new Error();
    data = await response.json();
  } catch { data = disconnected(); }
  if (id === pollId) render(data);
}
for (const button of modes) button.onclick = () => {
  if (pending || mode === button.dataset.mode) return;
  mode = button.dataset.mode;
  history.replaceState(null, "", "?mode=" + mode);
  dirty = false;
  draft = null;
  message("receipt", "");
  message("frameError", "");
  showMode();
  render(disconnected());
  charts.clear();
  poll();
};

async function submit(path, data) {
  const config = path === "config";
  const headers = { "Content-Type": "application/json" };
  if (config) headers["X-KV-Revision-B"] = String(draft.B);
  pending = true;
  controls();
  message("receipt", config ? "正在核对版本、写入并复读 A/B 双端…" : "");
  try {
    const response = await fetch(endpoint(path), {
      method: config ? "PUT" : "POST", headers, body: JSON.stringify(data), signal: AbortSignal.timeout(16000)
    });
    const result = await response.json();
    if (!response.ok && !result.instances) {
      message(config ? "receipt" : "frameError", result.message || "请求失败", true);
      return;
    }
    message("frameError", "");
    dirty = false;
    if (config) {
      const lines = Object.entries(result.instances).map(([id, item]) =>
        id + " · 原版本 " + (item.previousRevision ?? "未知") + " → " + (item.applied ? "写入已确认" : "未确认写入") +
        " → 当前版本 " + (item.config?.revision ?? "未知"));
      lines.unshift(result.ok ? "双端写入及复读校验通过" : result.error.message);
      if (result.rollback.attempted) lines.push(result.rollback.succeeded ?
        "已自动回滚，双端恢复核验通过。" : "自动回滚失败或无法核实！请停止压测，检查双端实际配置。");
      message("receipt", lines.join("\n"), !result.ok);
    }
  } catch {
    message(config ? "receipt" : "frameError", "请求中断，结果未知。请停止压测并核对双端实际配置。", true);
  } finally {
    pending = false;
    controls();
    poll();
  }
}
form.onsubmit = event => {
  event.preventDefault();
  const config = { revision: draft.A };
  for (const name of Object.keys(latest.configs.A)) {
    if (name !== "revision") config[name] = fields[name].value;
  }
  for (const name of ["capacity", "ttlMs", "fixedCount"]) config[name] = Number(config[name]);
  config.fixedKeys = config.replicas === "fixed" ? config.fixedKeys.split(/[,，\s]+/).filter(Boolean) : [];
  if (config.replicas !== "fixed") config.fixedCount = 0;
  return submit("config", config);
};
el("frame").onchange = () => submit("mock-frame", { frame: Number(el("frame").value) });
el("cycle").onclick = () => submit("mock-frame", { auto: !latest.frame.auto });
poll();
setInterval(poll, 1000);
