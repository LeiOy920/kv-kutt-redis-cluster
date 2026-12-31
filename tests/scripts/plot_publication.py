"""Render the full formal benchmark as Word-width PNG and editable SVG figures."""
import argparse
from collections import defaultdict
from contextlib import contextmanager
from decimal import Decimal, ROUND_HALF_UP
import tempfile
import warnings
import csv
from dataclasses import dataclass
import json
from pathlib import Path
from statistics import median
import sys
from unittest.mock import patch

import matplotlib as mpl
mpl.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib import font_manager
from matplotlib.patches import FancyArrowPatch, Patch
from matplotlib.text import Text
from matplotlib.ticker import MaxNLocator, NullLocator, StrMethodFormatter
from matplotlib.transforms import ScaledTranslation
import numpy as np

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = "scripts"

from . import metrics, plot, plot_e3_ext as ext
from .plans import ROOT, EXPERIMENTS, variants

MANIFEST = ROOT / "results/formal-20261231/manifest.json"
EXT = ROOT / "results/formal-20261231-e3ext"
REPEATS = (1, 2, 3)
NODES = ("m1", "m2", "m3")
ALGORITHMS = ("固定窗口", "滑动窗口", "CMS")
BASE, BLUE, SKY = "#7D8DA6", "#33507A", "#3E9EB8"
GREEN, RED, GOLD = "#188F7A", "#D14D3B", "#D98E2B"
INK, SLATE, AXIS = "#1E293B", "#334155", "#475569"
STYLE = {
    "font.family": "serif", "font.serif": ["Times New Roman", "Noto Serif SC", "SimSun", "DejaVu Serif"],
    "mathtext.fontset": "stix", "font.size": 7.5, "text.color": INK,
    "axes.unicode_minus": False, "svg.fonttype": "none", "svg.hashsalt": "kv-report",
    "axes.labelsize": 8.5, "axes.labelcolor": SLATE, "axes.edgecolor": AXIS,
    "axes.linewidth": .65, "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False,
    "legend.frameon": False, "legend.fontsize": 7.5, "legend.labelcolor": AXIS,
    "grid.alpha": .14, "grid.color": AXIS, "grid.linewidth": .55, "grid.linestyle": "--",
    "figure.dpi": 300, "savefig.dpi": 300, "savefig.bbox": None,
    **{f"{xy}tick.{k}": v for xy in "xy" for k, v in
       {"direction": "out", "major.size": 2.5, "major.width": .65, "major.pad": 3,
        "color": AXIS, "labelsize": 7.5}.items()},
}


@contextmanager
def typography():
    """Matplotlib resolves generic serif to one face and variable fonts to their default weight."""
    manager = font_manager.fontManager
    with mpl.rc_context(STYLE), warnings.catch_warnings(), tempfile.TemporaryDirectory() as tmp:
        warnings.filterwarnings("error", message=r"Glyph .* missing from .*")
        font_manager.findfont("Times New Roman", fallback_to_default=False)
        faces = [f for f in manager.ttflist if f.name == "Noto Serif SC" and f.style == "normal"]
        if not faces:
            raise ValueError("Noto Serif SC is required")
        original = manager.ttflist[:]
        try:
            if not any(f.weight == 400 for f in faces):
                # The installed Windows VF defaults to ExtraLight. Materialize just the
                # report glyphs at Regular for Agg. SVG retains the editable family name.
                from fontTools import subset
                from fontTools.ttLib import TTFont
                from fontTools.varLib.instancer import instantiateVariableFont
                with TTFont(faces[0].fname) as font:
                    glyphs = subset.Subsetter()
                    glyphs.populate(text=Path(__file__).read_text(encoding="utf-8"))
                    glyphs.subset(font)
                    instantiateVariableFont(font, {"wght": 400}, inplace=True, updateFontNames=True)
                    path = Path(tmp) / "regular.ttf"
                    font.save(path)
                    manager.addfont(path)
            yield
        finally:
            if manager.ttflist != original:
                manager.ttflist[:] = original
                manager._findfont_cached.cache_clear()
                font_manager._get_font.cache_clear()


def set_fonts(fig):
    for text in fig.findobj(Text):
        text.set_fontfamily(STYLE["font.serif"] if not text.get_text().isascii() else "Times New Roman")


def reject_failures(path, failures, fields):
    # plot.collect normally rewrites failed_runs.csv, even for a good batch.
    if failures:
        raise ValueError(f"Rejected {len(failures)} runs: {failures[0]}")


def grouped(rows):
    groups = defaultdict(list)
    for row in rows:
        if row["mode"] != "formal":
            raise ValueError("Expected a formal batch")
        groups[row["experiment"], row["layer"], row["label"]].append(row)
    expected = {(exp, opts["layer"], group + (" " + opts["loss"] if exp == "E6" else ""))
                for exp in EXPERIMENTS for group, _, opts in variants(exp, "both")}
    if groups.keys() != expected or any(tuple(r["repeat"] for r in runs) != REPEATS
                                        for runs in groups.values()):
        raise ValueError("Incomplete or duplicate formal groups/repeats")
    return dict(groups)


def read_bands(root, groups):
    bands = []
    settings = set()
    for (exp, _, label), runs in groups.items():
        if exp != "E6":
            continue
        patterns = []
        for run in runs:
            folder = root / run["runId"]
            plan = metrics.read_json(folder / "plan.json")
            window, step = plan["observationMs"], plan["pollMs"]
            settings.add((window, step, plan["config"]["ttlMs"]))
            with (folder / "reads.csv").open(encoding="utf-8-sig") as file:
                samples = list(csv.DictReader(file))
            times = [int(s["startMs"]) - int(s["committedAt"]) for s in samples]
            classes = [s["classification"] for s in samples]
            stale = [t for t, c in zip(times, classes) if c == "stale"]
            m = run["metrics"]
            if (len(times) * step != window or times != sorted(times) or
                    not 0 <= times[0] <= times[-1] < window or set(classes) - {"stale", "fresh"} or
                    len(stale) / len(times) != m["staleRatio"] or max(stale, default=0) != m["maxStaleMs"]
                    or (classes[-1] == "stale") != m["unrecovered"]):
                raise ValueError(f"Inconsistent E6 reads for {label}")
            patterns.append(classes)
            if run["repeat"] == REPEATS[0]:
                bands.append((label, np.array(times) / 1000, classes))
        if any(pattern != patterns[0] for pattern in patterns):
            raise ValueError(f"E6 classification changes between repeats for {label}")
    config, = settings
    return sorted(bands, key=lambda b: (b[0][0], b[0].endswith("drop"))), config


def json_lines(path):
    with path.open(encoding="utf-8-sig") as file:
        return [json.loads(line) for line in file]


def read_detection(root, groups):
    """Truth covers the preceding bucket. Detector levels take effect at tMs."""
    tracks = []
    for group in "ABC":
        patterns = []
        for run in groups["E3", "offline", group]:
            folder = root / run["runId"]
            duration = metrics.read_json(folder / "plan.json")["durationSec"]
            with (folder / "events.csv").open(encoding="utf-8-sig") as file:
                rows = list(csv.DictReader(file))
            expected = [(t * 1000, key) for t in range(1, duration + 1) for key in "XY"]
            if [(int(r["tMs"]), r["key"].split(":")[-1]) for r in rows] != expected:
                raise ValueError("Missing or unordered E3 buckets")
            truth, levels = np.array([[int(r["truth"]), int(r["level"])] for r in rows]).T.reshape(2, -1, 2)
            hot = levels > 0
            tp = np.count_nonzero(hot & (truth == 1))
            m = run["metrics"]
            if (not np.isin(truth, [0, 1]).all() or (levels < 0).any() or
                    m["precision"] != tp / hot.sum() or m["recall"] != tp / truth.sum()):
                raise ValueError("E3 classifications disagree with metrics")
            patterns.append((truth, levels))
        truth, levels = patterns[0]
        if any(not np.array_equal(pattern, patterns[0]) for pattern in patterns[1:]):
            raise ValueError("E3 detection differs between repeats")
        if not tracks:
            tracks.append(truth.astype(bool))
        elif not np.array_equal(tracks[0], truth):
            raise ValueError("E3 algorithms used different ground truth")
        tracks.append(np.vstack(([False, False], levels[:-1] > 0)))
    return np.array(tracks).transpose(0, 2, 1)


def read_swaps(root, runs):
    traces, timelines, addresses = [], [], []
    for run in runs:
        folder = root / run["runId"]
        plan = metrics.read_json(folder / "plan.json")
        slots = metrics.read_json(folder / "slots.json")
        addresses.append({v["nodeId"]: key for key, v in slots.items()})
        frames = json_lines(folder / "metrics.jsonl")
        stats, issues = metrics.poll_metrics(plan, frames)
        events = [e for side in "AB" for e in json_lines(folder / f"events-{side}.jsonl")]
        swaps = metrics.timeline(plan, events, stats["busyShare"], frames[0]["formalStartMs"])
        if issues or swaps != run["metrics"]["timeline"] or [s["swapSec"] for s in swaps] != plan["swapSec"]:
            raise ValueError("E7 timeline differs from samples")
        # The counter at second i+1 describes [i, i+1), as in metrics.recovery.
        traces.append([[next(n["readQps"] for n in f["nodes"] if n["nodeId"] == node)
                        for f in frames[1:]] for node in NODES])
        timelines.append(swaps)
    if any(a != addresses[0] for a in addresses) or set(addresses[0]) != set(NODES):
        raise ValueError("Inconsistent E7 slot owners")
    if any([(s["swapSec"], s["key"]) for s in swaps] !=
           [(s["swapSec"], s["key"]) for s in timelines[0]] for swaps in timelines):
        raise ValueError("Inconsistent E7 switches")
    return np.array(traces), timelines, addresses[0]


@dataclass
class Data:
    batch: str
    extension: str
    groups: dict
    report: dict
    samples: dict
    alpha: float
    bands: list
    config: tuple
    traces: np.ndarray
    timelines: list
    addresses: dict
    detection_tracks: np.ndarray

    def values(self, exp, key, layer="http", scale=1):
        groups = {label: runs for (e, l, label), runs in self.groups.items() if (e, l) == (exp, layer)}
        order = [b[0] for b in self.bands] if exp == "E6" else sorted(groups)
        return np.array([[plot.metric(r, key) for r in groups[label]] for label in order],
                        dtype=float) * scale

    def extended(self, name, algorithm, key):
        return np.array([[s[key] for s in self.samples[name, size, algorithm]]
                         for size in self.report["sizes"][name]])

    def delays(self, index):
        return np.array([[t[index][field] - t[index]["swapSec"] for t in self.timelines]
                         for field in ("detectSec", "createSec", "recoveredAtSec", "reclaimSec")])


def collect(manifest, extension):
    batch, root = manifest.parent, manifest.parent.parent
    with patch.object(plot, "write_csv", reject_failures):
        groups = grouped(plot.collect(manifest))
    report, samples = ext.collect(extension)
    if report["sizes"] != ext.GRID or report["repeats"] != len(REPEATS):
        raise ValueError("Expected full E3-Ext grid and three repeats")
    alpha, = {metrics.read_json(root / r["runId"] / "plan.json")["alpha"]
              for r in groups["E2", "http", "B"]}
    return Data(batch.name, extension.name, groups, report, samples, alpha,
                *read_bands(root, groups), *read_swaps(root, groups["E7", "http", "A"]),
                read_detection(root, groups))


def canvas(height, rows=1, cols=2, *, left=.55, right=.15, bottom=.43, top=.45,
           hgap=.76, vgap=.82):
    fig, grid = plt.subplots(rows, cols, figsize=(7, height), squeeze=False)
    w = (7 - left - right - (cols - 1) * hgap) / cols
    h = (height - bottom - top - (rows - 1) * vgap) / rows
    fig.subplots_adjust(left=left / 7, right=1 - right / 7, bottom=bottom / height,
                        top=1 - top / height, wspace=hgap / w, hspace=vgap / h)
    return fig, grid.ravel()


def panel(ax, letter, title, unit="", note="", color=GREEN, *, margin=.46, rise=.20):
    fig, box = ax.figure, ax.get_position()
    y = box.y1 + rise / fig.get_figheight()
    x = box.x0 - margin / 7
    fig.text(x, y, letter, size=10.5, weight="bold", va="center")
    fig.text(x + .215 / 7, y, title, size=9, va="center")
    if note:
        fig.text(box.x1, y, note, color=color, ha="right", va="center")
    if unit:
        ax.set_ylabel(unit)
        ax.grid(axis="y")
        ax.yaxis.set_major_locator(MaxNLocator(5, min_n_ticks=3))
        ax.yaxis.set_major_formatter(StrMethodFormatter("{x:g}"))


def legend(ax, handles, *, y=1, loc="lower right"):
    return ax.legend(handles=handles, ncols=len(handles), loc=loc, bbox_to_anchor=(1, y),
                     handlelength=1.45, handletextpad=.45, columnspacing=1.1, borderaxespad=0)


def key(color, label):
    return Patch(facecolor=mpl.colors.to_rgba(color, .42), edgecolor=color, lw=.9, label=label)


def symbol(color, marker, label):
    return Line2D([], [], ls="", marker=marker, color=color, ms=4.5, label=label)


def change(data):
    return f"{multiple(data) - 1:+.1%}"


def multiple(data):
    return median(data[-1]) / median(data[0])


def label_at(ax, x, y, text, *, dx=0, dy=5, color=INK, ha="center", va=None):
    return ax.annotate(text, (x, y), (dx, dy), textcoords="offset points", ha=ha,
                       va=va or ("bottom" if dy >= 0 else "top"), color=color,
                       zorder=6, annotation_clip=False)


def categories(ax, names, unit, *, grid=True):
    ax.set_yticks(range(len(names)), names)
    ax.set_ylim(len(names) - .5, -.5)
    ax.tick_params(axis="y", length=0, pad=5)
    ax.set_xlabel(unit)
    ax.grid(grid, axis="x")
    ax.spines["left"].set_visible(False)


def median_dot(ax, x, y, color, marker="o", size=40):
    ax.scatter(x, y, s=size, marker=marker, facecolor=color, edgecolor="white",
               linewidth=.8, zorder=5, clip_on=False)


def observations(ax, x, y, color):
    ax.scatter(x, y, s=12, facecolor=mpl.colors.to_rgba(color, .56), edgecolor=color,
               linewidth=.35, zorder=4, clip_on=False)


def trajectory(ax, x, y, colors):
    centers = np.column_stack((np.median(x, axis=1), np.median(y, axis=1)))
    for xs, ys, (u, v), color in zip(x, y, centers, colors, strict=True):
        observations(ax, xs, ys, color)
        median_dot(ax, u, v, color, size=49)
    return centers


def arrow(ax, start, end, curve=0):
    ax.add_patch(FancyArrowPatch(start, end, arrowstyle="-|>", mutation_scale=8,
                                 connectionstyle=f"arc3,rad={curve}", shrinkA=5, shrinkB=5,
                                 lw=.85, ls=(0, (3, 2)), color=BASE, alpha=.8))


def stack(ax, y, left, width, color, height):
    return ax.barh(y, width, left=left, height=height, facecolor=mpl.colors.to_rgba(color, .38),
                   edgecolor=color, linewidth=.9)[0]


def lollipops(ax, names, unit, values, colors, labels, *, repeats=True, negative=False):
    categories(ax, names, unit)
    for i, (samples, color, text) in enumerate(zip(values, colors, labels, strict=True)):
        mid = median(samples)
        ax.plot([0, mid], [i, i], color=color, lw=1.2, alpha=.72)
        if repeats:
            observations(ax, samples, i + np.linspace(-.18, .18, len(samples)), color)
        median_dot(ax, mid, i, color, size=32)
        edge = (min if negative else max)(samples) if repeats else mid
        label_at(ax, edge, i, text, dx=-6 if negative else 6, dy=0, va="center",
                 ha="right" if negative else "left", color=color if color in (GREEN, RED) else SLATE)


def storage(d):
    fig, axes = canvas(3.35, left=.59, right=.15, hgap=.73, bottom=.52, top=.4)
    for i, (ax, layer) in enumerate(zip(axes, ("http", "kv"))):
        qps = d.values("E1", "qps", layer, .001)
        latency = d.values("E1", "p99Ms", layer)
        title = "纯 KV 层权衡" if i else "HTTP 端到端权衡"
        panel(ax, "ab"[i], title, ("纯 KV" if i else "HTTP") + " P99 延迟 (ms)", margin=.51)
        ax.set_xlabel("纯 KV 吞吐量 (k ops/s)" if i else "HTTP 吞吐量 (k req/s)")
        ax.margins(x=.16, y=.22)
        ax.xaxis.set_major_locator(MaxNLocator(5))
        centers = trajectory(ax, qps, latency, [BASE, BLUE, GREEN][i:])
        for j, (start, end) in enumerate(zip(centers, centers[1:])):
            arrow(ax, start, end, 1.25 if j else (.16 if not i else 0))
        if i:
            positions = [(-7, 6, "right"), (7, -2, "left")]
            note = f"Cluster 较单机  {change(latency)} P99"
        else:
            positions = [(8, 4, "left"), (-10, -9, "right"), (-4, 9, "center")]
            note = f"Cluster 较 SQL  {multiple(qps):.2f}× QPS, {change(latency)} P99"
        for (x, y), name, (dx, dy, ha) in zip(centers, ["PostgreSQL", "单机 Redis", "Redis Cluster"][i:], positions):
            label_at(ax, x, y, name, dx=dx, dy=dy, ha=ha)
        ax.text(.035, .96, note, transform=ax.transAxes, va="top", color=GREEN)
        ax.text(.96, .55 if not i else .10, "更优方向 ↘" if i else "更优方向 (高吞吐·低延迟) ↘",
                transform=ax.transAxes, ha="right", color=AXIS)
    return fig


def imbalance(d):
    fig, (a, b) = canvas(3.35, left=.64, bottom=.54, top=.43, right=.20, hgap=.85)
    panel(a, "a", "三主读负载偏移", "主节点读 QPS (req/s)", margin=.56)
    colors = [BLUE, SKY, RED]
    runs = np.array([d.values("E2", f"masterReadQps.{node}") for node in NODES])
    qps = np.median(runs, axis=2)
    a.set_xlim(-.54, 1.54)
    a.margins(y=.13)
    a.set_xticks([0, 1], ["均匀流量 (Uniform)", f"偏斜流量 (Zipf α={d.alpha:g})"])
    offsets = (np.argsort(np.argsort(qps[:, 0])) - 1) * 16
    for node, samples, values, color, offset in zip(NODES, runs, qps, colors, offsets):
        a.plot([0, 1], values, color=color, lw=1.5)
        for j, val in enumerate(values):
            observations(a, j + np.linspace(-.045, .045, len(REPEATS)), samples[j], color)
            median_dot(a, j, val, color, size=32)
            label_at(a, j, val, f"{node}  {val:.0f}", dx=9 if j else -17, dy=0 if j else offset,
                     color=color, ha="left" if j else "right", va="center")
        a.annotate("", (0, values[0]), (-15, offset), textcoords="offset points",
                   arrowprops=dict(arrowstyle="-", color=color, lw=.55, shrinkB=4, shrinkA=0))
    panel(b, "b", "主节点读负载份额", margin=.72)
    categories(b, ["均匀流量", "Zipf 偏斜"], "读负载份额 (%)", grid=False)
    b.set_xlim(0, 100)
    b.set_ylim(1.45, -.86)
    cv = d.values("E2", "cv")
    ideal = 100 / len(NODES)
    shares = qps / qps.sum(axis=0) * 100
    for j, row in enumerate(shares.T):
        left = 0
        for width, color in zip(row, colors):
            bar = stack(b, j, left, width, color, .36)
            # An interior percentage belongs to its segment, with clearance on every side.
            center = left + width / 2
            if left < ideal < center and center - ideal < 7:
                center = (ideal + left + width) / 2
            label = b.text(center, j, f"{width:.1f}%", ha="center", va="center")
            label.set_gid(f"share-{j}-{color[1:]}")
            bar.set_gid("segment-" + label.get_gid())
            left += width
        note = f"CV = {median(cv[j]):.4f}" + (f"  ({multiple(cv):.2f}×)" if j else "")
        b.text(0, j - .32, note, va="center", color=RED if j else SLATE)
        b.plot([ideal, ideal], [j - .215, j + .215], color=SLATE, lw=.75, ls="--")
    b.text(ideal, .34, f"均分 {ideal:.1f}%", color=AXIS, ha="center", va="center")
    legend(b, [key(c, n) for c, n in zip(colors, NODES)], y=.99)
    return fig


def composite(left, bottom_left, bottom_right, width):
    fig = plt.figure(figsize=(7, 4.85))
    top = fig.add_axes([left / 7, 2.84 / 4.85, (6.81 - left) / 7, 1.52 / 4.85])
    lower = [fig.add_axes([x / 7, .5 / 4.85, width / 7, 1.40 / 4.85])
             for x in (bottom_left, bottom_right)]
    return fig, top, *lower


def detection(d):
    fig, top, b, c = composite(.72, .68, 4.10, 2.69)
    panel(top, "a", "热点真值与检测轨迹", margin=.64)
    categories(top, ["真实热点", *ALGORITHMS], "时间 (s)", grid=False)
    duration = d.detection_tracks.shape[-1]
    top.set_xlim(0, duration)
    for i, pair in enumerate(d.detection_tracks):
        for j, (mask, color) in enumerate(zip(pair, (BLUE, GREEN))):
            y = i + (j - .5) * .32
            edges = np.flatnonzero(np.diff(np.r_[False, mask, False])).reshape(-1, 2)
            for start, end in edges:
                stack(top, y, start, end - start, color, .26)
    for sec in np.flatnonzero(np.diff(d.detection_tracks[0], axis=1).any(axis=0)) + 1:
        top.axvline(sec, color=AXIS, ls="--", lw=.7)
    legend(top, [key(BLUE, "热点 X"), key(GREEN, "热点 Y")], y=1.03)
    for ax, letter, title, unit, fields, names, lim, scale in [
        (b, "b", "检测准确性", "比例 (%)", ("precision", "recall"), ("精确率", "召回率"), (50, 105), 100),
        (c, "c", "状态响应延迟", "延迟 (s)", ("detectDelayMs", "exitDelayMs"), ("识别延迟", "退出延迟"), (0, 24), .001)
    ]:
        panel(ax, letter, title, margin=.6, rise=.31)
        categories(ax, ALGORITHMS, unit)
        ax.set_xlim(lim)
        data = [np.median(d.values("E3", k, "offline", scale), axis=1) for k in fields]
        for i, (left, right) in enumerate(zip(*data)):
            ax.plot([left, right], [i, i], lw=1.15, color=BASE, alpha=.65)
            for k, (x, color, marker) in enumerate(zip((left, right), (BLUE, GREEN), ("o", "D"))):
                median_dot(ax, x, i, color, marker, 34)
                text = f"{x:.1f}%" if ax is b else f"{x:g} s"
                label_at(ax, x, i, text, dx=5 if k else -5, dy=0, color=color,
                         ha="left" if k else "right", va="center")
        legend(ax, [symbol(BLUE, "o", names[0]), symbol(GREEN, "D", names[1])], y=1.01)
    return fig


def boundaries(d):
    fig, axes = canvas(5.2, 2, left=.57, right=.23, bottom=.5, top=.65, vgap=.96, hgap=.78)
    sizes = d.report["sizes"]
    fields = [("memory", "netHeapBytes", "净堆内存占用", "净堆内存 (MiB)", "键数 N"),
              ("memory", "peakRssBytes", "进程峰值 RSS", "峰值 RSS (MiB)", "键数 N"),
              ("collision", "precision", "近阈值噪声下的精确率", "精确率 (%)", "背景键数 B"),
              ("capacity", "recall", "并发多热点召回率", "召回率 (%)", "并发热点数 K")]
    styles = [(BLUE, "-"), (SKY, "--"), (GREEN, "-")]
    for i, (ax, (name, field, title, unit, xlabel)) in enumerate(zip(axes, fields)):
        memory = name == "memory"
        x = sizes[name]
        samples = [d.extended(name, alg, field) * (1 / ext.MIB if memory else 100)
                   for alg in ext.ALGORITHMS]
        mid = np.median(samples, axis=2)
        note = f"CMS {mid[-1,-1] / mid[0,-1] - 1:+.1%}" if memory else ""
        panel(ax, "abcd"[i], title, unit, note)
        ax.set_xlabel(xlabel)
        if memory:
            ax.set_xscale("log")
            ax.set_xlim(x[0] / 1.4, x[-1] * 1.4)
            ax.set_xticks(x, [ext.compact(t) for t in x])
            ax.xaxis.set_minor_locator(NullLocator())
            if i == 0:
                ax.set_yscale("log")
                ax.set_ylim(.1, max(200, np.max(samples) * 1.25))
                ax.set_yticks([.1, 1, 10, 100], ["0.1", "1", "10", "100"])
                ax.yaxis.set_minor_locator(NullLocator())
            else:
                ax.set_ylim(0, np.max(samples) * 1.17)
                crossing = next(j for j in range(1, len(x)) if mid[-1, j] < min(mid[:-1, j]))
                lo, hi = x[crossing - 1:crossing + 1]
                ax.axvspan(lo, hi, color=BASE, alpha=.12)
                label_at(ax, (lo * hi)**.5, ax.get_ylim()[1] * .65,
                         f"{ext.compact(lo)}–{ext.compact(hi)}\nRSS 交叉", color=SLATE)
        else:
            ax.set_ylim(-4, 115)
            ax.set_yticks(range(0, 101, 25))
            ax.set_xticks(x, [f"{t:,}" for t in x])
            ax.margins(x=.055)
        for j, (color, ls) in enumerate(styles):
            ax.plot(x, mid[j], ls=ls, lw=1.5, color=color, zorder=3)
            # Display-space offsets keep coincident repeats visible on both log and linear axes.
            for k in range(len(REPEATS)):
                shift = ScaledTranslation(((j - 1) * 5.8 + (k - 1) * 1.9) / 72, 0, fig.dpi_scale_trans)
                ax.scatter(x, samples[j][:, k], transform=ax.transData + shift, color=color,
                           s=7, linewidths=.5, edgecolors="white", zorder=4, clip_on=False)
        if name == "collision":
            fp = np.median(d.extended(name, "cms", "fp"), axis=1)
            label_at(ax, x[-1], 69, "CMS 误报数 (FP)\n" + " / ".join(f"{v:g}" for v in fp),
                     ha="right", color=SLATE)
        if name == "capacity":
            cap = d.report["detector"]["cms"]["candidates"]
            ax.axvline(cap, color=SLATE, lw=.9, ls="--")
            label_at(ax, cap, 30, f"候选上限 = {cap}", dx=-5, ha="right", color=SLATE)
            for t, v in zip(x, mid[-1]):
                if t > cap:
                    label_at(ax, t, v, f"{v:.1f}%", dx=14 if t != x[-1] else -2,
                             ha="left" if t != x[-1] else "right", dy=0 if t != x[-1] else -6)
    fig.legend([Line2D([], [], color=c, ls=ls, lw=1.6) for c, ls in styles], ALGORITHMS,
               loc="upper center", ncols=3, bbox_to_anchor=(.5, .998))
    return fig


def routing(d):
    fig, (a, b) = canvas(3.65, left=1.14, right=.17, hgap=.74, bottom=.51, top=.43)
    labels = ["无副本", "固定 1 副本", "固定 2 副本（轮询）", "自适应（滑窗）",
              "固定 2 副本（随机）", "固定 2 副本（延迟）"]
    colors = [BASE, BLUE, SKY, GOLD, RED, GREEN]
    cv = d.values("E4", "cv")
    order = np.argsort(-np.median(cv, axis=1))
    panel(a, "a", "三主负载均衡", note="延迟路由 " + change(cv), margin=1.05)
    lollipops(a, np.array(labels)[order], "变异系数 CV", cv[order], np.array(colors)[order],
              [f"{median(v):.4f}" for v in cv[order]])
    a.set_xlim(0, cv.max() * 1.28)
    panel(b, "b", "副本分流与尾延迟", "HTTP P99 延迟 (ms)", margin=.54)
    b.set_xlabel("头号热点副本分流比 (%)")
    split, p99 = d.values("E4", "splitRatio", scale=100), d.values("E4", "p99Ms")
    centers = trajectory(b, split, p99, colors)
    b.set_xlim(-5, split.max() * 1.21)
    b.set_ylim(p99.min() - .29 * np.ptp(p99), p99.max() + .13 * np.ptp(p99))
    for (x, y), name, (dx, dy), color in zip(centers, ["无副本", "单副本", "轮询", "自适应", "随机", "延迟路由"],
                                             [(9, 5), (-11, 14), (-23, -7), (9, 13), (10, 2), (-12, -12)], colors):
        ha = "left" if dx > 0 else "right"
        label_at(b, x, y, name, dx=dx, dy=dy, color=color, ha=ha, va="center")
        b.annotate("", (x, y), (dx - np.sign(dx) * 2, dy), textcoords="offset points",
                   arrowprops=dict(arrowstyle="-", lw=.6, color=color, shrinkB=4, shrinkA=0))
    x, y = centers[-1]
    b.scatter(x, y, s=155, facecolor="none", edgecolor=GREEN, ls="--", lw=.8)
    b.text(.04, .95, "更优方向 ↘", transform=b.transAxes, va="top", color=AXIS)
    b.text(.04, .045, f"{x:.2f}% · {y:.1f} ms · CV {median(cv[-1]):.3f}", transform=b.transAxes, color=GREEN)
    return fig


def cache(d):
    fig, (a, b) = canvas(3.4, left=.96, right=.17, hgap=.76, bottom=.5, top=.55)
    names = ["关闭 L1", "LRU", "LFU", "热点准入 (Hot)"]
    panel(a, "a", "窗口读流量构成", margin=.88, rise=.30)
    order = [0, 3, 1, 2]
    categories(a, [names[i] for i in order], "窗口读请求量 (×10³ reads)")
    redis = d.values("E5", "redisReads", scale=.001)
    hits = d.values("E5", "l1Hits", scale=.001)
    rates = d.values("E5", "l1HitRate")
    a.set_ylim(3.42, -.72)
    for y, i in enumerate(order):
        local, remote = median(hits[i]), median(redis[i])
        if local:
            stack(a, y, 0, local, GREEN, .32)
        stack(a, y, local, remote, BASE, .32)
        note = (f"L1 {median(rates[i]):.1%} · Redis {change(redis[:i+1])}" if i else
                f"Redis {remote:.1f}k  (基线)")
        a.text(0, y - .34, note, va="center", color=SLATE)
    legend(a, [key(GREEN, "L1 本机命中"), key(BASE, "穿透至 Redis")], y=1.01)
    panel(b, "b", "后端减压与尾延迟", "HTTP P99 延迟 (ms)", margin=.55, rise=.30)
    b.set_xlabel("后端 Redis 读取量 (×10³ reads)")
    b.margins(x=.14, y=.15)
    centers = trajectory(b, redis, d.values("E5", "p99Ms"), [BASE, BLUE, GREEN, GOLD])
    for point, curve in zip(centers[1:], (-.14, .24, -.04)):
        arrow(b, centers[0], point, curve)
    for (x, y), name, (dx, dy) in zip(centers, [*names[:3], "Hot"], [(-9, -7), (-1, -9), (9, 6), (9, 0)]):
        label_at(b, x, y, name, dx=dx, dy=dy, ha="right" if dx < 0 else "left" if dx else "center",
                 va="center" if not dy else None)
    return fig


def consistency(d):
    fig, top, b, c = composite(1.12, 1.1, 4.52, 2.29)
    window, _, ttl = (v / 1000 for v in d.config)
    names = {"A": "TTL", "B": "Pub/Sub", "C": "Hybrid"}
    labels = []
    panel(top, "a", "跨实例读取状态", margin=1.04)
    top.set_xlim(0, window)
    for i, (label, times, classes) in enumerate(d.bands):
        state = "丢通知" if label.endswith("drop") else "正常"
        labels.append(f"{names[label[0]]} ({state})")
        edges = np.r_[0, (times[1:] + times[:-1]) / 2, window]
        for value, color in [("stale", RED), ("fresh", GREEN)]:
            cells = [(l, r - l) for l, r, c0 in zip(edges, edges[1:], classes) if c0 == value]
            if cells:
                top.broken_barh(cells, (i - .30, .60), facecolors=mpl.colors.to_rgba(color, .45),
                                linewidth=0, antialiased=False)
                top.barh(i, sum(w for _, w in cells), left=cells[0][0], height=.60,
                         facecolor="none", edgecolor=color, lw=.9)
    categories(top, labels, "提交后时间 (s)", grid=False)
    top.set_xticks(np.arange(0, window + 1))
    top.axvline(ttl, lw=.8, ls="--", color=SLATE)
    label_at(top, ttl, -.5, f"TTL = {ttl:g} s", color=SLATE)
    legend(top, [key(RED, "旧读 (Stale)"), key(GREEN, "新读 (Fresh)")], y=1.02)
    panel(b, "b", "旧读比例", margin=1.02)
    panel(c, "c", "最长观测旧读窗口", margin=1.02)
    ratios = d.values("E6", "staleRatio", "consistency", 100)
    windows = d.values("E6", "maxStaleMs", "consistency", .001)
    colors = [RED if c0[-1] == "stale" else GREEN if "stale" not in c0 else BLUE
              for _, _, c0 in d.bands]
    fraction = [f"{median(v):g}%" for v in ratios]
    duration = [f"未恢复 (>{window:g} s)" if color == RED else f"{median(v):g} s"
                for color, v in zip(colors, windows)]
    lollipops(b, labels, "旧读比例 (%)", ratios, colors, fraction)
    lollipops(c, labels, "旧读窗口 (s)", windows, colors, duration)
    b.set_xlim(0, 120)
    b.set_xticks(range(0, 101, 25))
    c.set_xlim(0, window * 1.52)
    c.set_xticks(np.linspace(0, window, 6))
    return fig


def drift(d):
    fig, (a, b) = canvas(4.9, 2, 1, left=.78, right=.21, top=.56, bottom=.49, vgap=1.03)
    panel(a, "a", "热点漂移与主节点负载", "主节点读 QPS (req/s)", margin=.70, rise=.34)
    panel(b, "b", "切换后的阶段响应时间", margin=.70, rise=.34)
    a.set_xlabel("正式窗口时间 (s)")
    duration = d.traces.shape[-1]
    x = np.arange(duration + 1)
    handles = []
    for node, color, runs in zip(NODES, (BLUE, SKY, GOLD), d.traces.transpose(1, 0, 2)):
        key_name = d.addresses[node].split(":")[-1]
        runs = np.pad(runs, ((0, 0), (0, 1)), mode="edge")
        a.fill_between(x, runs.min(axis=0), runs.max(axis=0), step="post", color=color, alpha=.16, lw=0)
        line, = a.step(x, np.median(runs, axis=0), where="post", color=color, lw=1.5,
                       label=f"{node} ({key_name})")
        handles.append(line)
    a.set_xlim(0, duration)
    low, high = d.traces.min(), d.traces.max()
    span = high - low
    a.set_ylim(max(0, low - .13 * span), high + .54 * span)
    a.set_yticks([v for v in a.get_yticks() if low <= v <= high])
    a.set_xticks(np.arange(0, duration + 1, 5))
    owners = {v: k for k, v in d.addresses.items()}
    delays, switches = [], []
    for index, swap in enumerate(d.timelines[0]):
        sec, node = swap["swapSec"], owners[swap["key"]]
        delay = d.delays(index)
        delays.append(delay)
        switches.append(f"第{'一二'[index]}次切换 ({sec} s → {node})")
        a.axvline(sec, ls="--", lw=.85, color=SLATE, ymax=.70)
        label_at(a, sec, high + .095 * span, f"t = {sec} s  切换至 {node}", color=SLATE, dy=1)
        for phase, marker, color, desc in [(1, "^", RED, "建副本"), (2, "D", GREEN, "负载恢复")]:
            t = sec + median(delay[phase])
            qps = np.median(d.traces[:, NODES.index(node), int(t)])
            a.scatter(t, qps, marker=marker, color=color, s=24, linewidth=.6,
                      edgecolor="white", zorder=5)
            if index == 0:
                handles.append(Line2D([], [], ls="", marker=marker, color=color, ms=4, label=desc))
    legend(a, handles, y=1.03)
    labels = ["热点识别", "建立副本", "负载恢复", "回收旧副本"]
    categories(b, labels, "距切换耗时 (s)")
    b.set_xlim(0, np.max(delays) * 1.13)
    handles = []
    for j, (samples, color, marker) in enumerate(zip(delays, (BLUE, GREEN), ("o", "D"))):
        handles.append(symbol(color, marker, switches[j]))
        for i, runs in enumerate(samples):
            y = i + (j - .5) * .42
            b.plot([min(runs), max(runs)], [y, y], lw=1.1, color=color)
            observations(b, runs, y + np.linspace(-.08, .08, len(runs)), color)
            median_dot(b, median(runs), y, color, marker, 27)
            label_at(b, max(runs), y, f"{median(runs):.3f} s", dx=6, dy=0, va="center", ha="left", color=color)
    legend(b, handles, y=1.02)
    return fig


def signed(value):
    # Repeating fractions in raw QPS differences may land just below a decimal half.
    rounded = Decimal(str(round(float(value), 9))).quantize(Decimal(".1"), rounding=ROUND_HALF_UP)
    return f"{rounded:+.1f}" if rounded else "0"


def ablation(d):
    fig, (a, b, c, e) = canvas(5.2, 2, left=.86, right=.56, hgap=1.03, bottom=.49, top=.56, vgap=.97)
    labels = ["原生 Cluster", "+ 热点检测", "+ 动态副本", "+ 本地缓存", "全开优化"]
    colors = [BASE, BLUE, SKY, GOLD, GREEN]
    redis = d.values("E8", "redisReads", scale=.001)
    panel(a, "a", "后端 Redis 读取量", note=change(redis), margin=.77, rise=.32)
    lollipops(a, labels, "读取量 (×10³ reads)", redis, colors, [f"{median(v):.1f}k" for v in redis])
    a.set_xlim(0, redis.max() * 1.29)
    busy = d.values("E8", "maxReadQps")
    panel(b, "b", "最忙主节点与三主 CV", "读 QPS (req/s)", change(busy), margin=.70, rise=.32)
    peaks = np.median(busy, axis=1)
    x = np.arange(len(labels))
    b.bar(x, peaks, width=.43, color=mpl.colors.to_rgba(BLUE, .38), edgecolor=BLUE, lw=.9)
    b.set_xticks(x, ["原生\nCluster", "+ 热点\n检测", "+ 动态\n副本", "+ 本地\n缓存", "全开\n优化"])
    b.set_ylim(0, peaks.max() * 1.53)
    b.tick_params(axis="y", colors=BLUE)
    b.yaxis.label.set_color(BLUE)
    b.spines["left"].set_color(BLUE)
    for i, v in enumerate(peaks):
        label_at(b, i, v, f"{v:,.0f}", color=BLUE, dy=4, dx=-4 if i == 1 else 0)
    cv = np.median(d.values("E8", "cv"), axis=1)
    twin = b.twinx()
    twin.spines[["left", "bottom"]].set_visible(False)
    twin.spines["right"].set_visible(True)
    twin.spines["right"].set_color(GREEN)
    twin.set_ylabel("CV", color=GREEN, labelpad=2)
    twin.tick_params(axis="y", colors=GREEN)
    twin.set_ylim(0, max(cv) * 1.13)
    twin.yaxis.set_major_locator(MaxNLocator(4))
    line, = twin.plot(cv, color=GREEN, lw=1.35, marker="o", ms=4, mfc="white",
                      label=f"CV  {cv[0]:.3f} → {cv[-1]:.3f}")
    legend(twin, [key(BLUE, "读 QPS"), line], y=1.01)
    for ax, letter, title, unit, field, note in [
        (c, "c", "相对基线的吞吐量变化", "ΔQPS (req/s)", "deltaQps", change(d.values("E8", "qps"))),
        (e, "d", "相对基线的尾延迟变化", "ΔP99 (ms)", "deltaP99Ms", "")
    ]:
        data = d.values("E8", field)
        panel(ax, letter, title, note=note, color=RED, margin=.77)
        ax.axvline(0, lw=.75, ls="--", color=AXIS)
        lollipops(ax, labels, unit, data, [*colors[:-1], RED],
                  [signed(median(v)) for v in data], repeats=False, negative=ax is c)
        limit = max(abs(np.median(data, axis=1)))
        ax.set_xlim(*((-1.31 * limit, .05 * limit) if ax is c else (-.05 * limit, limit * 1.28)))
    return fig


FIGURES = {
    "Fig1-E1": (storage, "不同存储底座的 HTTP 与纯 KV 性能"),
    "Fig2-E2": (imbalance, "均匀与 Zipf 偏斜流量下的主节点读负载"),
    "Fig3a-E3": (detection, "标准轨迹下三种热点检测算法的准确性与响应延迟"),
    "Fig3b-E3-ext": (boundaries, "高基数内存开销、碰撞误报与并发热点容量边界"),
    "Fig4-E4": (routing, "逻辑副本数量与读路由策略对负载均衡和 HTTP 性能的影响"),
    "Fig5-E5": (cache, "四种 L1 本地缓存策略的命中率、后端读取量与尾延迟"),
    "Fig6-E6": (consistency, "跨实例失效机制在通知正常与丢失时的旧读窗口"),
    "Fig7-E7": (drift, "热点漂移时的主节点负载变化与副本响应时间"),
    "Fig8-E8": (ablation, "全链路模块消融中的后端减压与端到端性能权衡"),
}


def captions(d):
    window, poll, ttl = d.config
    p99 = d.values("E8", "p99Ms")
    cv = d.values("E8", "cv")
    sizes = d.report["sizes"]
    cap = d.report["detector"]["cms"]["candidates"]
    reductions = [change([d.extended("memory", alg, k)[-1] for alg in ("fixed", "cms")])
                  for k in ("netHeapBytes", "peakRssBytes")]
    recovery = [d.delays(i)[2] for i in range(len(d.timelines[0]))]
    durations = "、".join(f"{median(r):g} s（范围 {min(r):g}–{max(r):g} s）" for r in recovery)
    notes = [
        f"a 为 HTTP 端到端请求，b 为纯 KV 操作。小点为各轮观测，大点取两轴各自的中位数，虚线箭头连接不同架构。Redis Cluster 的 HTTP 吞吐量为 PostgreSQL 的"
        f" {multiple(d.values('E1', 'qps')):.2f} 倍，P99 变化 {change(d.values('E1', 'p99Ms'))}。"
        f"纯 KV 的 P99 相对单机 Redis 变化 {change(d.values('E1', 'p99Ms', 'kv'))}。"
        "两层的计时边界不同，纯 KV 实验未包含 PostgreSQL。",
        f"a 连接各主节点在两种流量下的读 QPS 中位数，小点为各轮观测。b 按三主读 QPS 中位数归一化显示份额，虚线表示均分。CV 为每轮三主读 QPS 总体标准差与均值之比，图示其中位数。"
        f"Zipf（α={d.alpha:g}）下 CV 是均匀流量的 {multiple(d.values('E2', 'cv')):.2f} 倍。"
        "最忙节点取决于键与槽位映射。",
        f"a 展示 {d.detection_tracks.shape[-1]} s 回放。上带为热点 X，下带为热点 Y，虚线标出真值切换。"
        "真值对应采样前一秒，检测等级大于零时从采样时刻起标为活跃。三轮轨迹一致。"
        "b、c 的哑铃端点分别表示精确率与召回率、识别与退出延迟的中位数。"
        "标准轨迹下的结果不能外推至高基数或大量并发热点。",
        f"a、b 中，键数达到 {sizes['memory'][-1]:,} 时，CMS 相对固定窗口的净堆和峰值 RSS "
        f"分别变化 {reductions[0]} 和 {reductions[1]}。净堆不含 ArrayBuffers，RSS 包含 Node.js 运行时。"
        "交叉区间由相邻采样档位界定。c 中 FP 按背景键数从小到大列出，d 中虚线表示 "
        f"CMS 候选上限 {cap}。点为各轮观测，横向微移以显示重合值，线连接中位数。离线结果受参数配置限制。",
        f"a 按三主 CV 中位数降序排列。b 对照首位热点副本分流比与 HTTP P99，颜色与 a 的策略一致，虚圈标出在两项中位数上均占优的延迟路由。小点为各轮观测，大点为分指标中位数。"
        f"固定双副本延迟路由相对无副本的 CV 变化 {change(d.values('E4', 'cv'))}。"
        "自适应组使用滑动窗口检测，固定组采用预设热点，分流比仅描述首位热点。",
        "a 分解等长窗口内 L1 本机命中和穿透至 Redis 的读量，分段及命中率各取三轮中位数。关闭 L1 时命中率无定义。Redis 变化率以关闭 L1 为基准，"
        "并非按每次 HTTP 请求归一化。b 的箭头从关闭 L1 指向各缓存策略，小点为单轮数据，大点为分指标中位数。后端减压伴随本机单核 HTTP P99 上升。",
        f"a 显示首轮每组 {len(d.bands[0][1])} 次实际读取，计划间隔 {poll} ms，"
        f"色块边界取相邻读取开始时刻的中点，各轮分类序列一致。虚线为配置的 TTL（{ttl/1000:g} s）。"
        "b、c 分别为旧读比例和最后一次观测到旧读的开始时间相对提交的偏移，小点为单轮结果，大点为中位数。"
        f"Pub/Sub 丢通知时在 {window/1000:g} s 内未恢复，按右删失处理，真实恢复时间未知。",
        f"a 中实线和阴影分别为每秒三轮中位数与最小至最大值。符号标记新热点首次建副本和负载恢复。"
        "b 按两实例日志的首次事件计算距切换的耗时，线段为最小至最大值，小点为各轮观测，圆与菱形为两次切换各自的中位数。回收指首次移除旧热点副本。"
        "恢复指最忙主节点占比连续 3 秒不超过切换前 5 秒均值的 1.1 倍，取首秒计时。"
        f"两次恢复耗时中位数依次为 {durations}。秒级采样不能分辨更短的波动。",
        f"a 中小点为各轮观测，大点为中位数。相对原生 Cluster，全开组后端读取量变化 {change(d.values('E8', 'redisReads'))}，"
        f"b 中柱高为最忙主节点读 QPS 中位数，变化 {change(d.values('E8', 'maxReadQps'))}。b 中右轴折线为三主 CV"
        f"（{median(cv[0]):.3f} → {median(cv[-1]):.3f}）。c、d 分别为 HTTP 吞吐量与 P99 相对原生 Cluster 的同轮配对差中位数，虚线为零。按组中位数计算，全开组 HTTP 吞吐量变化 {change(d.values('E8', 'qps'))}，"
        f"P99 同轮配对差的中位数为 {median(p99[-1] - p99[0]):+.1f} ms。"
        "动态副本组与本地缓存组各自在热点检测基础上启用相应模块，两组互为并列对照。"
    ]
    lines = ["# Word 报告图题与图注", ""]
    for (name, (draw, title)), note in zip(FIGURES.items(), notes, strict=True):
        source = d.extension if draw is boundaries else d.batch
        number = name.split("-")[0][3:]
        lines.extend([f"## 图 {number}　{title}", "", f"{note}"
                      f"每组 n={len(REPEATS)}。数据来源为批次 `{source}`（{name}）。", ""])
    return "\n".join(lines)


def render(data, out):
    out.mkdir(parents=True, exist_ok=True)
    with typography():
        for name, (draw, _) in FIGURES.items():
            fig = draw(data)
            try:
                set_fonts(fig)
                fig.savefig(out / f"{name}.png")
                fig.savefig(out / f"{name}.svg", metadata={"Date": None})
            finally:
                plt.close(fig)
    (out / "captions.md").write_text(captions(data), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=MANIFEST)
    parser.add_argument("--e3-ext", type=Path, default=EXT)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    out = args.out or args.manifest.parent / "charts_pub/report"
    data = collect(args.manifest.resolve(), args.e3_ext.resolve())
    render(data, out)
    print(f"Exported {len(FIGURES)} PNG/SVG pairs and captions to {out.resolve()}")


if __name__ == "__main__":
    main()
