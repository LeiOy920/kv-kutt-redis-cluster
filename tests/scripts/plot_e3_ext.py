"""Verify E3-Ext raw samples and medians before rendering the offline comparison."""
import argparse
import csv
import hashlib
import io
import json
import math
from pathlib import Path
from statistics import median
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import NullLocator, PercentFormatter, StrMethodFormatter
from matplotlib.transforms import ScaledTranslation

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = "scripts"

from .plot import COLORS, write_csv

ALGORITHMS = ["fixed", "sliding", "cms"]
GRID = {"memory": [1000, 10000, 50000, 100000, 300000],
        "collision": [100, 300, 600, 1000, 2000], "capacity": [100, 200, 256, 300, 500]}
SMALL = {"memory": [10, 100, 500, 1000, 3000],
         "collision": [10, 30, 60, 100, 200], "capacity": [10, 50, 100, 256, 300]}
DETECTOR = dict(windowMs=10000, bucketMs=1000, threshold=10,
                cms=dict(width=2048, depth=4, candidates=256),
                hashSeeds=[0x1f2be47c, 0xbd726eb7, 0x5bbaf0ee, 0xf9c17b21])
AXIS = {"memory": "N", "collision": "B", "capacity": "K"}
METRICS = {
    "memory": ("heapBeforeBytes heapAfterBytes netHeapBytes arrayBuffersBeforeBytes "
               "arrayBuffersAfterBytes netArrayBuffersBytes rssAfterBytes peakRssBytes elapsedMs").split(),
    "collision": "trueHot predictedHot tp fp fn precision recall".split(),
    "capacity": "trueHot detectedHot tp fp fn precision recall".split(),
}
MIB = 2**20


def validate_sample(name, row):
    if any(not math.isfinite(row[k]) or row[k] < 0 for k in METRICS[name]):
        raise ValueError(f"invalid {name} measurement")
    if name == "memory":
        for source, net in [("heap", "netHeapBytes"), ("arrayBuffers", "netArrayBuffersBytes")]:
            if row[net] != max(0, row[source + "AfterBytes"] - row[source + "BeforeBytes"]):
                raise ValueError(f"inconsistent {net}")
        if not row["rssAfterBytes"] or row["peakRssBytes"] < row["rssAfterBytes"]:
            raise ValueError("invalid peak RSS")
        return
    truth = 5 if name == "collision" else row["K"]
    predicted = row["predictedHot" if name == "collision" else "detectedHot"]
    if (row["trueHot"] != truth or row["tp"] + row["fn"] != truth or
            not predicted or row["tp"] + row["fp"] != predicted or row["fp"] > row.get("B", 0) or
            row["precision"] != row["tp"] / predicted or row["recall"] != row["tp"] / truth):
        raise ValueError(f"inconsistent {name} classification")


def collect(folder):
    report = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
    seed, repeats = report["seed"], report["repeats"]
    if (report["experiment"] != "E3-Ext" or report["algorithms"] != ALGORITHMS or
            report["sizes"] not in (GRID, SMALL) or report["detector"] != DETECTOR or
            type(seed) is not int or seed < 0 or type(repeats) is not int or repeats < 1):
        raise ValueError("unexpected E3-Ext configuration")
    groups = {}
    for name, axis in AXIS.items():
        filename = name + ".csv"
        raw = (folder / filename).read_bytes()
        if hashlib.sha256(raw).hexdigest() != report["sha256"][filename]:
            raise ValueError(f"{filename} checksum mismatch")
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8")))
        fields = ["algorithm", axis, "repeat", "seed", *METRICS[name]]
        if reader.fieldnames != fields:
            raise ValueError(f"unexpected {filename} header")
        samples = {}
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"malformed {filename} row")
            for key in fields[1:]:
                cast = float if key in ("precision", "recall", "elapsedMs") else int
                row[key] = cast(row[key])
            identity = row[axis], row["algorithm"], row["repeat"]
            if identity in samples or row["seed"] != seed + row["repeat"] - 1:
                raise ValueError(f"duplicate sample or wrong seed in {filename}")
            validate_sample(name, row)
            samples[identity] = row
        sizes = report["sizes"][name]
        if len(samples) != len(sizes) * len(ALGORITHMS) * repeats:
            raise ValueError(f"incomplete {filename}")
        summaries = []
        for size in sizes:
            for algorithm in ALGORITHMS:
                point = [samples[size, algorithm, r] for r in range(1, repeats + 1)]
                groups[name, size, algorithm] = point
                medians = {key: median(row[key] for row in point) for key in METRICS[name]}
                summaries.append({"algorithm": algorithm, axis: size, **medians})
        if summaries != report["medians"][name]:
            raise ValueError(f"{filename} disagrees with summary medians")
    return report, groups


def table(folder, report):
    records = []
    lines = ["# E3-Ext · Medians", "",
             f"Node {report['runtime']['node']} · n = {report['repeats']} · first seed = {report['seed']}",
             "", "Heap excludes ArrayBuffers. RSS includes the Node.js runtime. Each metric is aggregated separately."]
    for name, axis in AXIS.items():
        fields = [axis, "algorithm", *METRICS[name]]
        labels = [k.replace("Bytes", "MiB") for k in fields]
        lines.extend(["", "## " + name.title(), "", "| " + " | ".join(labels) + " |",
                      "|" + "---|" * len(fields)])
        for row in report["medians"][name]:
            records.append(dict(experiment=name, repeats=report["repeats"], **row))
            values = []
            for key in fields:
                value = row[key]
                if key.endswith("Bytes"):
                    values.append(f"{value / MIB:.4f}")
                elif key in ("precision", "recall"):
                    values.append(f"{value:.2%}")
                elif key == "elapsedMs":
                    values.append(f"{value:.3f}")
                else:
                    values.append(str(value))
            lines.append("| " + " | ".join(values) + " |")
    write_csv(folder / "summary_table.csv", records, list(dict.fromkeys(k for r in records for k in r)))
    (folder / "summary_table.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def compact(n):
    return f"{n // 1000}k" if n % 1000 == 0 else str(n)


def memory_note(report, key):
    values = {(r["N"], r["algorithm"]): r[key] for r in report["medians"]["memory"]}
    sizes = report["sizes"]["memory"]
    for i, n in enumerate(sizes):
        if values[n, "cms"] < min(values[n, "fixed"], values[n, "sliding"]):
            if not i:
                return f"CMS already lowest at the first sample ({compact(n)} keys)"
            return f"CMS first below both at {compact(n)} keys  ·  previous sample {compact(sizes[i - 1])}"
    return "CMS never below both baselines at the sampled sizes"


def draw(report, groups):
    repeats, seed = report["repeats"], report["seed"]
    fps = [r["fp"] for r in report["medians"]["collision"] if r["algorithm"] == "cms"]
    panels = [
        ("memory", "netHeapBytes", "Net detector heap memory (MiB)", "Key cardinality N",
         memory_note(report, "netHeapBytes")),
        ("memory", "peakRssBytes", "Peak process RSS (MiB)", "Key cardinality N",
         memory_note(report, "peakRssBytes")),
        ("collision", "precision", "Precision under near-threshold noise", "Background keys B",
         "CMS median false positives by B     " + "  /  ".join(f"{n:g}" for n in fps)),
        ("capacity", "recall", "Hot-key recall vs concurrent hot keys", "Concurrent hot keys K",
         "Dashed vertical line    CMS candidates = 256"),
    ]
    fig, axes = plt.subplots(2, 2, figsize=(13, 8.8), dpi=140)
    fig.subplots_adjust(left=.075, right=.97, top=.79, bottom=.16, hspace=.65, wspace=.19)
    muted = "#435375"
    fig.text(.055, .945, "E3-Ext    /    Offline hot-key detection", fontsize=16, weight="bold")
    fig.text(.055, .91, f"10 s window   |   seeds {seed}–{seed + repeats - 1}   |   "
             f"dots = {repeats} runs, offset horizontally   |   lines = medians", fontsize=9, color=muted)
    handles = []
    for ax, (name, key, title, xlabel, note) in zip(axes.flat, panels):
        sizes = report["sizes"][name]
        ax.set_title(title, loc="left", pad=26, fontsize=12, weight="bold", color="#253450")
        ax.text(0, 1.045, note, transform=ax.transAxes, color=muted, fontsize=9, va="bottom")
        ax.set_xlabel(xlabel, color=muted)
        scale = MIB if name == "memory" else 1
        if name == "memory":
            ax.set_xscale("log")
            ax.xaxis.set_minor_locator(NullLocator())
            ax.set_xticks(sizes, [compact(n) for n in sizes])
        else:
            ax.set_xticks(sizes)
            ax.set_ylim(-.055, 1.08)
            ax.yaxis.set_major_formatter(PercentFormatter(1, decimals=0))
        if name == "capacity":
            ax.axvline(256, color="#657692", lw=1.25, ls="--", zorder=1)
        for j, algorithm in enumerate(ALGORITHMS):
            samples = [groups[name, n, algorithm] for n in sizes]
            medians = [median(r[key] for r in point) / scale for point in samples]
            line, = ax.plot(sizes, medians, color=COLORS[j], lw=[3.2, 2, 1.7][j],
                            ls=["-", "--", "-"][j], label=algorithm)
            if ax is axes[0, 0]:
                handles.append(line)
            for i in range(repeats):
                dx = (j - 1) * 11 + (i - (repeats - 1) / 2) * min(3.5, 8 / max(1, repeats - 1))
                shift = ScaledTranslation(dx / 72, 0, fig.dpi_scale_trans)
                ax.scatter(sizes, [point[i][key] / scale for point in samples], s=14,
                           transform=ax.transData + shift, color=COLORS[j], zorder=3,
                           edgecolors="white", linewidths=.4)
        if key == "netHeapBytes" and all(r[key] > 0 for n in sizes for a in ALGORITHMS
                                         for r in groups[name, n, a]):
            ax.set_yscale("log")
            ax.yaxis.set_major_formatter(StrMethodFormatter("{x:g}"))
            ax.yaxis.set_minor_locator(NullLocator())
        ax.margins(x=.065, y=.12)
        ax.grid(axis="y", alpha=.2)
        ax.spines[["right", "top", "left"]].set_visible(False)
        ax.tick_params(labelsize=9)
    fig.legend(handles=handles, loc="upper right", bbox_to_anchor=(.97, .983), ncols=3, frameon=False)
    fig.text(.055, .06, "Heap excludes ArrayBuffers. Peak RSS includes Node.js.   |   "
             "CMS width 2,048, depth 4, fixed hash seeds.", fontsize=9, color=muted)
    fig.text(.055, .032, "Threshold 10 req/s   |   Noise test: 5 hot keys at 15 req/s, background at 9 req/s"
             "   |   Capacity test: 12 req/s per key.", fontsize=9, color=muted)
    return fig


def render(folder):
    report, groups = collect(folder)
    (folder / "charts").mkdir(exist_ok=True)
    with plt.rc_context({"font.sans-serif": ["Microsoft YaHei", "SimHei", "Noto Sans CJK SC", "DejaVu Sans"],
                         "axes.unicode_minus": False}):
        fig = draw(report, groups)
        try:
            fig.savefig(folder / "charts" / "E3-ext.png", dpi=140)
        finally:
            plt.close(fig)
    table(folder, report)
    print(f"{sum(map(len, groups.values()))} samples verified in {folder}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="E3-Ext result directory")
    try:
        render(parser.parse_args().out.resolve())
    except (OSError, KeyError, ValueError, TypeError, csv.Error) as exc:
        parser.error(str(exc))
