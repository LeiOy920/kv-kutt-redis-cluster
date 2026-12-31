"""Validate a batch before drawing individual runs and medians."""
import argparse
import csv
import json
import math
from pathlib import Path
from statistics import median
import sys
import textwrap

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = "scripts"

from .metrics import check_identity, http_report, read_json, validate_special
from .plans import MATRIX, variants

COLORS = ["#2867cf", "#8158d4", "#139972", "#e76655", "#1584a9", "#b77c14"]
PERF = [("qps", "Successful reads / s"), ("p99Ms", "P99 latency (ms)")]
PANELS = {
    "smoke": PERF,
    "E1": [(key, label, layer) for layer in ("http", "kv") for key, label in PERF],
    "E2": [(f"masterReadQps.{m}", f"{m} reads / s") for m in ("m1", "m2", "m3")] + [("cv", "CV (ratio)")],
    "E3": [("precision", "Precision (ratio)"), ("recall", "Recall (ratio)"),
           ("detectDelayMs", "Detection delay (ms)"), ("exitDelayMs", "Exit delay (ms)"),
           ("peakRssBytes", "Peak RSS incl. runtime (MiB)")],
    "E4": [("splitRatio", "Replica share (ratio)"), ("extraBytes", "Extra memory vs A (MiB)"),
           ("actualCopies", "Peak rank-1 copies (count)"), *PERF],
    "E5": [("l1HitRate", "L1 hit rate (ratio)"), ("redisReads", "Redis reads (count)"), PERF[1]],
    "E6": [("staleRatio", "Stale reads (ratio)"), ("maxStaleMs", "Last observed stale read (ms)")],
    "E8": [*PERF, ("deltaQps", "Change vs A (reads / s)"), ("deltaP99Ms", "Change vs A (ms)")],
}
ALIASES = {
    "detectDelayMs": ["enterDelayMs", "detectionDelayMs", "meanEnterDelayMs"],
    "exitDelayMs": ["meanExitDelayMs"], "peakRssBytes": ["peakRSSBytes", "rssBytes"],
    "staleRatio": ["staleReadRatio", "staleRate"], "maxStaleMs": ["maxStaleWindowMs", "staleWindowMs"],
}


def metric(row, key):
    for candidate in [key, *ALIASES.get(key, [])]:
        value = row["metrics"]
        for part in candidate.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        if isinstance(value, (float, int)) and math.isfinite(value):
            return value / 2**20 if key.endswith("Bytes") else value
    return None


def validated(entry, root, mode):
    run_id = entry["runId"]
    folder = root / run_id
    if (folder.parent != root or folder.resolve().parent != root.resolve() or
            Path(entry["path"]).as_posix() not in (f"results/{run_id}", run_id, folder.as_posix())):
        raise ValueError("invalid result path")
    plan = read_json(folder / "plan.json")
    meta = read_json(folder / "meta.json")
    report = read_json(folder / "summary.json")
    check_identity(plan, entry)
    check_identity(report, entry)
    exp, layer = entry["experiment"], entry["layer"]
    if (meta["runId"] != run_id or meta.get("mode", mode) != mode or
            plan["layer"] != layer or plan["mode"] != mode or
            entry["mode"] != mode or (exp == "smoke" and mode != "local") or
            report["status"] != "passed" or entry["repeat"] not in (1, 2, 3)):
        raise ValueError("mode, layer, repeat or summary mismatch")
    if not any(group == plan["group"] and opts["layer"] == layer and
               opts.get("loss") == plan.get("loss") and config == plan["config"] and
               opts.get("algorithm") == plan.get("algorithm") and
               opts.get("traffic", "zipf") == plan["traffic"]
               for group, config, opts in variants(exp, "both")):
        raise ValueError("unexpected experiment group or config")
    if layer == "http":
        computed = http_report(plan, folder)
        if computed["status"] != "passed":
            raise ValueError("invalid HTTP samples")
        for key, value in computed["metrics"].items():
            if report["metrics"].get(key) != value:
                raise ValueError(f"raw data disagrees with {key}")
    else:
        report = validate_special(plan, folder)
    label = plan["group"] + (" " + plan["loss"] if exp == "E6" else "")
    item = dict(entry, label=label, metrics=report["metrics"], limitations=report["limitations"])
    if exp != "E7" and not any(metric(item, p[0]) is not None for p in PANELS[exp]):
        raise ValueError("no plottable metrics")
    return item


def write_csv(path, records, fields):
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)


def collect(path):
    data = read_json(path)
    batch = path.parent
    if not isinstance(data, dict) or data.get("batchId") != batch.name or not isinstance(data.get("runs"), list):
        raise ValueError("invalid manifest")
    first = next((e for e in data["runs"] if isinstance(e, dict)), {})
    mode = data.get("mode") or first.get("mode")
    passed, failures, seen = [], [], set()
    for entry in data["runs"]:
        try:
            if not isinstance(entry, dict) or mode not in ("local", "formal"):
                raise ValueError("invalid entry")
            if entry["runId"] in seen or entry["experiment"] not in MATRIX:
                raise ValueError("duplicate runId or unknown experiment")
            seen.add(entry["runId"])
            if entry["status"] != "passed":
                raise ValueError("excluded by manifest")
            passed.append(validated(entry, batch.parent, mode))
        except (ValueError, KeyError, TypeError, AttributeError, OSError, IndexError, csv.Error) as error:
            entry = entry if isinstance(entry, dict) else {}
            failures.append(dict(runId=entry.get("runId"), status=entry.get("status"), reason=str(error)))
    if data.get("restoreError"):
        failures.append(dict(runId=batch.name, status="restore failed", reason=data["restoreError"]))
    write_csv(batch / "failed_runs.csv", failures, ["runId", "status", "reason"])
    if not passed:
        raise ValueError("no valid passed runs")
    return sorted(passed, key=lambda r: (r["experiment"], r["layer"], r["label"], r["repeat"]))


def flatten(metrics):
    """Give per-node values and both E7 swaps separate, citable table rows."""
    for key, value in metrics.items():
        if key == "busyShare":
            continue
        if key == "timeline":
            for swap in value:
                for field, v in swap.items():
                    yield f"swap{swap['swapSec']}.{field}", v
        elif isinstance(value, dict):
            for field, v in value.items():
                yield f"{key}.{field}", v
        else:
            yield key, value


def table(rows, batch):
    fields = ["experiment", "layer", "label", "repeat", "runId", "samples", "metric", "value", "median"]
    records = []
    flat = {r["runId"]: dict(flatten(r["metrics"])) for r in rows}
    for row in rows:
        group = [r for r in rows if all(row[k] == r[k] for k in ("experiment", "layer", "label"))]
        for key, value in flat[row["runId"]].items():
            values = [flat[r["runId"]].get(key) for r in group]
            valid = [v for v in values if type(v) in (int, float)]
            records.append(dict({k: row[k] for k in fields[:5]}, samples=row["metrics"]["samples"],
                                metric=key, value=json.dumps(value, ensure_ascii=False),
                                median=median(valid) if valid else ""))
    write_csv(batch / "summary_table.csv", records, fields)
    with (batch / "summary_table.md").open("w", encoding="utf-8") as out:
        out.write(f"# {batch.name} · {rows[0]['mode']}\n\n")
        out.write("| " + " | ".join(fields) + " |\n|" + "---|" * len(fields) + "\n")
        for record in records:
            out.write("| " + " | ".join(str(record[k]).replace("|", "\\|") for k in fields) + " |\n")


def points(ax, groups, title):
    ax.set_title(title, loc="left", fontsize=11, weight="bold", color="#253450")
    labels = []
    for i, (label, values) in enumerate(groups.items()):
        valid = [v for v in values if v is not None]
        labels.append(f"{label}\nn={len(valid)}")
        if valid:
            for j, value in enumerate(valid):
                offset = (j - (len(valid) - 1) / 2) * 0.12
                ax.scatter(i + offset, value, color=COLORS[i % len(COLORS)], s=48, zorder=3)
            mid = median(valid)
            ax.hlines(mid, i - .26, i + .26, color="#192842", lw=2, zorder=4)
            ax.annotate(f"{mid:,.4g}", (i, mid), xytext=(0, 10), textcoords="offset points",
                        ha="center", fontsize=8)
        else:
            ax.text(i, .5, "N/A", transform=ax.get_xaxis_transform(), ha="center")
    ax.set_xticks(range(len(labels)), labels, fontsize=8)
    ax.set_xlim(-.5, max(.5, len(labels) - .5))
    ax.margins(y=.28)
    ax.grid(axis="y", alpha=.2)
    ax.spines[["right", "top", "left"]].set_visible(False)


def draw(plt, batch, exp, rows):
    panels = PANELS.get(exp, [])
    if exp == "E1":
        layers = {row["layer"] for row in rows}
        panels = [panel for panel in panels if panel[2] in layers]
    if exp == "E7":
        panels = [(j, f"Swap {sec} s · formal time (s)") for j, sec in enumerate((20, 40))]
    refs = []
    for row in rows:
        note = " [UNRECOVERED]" if row["metrics"].get("unrecovered") else ""
        refs.extend(textwrap.wrap(f"{row['runId']}   n={row['metrics']['samples']}{note}", 105))
    nrows = math.ceil(len(panels) / 2)
    # Reserve space in inches for two-line ticks, references and bottom padding.
    tick_space, line_height = .45, .19
    footer = tick_space + line_height * len(refs) + .2
    height = 3.25 * nrows + footer + 1
    fig, axes = plt.subplots(nrows, 2, figsize=(13, height), squeeze=False)
    fig.subplots_adjust(left=.085, right=.97, top=1 - 1.05 / height, bottom=footer / height,
                        hspace=.6, wspace=.26)
    fig.text(.055, 1 - .36 / height, f"{exp}    /    {batch.name}", fontsize=15, weight="bold")
    fig.text(.055, 1 - .62 / height, f"{rows[0]['mode']}   |   dots = repeats in order   |   line = median"
             "   |   n = valid repeats (below: raw samples)", fontsize=9)
    for i, ref in enumerate(refs):
        fig.text(.06, (footer - tick_space - i * line_height) / height, ref, va="top", fontsize=8,
                 color="#a43424" if "UNRECOVERED" in ref else "#435375")
    for ax, panel in zip(axes.flat, panels):
        key, title, *layer = panel
        groups = {}
        if exp == "E7":
            for name, field in [("swap", "swapSec"), ("detect", "detectSec"), ("create", "createSec"),
                                ("reclaim", "reclaimSec"), ("recover", "recoveredAtSec")]:
                groups[name] = [r["metrics"]["timeline"][key][field] for r in rows]
            title = "Group A · " + title
        else:
            for row in rows:
                if not layer or layer[0] == row["layer"]:
                    label = row["label"]
                    if exp == "E6" and any(r["metrics"].get("unrecovered") for r in rows if r["label"] == label):
                        label += "*"
                    groups.setdefault(label, []).append(metric(row, key))
            if layer:
                title = layer[0].upper() + " · " + title
        if groups:
            points(ax, groups, title)
        else:
            ax.set_visible(False)
    if len(panels) % 2:
        axes.flat[-1].set_visible(False)
    fig.savefig(batch / "charts" / f"{exp}.png", dpi=140)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    path = parser.parse_args().manifest.resolve()
    rows = collect(path)
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.sans-serif": ["Microsoft YaHei", "SimHei", "DejaVu Sans"],
                         "axes.unicode_minus": False})
    batch = path.parent
    (batch / "charts").mkdir(exist_ok=True)
    table(rows, batch)
    for exp in sorted({r["experiment"] for r in rows}):
        draw(plt, batch, exp, [r for r in rows if r["experiment"] == exp])
    print(f"{len(rows)} passed runs: {batch}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, TypeError) as exc:
        sys.exit(f"plot failed: {exc}")
