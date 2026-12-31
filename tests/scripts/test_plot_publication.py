"""Integration tests on the frozen formal runs. No services or new benchmarks."""
import csv
from io import BytesIO
import warnings
from itertools import combinations
import json
from pathlib import Path
from statistics import median
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from matplotlib.collections import PathCollection
from matplotlib.path import Path as MplPath
from matplotlib.text import Text
from matplotlib.transforms import Bbox
import numpy as np
from PIL import Image

from . import plot_publication as pub


HEIGHTS = {"Fig1-E1": 3.35, "Fig2-E2": 3.35, "Fig3a-E3": 4.85, "Fig3b-E3-ext": 5.2,
           "Fig4-E4": 3.65, "Fig5-E5": 3.4, "Fig6-E6": 4.85, "Fig7-E7": 4.9, "Fig8-E8": 5.2}


def check_geometry(fig, renderer, rendered):
    errors = []
    if not rendered:
        raise AssertionError("No rendered text")
    for artist, box in rendered.items():
        if not (fig.bbox.contains(box.x0, box.y0) and fig.bbox.contains(box.x1, box.y1)):
            errors.append(f"outside: {artist.get_text()!r} {box.bounds}")
    for ((a, left), (b, right)) in combinations(rendered.items(), 2):
        if left.overlaps(right):
            errors.append(f"overlap: {a.get_text()!r} / {b.get_text()!r}")
    px = renderer.points_to_pixels
    for ax in fig.axes:
        bars = [p for container in ax.containers for p in container.patches]
        paths = []
        marks = []
        for line in ax.lines:
            path = line.get_transform().transform_path(line.get_path())
            paths.append((path, px(line.get_linewidth() / 2), False))
            if line.get_marker() not in (None, "", "None"):
                r = px((line.get_markersize() + line.get_markeredgewidth()) / 2)
                marks.extend(Bbox.from_extents(x-r, y-r, x+r, y+r) for x, y in path.vertices)
        arrows = [p for p in ax.patches if isinstance(p, pub.FancyArrowPatch)]
        arrows.extend(t.arrow_patch for t in ax.texts if getattr(t, "arrow_patch", None))
        for p in arrows:
            # Flatten curves and close arrowheads without drawing a spurious line
            # to the dummy (0, 0) vertex used for CLOSEPOLY.
            for vertices in p.get_path().to_polygons(p.get_transform(), closed_only=False):
                paths.append((MplPath(vertices), px(p.get_linewidth() / 2), False))
        for group in ax.collections:
            if isinstance(group, PathCollection):
                r = px((max(group.get_sizes()) ** .5 + max(group.get_linewidths())) / 2)
                points = group.get_offset_transform().transform(group.get_offsets())
                marks.extend(Bbox.from_extents(x-r, y-r, x+r, y+r) for x, y in points)
            else:
                # Envelopes and the individual E6 reading cells.
                paths.extend((group.get_transform().transform_path(p), 0, True) for p in group.get_paths())
        for artist, box in rendered.items():
            name = artist.get_text()
            if any(box.overlaps(mark) for mark in marks):
                errors.append(f"point overlap: {name!r}")
            for bar in bars:
                rect = bar.get_window_extent(renderer)
                if not rect.padded(px(bar.get_linewidth() / 2)).overlaps(box):
                    continue
                # E2 requires interior percentages. Only the associated segment can
                # contain one, and its outline must have at least 1 pt of clearance.
                if artist.get_gid() and bar.get_gid() == "segment-" + artist.get_gid():
                    inner = rect.padded(-px(1.5))
                    if inner.contains(box.x0, box.y0) and inner.contains(box.x1, box.y1):
                        continue
                errors.append(f"bar overlap: {name!r}")
            if any(path.intersects_bbox(box.padded(pad), filled=filled) for path, pad, filled in paths):
                errors.append(f"line or fill overlap: {name!r}")
    return errors


def layout_errors(fig, svg=False):
    # Inspect the actual renderer while the SVG canvas still has its native 72 dpi.
    rendered, errors = {}, []
    original = Text.draw

    def track(artist, renderer):
        original(artist, renderer)
        if artist.get_visible() and artist.get_text().strip():
            rendered[artist] = artist.get_window_extent(renderer).frozen()

    def inspect(event):
        errors.extend(check_geometry(fig, event.renderer, rendered))

    cid = fig.canvas.mpl_connect("draw_event", inspect)
    try:
        with patch.object(Text, "draw", track):
            if svg:
                fig.savefig(BytesIO(), format="svg")
            else:
                fig.canvas.draw()
        if not rendered:
            raise AssertionError("No text drawn")
    finally:
        fig.canvas.mpl_disconnect(cid)
    return errors


class LayoutTests(unittest.TestCase):
    def test_detect_mark_collisions(self):
        fig, ax = pub.plt.subplots()
        self.addCleanup(pub.plt.close, fig)
        ax.set(xlim=(0, 4), ylim=(0, 4))
        ax.scatter([1], [1])
        ax.plot([1, 3], [2, 2])
        ax.barh(3, 3)
        for i in range(1, 4):
            ax.text(i, i, str(i), ha="center", va="center")
        for svg in (False, True):
            errors = layout_errors(fig, svg)
            for kind in ("point", "line or fill", "bar"):
                self.assertTrue(any(e.startswith(kind + " overlap") for e in errors), errors)

    def test_detect_overlap_and_clipping(self):
        fig = pub.plt.figure()
        self.addCleanup(pub.plt.close, fig)
        for text in ("first", "second"):
            fig.text(.5, .5, text)
        fig.text(1, 1, "overflow")
        errors = layout_errors(fig)
        self.assertTrue(any(e.startswith("overlap:") for e in errors))
        self.assertTrue(any(e.startswith("outside:") for e in errors))


@unittest.skipUnless(pub.MANIFEST.exists() and pub.EXT.exists(), "formal results not installed")
class PublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = pub.collect(pub.MANIFEST, pub.EXT)
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.out = Path(temp.name)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            pub.render(cls.data, cls.out)
        cls.missing = [str(w.message) for w in caught if "missing from font" in str(w.message)]

    def test_serif_typography_and_no_missing_glyphs(self):
        self.assertEqual(self.missing, [])
        for name in HEIGHTS:
            svg = (self.out / f"{name}.svg").read_text(encoding="utf-8")
            for family in ("Times New Roman", "Noto Serif SC"):
                self.assertIn(family, svg)


    def test_incomplete_or_rejected_run_is_fatal(self):
        rows = [r for group in self.data.groups.values() for r in group]
        for broken in (rows[:-1], rows + [rows[-1]]):
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                pub.grouped(broken)
        with tempfile.TemporaryDirectory() as folder:
            manifest = Path(folder) / "manifest.json"
            invalid = dict(batchId=manifest.parent.name, mode="formal",
                           runs=[dict(runId="excluded", experiment="E1", status="failed")])
            manifest.write_text(json.dumps(invalid), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Rejected"):
                pub.collect(manifest, pub.EXT)
            self.assertFalse((manifest.parent / "failed_runs.csv").exists())

    def test_summary_table_values_and_medians(self):
        expected = {}
        for group in self.data.groups.values():
            flat = [dict(pub.plot.flatten(run["metrics"])) for run in group]
            for run, row in zip(group, flat):
                for field, value in row.items():
                    numbers = [r[field] for r in flat if type(r.get(field)) in (int, float)]
                    expected[run["runId"], field] = (value, median(numbers) if numbers else None)
        with (pub.MANIFEST.parent / "summary_table.csv").open(encoding="utf-8-sig") as file:
            for row in csv.DictReader(file):
                key = row["runId"], row["metric"]
                self.assertEqual(expected.pop(key), (json.loads(row["value"]),
                                                      float(row["median"]) if row["median"] else None), key)
        self.assertFalse(expected)

    def figure(self, draw):
        with pub.mpl.rc_context(pub.STYLE):
            fig = draw(self.data)
        self.addCleanup(pub.plt.close, fig)
        return fig.axes

    def test_trade_off_points_and_medians(self):
        for ax, exp, layer, key, scale in [
            (self.figure(pub.storage)[0], "E1", "http", "qps", .001),
            (self.figure(pub.storage)[1], "E1", "kv", "qps", .001),
            (self.figure(pub.routing)[1], "E4", "http", "splitRatio", 100),
            (self.figure(pub.cache)[1], "E5", "http", "redisReads", .001)
        ]:
            x = self.data.values(exp, key, layer, scale)
            y = self.data.values(exp, "p99Ms", layer)
            for i, (xs, ys) in enumerate(zip(x, y)):
                dots, mid = ax.collections[2*i:2*i+2]
                np.testing.assert_allclose(dots.get_offsets(), np.column_stack((xs, ys)))
                np.testing.assert_allclose(mid.get_offsets(), [[median(xs), median(ys)]])

    def test_slopegraph_and_node_shares(self):
        a, b = self.figure(pub.imbalance)
        qps = np.array([self.data.values("E2", f"masterReadQps.{n}") for n in pub.NODES])
        mid = np.median(qps, axis=2)
        for line, values in zip(a.lines, mid, strict=True):
            np.testing.assert_allclose(line.get_ydata(), values)
        np.testing.assert_allclose([bar.get_width() for bar in b.patches],
                                   (100 * mid / mid.sum(axis=0)).T.ravel())
        cv = qps.std(axis=0) / qps.mean(axis=0)
        np.testing.assert_allclose(cv, self.data.values("E2", "cv"))
        self.assertIn(f"{median(cv[1]) / median(cv[0]):.2f}×", b.texts[-2].get_text())

    def test_e3_tracks_match_all_raw_events_and_timing(self):
        d = self.data
        top, accuracy, delays = self.figure(pub.detection)
        tracks = np.zeros_like(d.detection_tracks)
        for bar in top.patches:
            y = bar.get_y() + bar.get_height() / 2
            i = round(y)
            tracks[i, int(y > i), int(bar.get_x()):int(bar.get_x() + bar.get_width())] = True
        np.testing.assert_array_equal(tracks, d.detection_tracks)
        for i, label in enumerate("ABC", 1):
            for run in d.groups["E3", "offline", label]:
                folder = pub.MANIFEST.parent.parent / run["runId"]
                with (folder / "events.csv").open(encoding="utf-8-sig") as stream:
                    for row in csv.DictReader(stream):
                        t = int(row["tMs"]) // 1000
                        j = "XY".index(row["key"][-1])
                        self.assertEqual(tracks[0, j, t-1], bool(int(row["truth"])))
                        if t < tracks.shape[-1]:
                            self.assertEqual(tracks[i, j, t], int(row["level"]) > 0)
                for sample in pub.metrics.read_json(folder / "summary.json")["timing"]:
                    j = "XY".index(sample["key"][-1])
                    for k, start, end in [(0, "startMs", "endMs"), (i, "enterMs", "exitMs")]:
                        active = np.flatnonzero(tracks[k, j])
                        self.assertEqual((active[0]*1000, (active[-1]+1)*1000), (sample[start], sample[end]))
        for ax, scale, fields in [(accuracy, 100, ("precision", "recall")),
                                  (delays, .001, ("detectDelayMs", "exitDelayMs"))]:
            expected = [np.median(d.values("E3", k, "offline"), axis=1) * scale for k in fields]
            np.testing.assert_allclose([line.get_xdata() for line in ax.lines], np.transpose(expected))

    def test_routing_order_and_cache_breakdown(self):
        a, _ = self.figure(pub.routing)
        cv = np.median(self.data.values("E4", "cv"), axis=1)
        np.testing.assert_allclose([line.get_xdata()[-1] for line in a.lines], sorted(cv, reverse=True))
        cache, _ = self.figure(pub.cache)
        hits, redis = [np.median(self.data.values("E5", key), axis=1) for key in ("l1Hits", "redisReads")]
        pieces = [[bar.get_width() * 1000 for bar in cache.patches
                   if np.isclose(bar.get_y() + bar.get_height() / 2, j)] for j in range(len(redis))]
        for i, row in zip([0, 3, 1, 2], pieces):
            np.testing.assert_allclose(row, [hits[i], redis[i]] if hits[i] else [redis[i]])

    def test_extended_medians_and_annotations(self):
        report = json.loads((pub.EXT / "summary.json").read_text(encoding="utf-8"))
        for name, fields in [("memory", ["netHeapBytes", "peakRssBytes"]),
                             ("collision", ["precision", "fp"]), ("capacity", ["recall"])]:
            for algorithm in report["algorithms"]:
                rows = [r for r in report["medians"][name] if r["algorithm"] == algorithm]
                for field in fields:
                    np.testing.assert_array_equal(np.median(self.data.extended(name, algorithm, field), axis=1),
                                                  [r[field] for r in rows])
        svg = (self.out / "Fig3b-E3-ext.svg").read_text(encoding="utf-8")
        for row in report["medians"]["capacity"]:
            if row["algorithm"] == "cms" and row["K"] > report["detector"]["cms"]["candidates"]:
                self.assertIn(f"{row['recall']:.1%}", svg)
        fp = [str(r["fp"]) for r in report["medians"]["collision"] if r["algorithm"] == "cms"]
        self.assertIn(" / ".join(fp), svg)

    def test_e6_and_e7_samples(self):
        d = self.data
        window, step, _ = d.config
        for (label, times, classes), ratios in zip(d.bands, d.values("E6", "staleRatio", "consistency")):
            self.assertEqual(len(times), window // step)
            np.testing.assert_allclose(classes.count("stale") / len(classes), ratios, err_msg=label)
        for i, node in enumerate(pub.NODES):
            np.testing.assert_allclose(d.traces[:, i].mean(axis=1), d.values("E7", f"masterReadQps.{node}")[0])
        for i, swap in enumerate(d.timelines[0]):
            self.assertIn(swap["key"], d.addresses.values())
            for delays, run in zip(d.delays(i).T, d.groups["E7", "http", "A"]):
                row = run["metrics"]["timeline"][i]
                np.testing.assert_allclose(delays, [row["detectSec"] - row["swapSec"],
                                                    row["createSec"] - row["swapSec"],
                                                    row["recoverySec"], row["reclaimSec"] - row["swapSec"]])

    def test_e6_windows_and_drift_ranges(self):
        d = self.data
        top, ratio, delay = self.figure(pub.consistency)
        self.assertEqual(sum(len(c.get_paths()) for c in top.collections), sum(len(t) for _, t, _ in d.bands))
        for ax, key, scale in [(ratio, "staleRatio", 100), (delay, "maxStaleMs", .001)]:
            for i, row in enumerate(d.values("E6", key, "consistency", scale)):
                np.testing.assert_allclose(ax.collections[2*i].get_offsets()[:, 0], row)
                self.assertAlmostEqual(ax.lines[i].get_xdata()[-1], median(row))
        trace, ranges = self.figure(pub.drift)
        for j, runs in enumerate(d.traces.transpose(1, 0, 2)):
            np.testing.assert_allclose(trace.lines[j].get_ydata()[:-1], np.median(runs, axis=0))
        samples = np.vstack([d.delays(i) for i in range(len(d.timelines[0]))])
        for j, runs in enumerate(samples):
            np.testing.assert_allclose(ranges.lines[j].get_xdata(), [min(runs), max(runs)])
            np.testing.assert_allclose(ranges.collections[2*j].get_offsets()[:, 0], runs)
            self.assertAlmostEqual(ranges.collections[2*j+1].get_offsets()[0, 0], median(runs))

    def test_e8_paired_difference_and_ratios(self):
        a, b, c, d, right = self.figure(pub.ablation)
        for ax, key, delta in [(c, "qps", "deltaQps"), (d, "p99Ms", "deltaP99Ms")]:
            values = self.data.values("E8", key)
            diff = values - values[0]
            np.testing.assert_allclose(diff, self.data.values("E8", delta))
            np.testing.assert_allclose([line.get_xdata()[-1] for line in ax.lines[1:]], np.median(diff, axis=1))
        for key, values in [("redisReads", [line.get_xdata()[-1]*1000 for line in a.lines]),
                            ("maxReadQps", [bar.get_height() for bar in b.patches]),
                            ("cv", right.lines[0].get_ydata())]:
            np.testing.assert_allclose(values, np.median(self.data.values("E8", key), axis=1))
        with (pub.MANIFEST.parent / "summary_table.csv").open(encoding="utf-8-sig") as file:
            table = {(r["label"], r["metric"]): float(r["median"]) for r in csv.DictReader(file)
                     if r["experiment"] == "E8" and r["median"]}
        svg = (self.out / "Fig8-E8.svg").read_text(encoding="utf-8")
        for key in ("redisReads", "maxReadQps", "qps"):
            self.assertIn(f"{table['E', key] / table['A', key] - 1:+.1%}", svg)
        for label in "ABCDE":
            for field in ("deltaQps", "deltaP99Ms"):
                self.assertIn(f">{pub.signed(table[label, field])}<", svg)
        self.assertIn(f"{table['A', 'cv']:.3f} → {table['E', 'cv']:.3f}", svg)

    def test_all_exports_and_captions(self):
        captions = (self.out / "captions.md").read_text(encoding="utf-8")
        self.assertEqual(captions.count("n=3"), len(HEIGHTS))
        self.assertEqual({p.name for p in self.out.iterdir()},
                         {n + ext for n in HEIGHTS for ext in (".png", ".svg")} | {"captions.md"})
        for name, height in HEIGHTS.items():
            with self.subTest(name=name):
                self.assertIn(name, captions)
                with Image.open(self.out / f"{name}.png") as image:
                    image.load()
                    self.assertEqual(image.size, (2100, round(height * 300)))
                    np.testing.assert_allclose(image.info["dpi"], [300, 300], atol=.01)
                    self.assertGreater(image.convert("L").getextrema()[1], image.convert("L").getextrema()[0])
                svg = ET.parse(self.out / f"{name}.svg").getroot()
                self.assertEqual(svg.attrib["width"], "504pt")
                self.assertAlmostEqual(float(svg.attrib["height"].removesuffix("pt")), height * 72)
                self.assertFalse(svg.findall(".//{*}image"))
                texts = [t.text for t in svg.findall(".//{*}text") if t.text]
                self.assertIn("a", texts)
                self.assertNotRegex(" ".join(texts), r"formal-|[eE][+-]\d+")

    def test_every_rendered_label_and_mark(self):
        with pub.typography():
            for name, (draw, _) in pub.FIGURES.items():
                fig = draw(self.data)
                try:
                    pub.set_fonts(fig)
                    for svg in (False, True):
                        with self.subTest(name=name, svg=svg):
                            self.assertEqual(layout_errors(fig, svg), [])
                finally:
                    pub.plt.close(fig)


if __name__ == "__main__":
    unittest.main()
