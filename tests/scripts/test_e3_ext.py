import csv
import hashlib
from itertools import combinations
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from matplotlib.figure import Figure

from . import plot_e3_ext as plot
from .plans import ROOT


SCRIPT = ROOT / "tests/scripts/e3_ext.js"


def check_layout(test, fig):
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    boxes = []
    # LogLocator creates extra tick artists outside the visible limits.
    labels = list(fig.texts) + [t for legend in fig.legends for t in legend.get_texts()]
    for ax in fig.axes:
        labels.extend([ax._left_title, ax.title, ax.xaxis.label, ax.yaxis.label, *ax.texts])
        for axis in (ax.xaxis, ax.yaxis):
            lo, hi = axis.get_view_interval()
            labels.extend(t.label1 for t in axis.get_major_ticks() if lo <= t.get_loc() <= hi)
    for text in labels:
        if not text.get_visible() or not text.get_text():
            continue
        box = text.get_window_extent(renderer)
        test.assertTrue(fig.bbox.contains(box.x0, box.y0) and fig.bbox.contains(box.x1, box.y1),
                        f"clipped: {text.get_text()}")
        boxes.append((text.get_text(), box))
    for (a, left), (b, right) in combinations(boxes, 2):
        test.assertFalse(left.overlaps(right), f"overlapping: {a!r} / {b!r}")


class E3ExtTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.batch = Path(tmp.name) / "small"
        subprocess.run(["node", SCRIPT, "--out", cls.batch, "--small", "--seed", "71", "--repeats", "3"],
                       cwd=ROOT, check=True, capture_output=True)

    def test_grid_and_snapshot(self):
        report, groups = plot.collect(self.batch)
        self.assertEqual(report["sizes"], plot.SMALL)
        self.assertEqual(len(groups), 45)
        for (name, size, algorithm), samples in groups.items():
            self.assertEqual([r["seed"] for r in samples], [71, 72, 73])
            for row in samples:
                if name == "memory":
                    self.assertGreater(row["heapBeforeBytes"], 0)
                    self.assertGreater(row["peakRssBytes"], 0)
                    if algorithm == "cms":
                        # GC can release unrelated Node buffers between process-wide samples.
                        self.assertGreaterEqual(row["arrayBuffersAfterBytes"], 2048 * 4 * (11 * 4 + 8))
                elif name == "capacity":
                    expected = min(size, 256) if algorithm == "cms" else size
                    self.assertEqual(row["tp"], expected)
                    self.assertEqual(row["recall"], expected / size)
                elif algorithm != "cms":
                    self.assertEqual((row["tp"], row["fp"], row["fn"]), (5, 0, 0))

    def test_reject_bad_arguments(self):
        for args in (["--repeats", "0"], ["--seed", "1.2"], ["--worker", "--algorithm", "cms", "--size", "10"]):
            result = subprocess.run(["node", SCRIPT, "--out", self.batch, *args], capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"Invalid", result.stderr)

    def test_reject_corruption_before_drawing(self):
        for case in ("checksum", "duplicate", "missing", "seed", "netHeapBytes", "precision", "median"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                folder = Path(tmp)
                for source in self.batch.glob("*"):
                    if source.name in ("memory.csv", "collision.csv", "capacity.csv", "summary.json"):
                        shutil.copy(source, folder)
                summary = folder / "summary.json"
                report = json.loads(summary.read_text(encoding="utf-8"))
                path = folder / ("collision.csv" if case == "precision" else "memory.csv")
                rows = list(csv.reader(path.read_text(encoding="utf-8").splitlines()))
                if case == "duplicate":
                    rows[2] = rows[1]
                elif case == "missing":
                    rows.pop()
                elif case == "median":
                    report["medians"]["capacity"][0]["tp"] += 1
                elif case == "checksum":
                    rows[1][-1] = "100"
                else:
                    rows[1][rows[0].index(case)] = "123456789"
                with path.open("w", encoding="utf-8", newline="") as stream:
                    csv.writer(stream).writerows(rows)
                if case != "checksum":
                    report["sha256"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
                summary.write_text(json.dumps(report), encoding="utf-8")
                with self.assertRaises(ValueError):
                    plot.render(folder)
                self.assertFalse((folder / "charts").exists())
                self.assertFalse((folder / "summary_table.csv").exists())

    def test_render_raw_points_and_labels(self):
        save = Figure.savefig

        def checked_save(fig, path, dpi):
            self.assertEqual(len(fig.axes), 4)
            for ax in fig.axes:
                self.assertEqual(sum(len(c.get_offsets()) for c in ax.collections), 45)
            self.assertTrue(any(list(line.get_xdata()) == [256, 256] and line.is_dashed()
                                for line in fig.axes[-1].lines))
            self.assertEqual(fig.dpi, dpi)
            check_layout(self, fig)
            save(fig, path, dpi=dpi)

        with patch.object(Figure, "savefig", checked_save):
            plot.render(self.batch)
        image = self.batch / "charts/E3-ext.png"
        self.assertGreater(image.stat().st_size, 5000)
        with (self.batch / "summary_table.csv").open(encoding="utf-8-sig", newline="") as stream:
            self.assertEqual(len(list(csv.DictReader(stream))), 45)
        md = (self.batch / "summary_table.md").read_text(encoding="utf-8")
        self.assertIn("85.33%", md)
        self.assertIn("netHeapMiB", md)
