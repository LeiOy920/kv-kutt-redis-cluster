import csv
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from .metrics import IDENTITY
from .plans import ROOT, expand
from .run import arguments, comparisons
from .runtime import write_json
from .test_workload_metrics import fake_http


def make_run(plan, results):
    folder = results / plan["runId"]
    folder.mkdir()
    write_json(folder / "plan.json", plan)
    write_json(folder / "meta.json", dict(runId=plan["runId"]))
    report = {k: plan[k] for k in IDENTITY}
    report.update(status="passed", limitations=[])
    if plan["layer"] == "http":
        report = fake_http(plan, folder)
    elif plan["layer"] == "kv":
        (folder / "operations.csv").write_text("seq,startMs,key,elapsedMs,ok,error\n1,2,k000001,1,1,\n")
        report["metrics"] = dict(ops=1, qps=1 / 60, p99Ms=1)
    elif plan["layer"] == "offline":
        (folder / "events.csv").write_text("tMs,key,truth,level,event,rate\n1,x,1,1,enter,1\n")
        report["metrics"] = dict(precision=.9, recall=.8, detectDelayMs=10, exitDelayMs=11, peakRssBytes=1000000)
    else:
        (folder / "reads.csv").write_text(
            "eventId,committedAt,startMs,endMs,instanceId,version,status,classification\nx,1,2,3,B,1,302,stale\n")
        report["metrics"] = dict(staleRatio=1, maxStaleMs=1, unrecovered=True)
    write_json(folder / "summary.json", report)
    return dict({k: plan[k] for k in (*IDENTITY, "layer", "mode")}, status="passed", path=f"results/{folder.name}")


class PlotTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.results = Path(tmp.name) / "results"
        self.batch = self.results / "test"
        self.batch.mkdir(parents=True)

    def invoke(self, entries, mode="formal"):
        path = self.batch / "manifest.json"
        write_json(path, dict(batchId="test", mode=mode, runs=entries))
        return subprocess.run([sys.executable, "tests/scripts/plot.py", "--manifest", path],
                              cwd=ROOT, capture_output=True, timeout=90)

    def test_all(self):
        plans = expand(arguments(["--experiment", "all", "--mode", "formal"]), "test")
        entries = [make_run(p, self.results) for p in plans]
        comparisons(entries, self.results)
        entries.append(dict(entries[0], runId="excluded", status="incomplete"))
        proc = self.invoke(entries)
        self.assertEqual(proc.returncode, 0, proc.stderr.decode(errors="replace"))
        for exp in range(1, 9):
            image = self.batch / f"charts/E{exp}.png"
            self.assertTrue(image.read_bytes().startswith(b"\x89PNG"))
            self.assertGreater(image.stat().st_size, 5000)
        table = (self.batch / "summary_table.md").read_text(encoding="utf-8")
        self.assertIn("unrecovered", table)
        self.assertNotIn("excluded", table)
        self.assertIn("excluded", (self.batch / "failed_runs.csv").read_text(encoding="utf-8-sig"))
        with (self.batch / "summary_table.csv").open(encoding="utf-8-sig") as csvfile:
            self.assertEqual({row["runId"] for row in csv.DictReader(csvfile)},
                             {e["runId"] for e in entries[:-1]})

    def test_e1_only_allocates_panels_for_present_layers(self):
        from unittest.mock import patch
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.figure import Figure
        from .plot import draw

        for layers in [("kv",), ("http",), ("http", "kv")]:
            rows = [dict(runId=layer, layer=layer, label="B", mode="local",
                         metrics=dict(samples=10, qps=10, p99Ms=1)) for layer in layers]
            with self.subTest(layers=layers), patch.object(Figure, "savefig", autospec=True) as save:
                draw(plt, self.batch, "E1", rows)
                axes = save.call_args.args[0].axes
                self.assertEqual(len(axes), 2 * len(layers))
                self.assertTrue(all(ax.get_visible() for ax in axes))

    def test_footer_clears_two_line_ticks(self):
        from unittest.mock import patch
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.figure import Figure
        from .plot import draw

        def check(fig, path, dpi):
            fig.set_dpi(dpi)
            fig.canvas.draw()
            renderer = fig.canvas.get_renderer()
            ticks = [t.get_window_extent(renderer) for ax in fig.axes if ax.get_visible()
                     for t in ax.get_xticklabels()]
            refs = [t.get_window_extent(renderer) for t in fig.texts if t.get_text().startswith("run-")]
            self.assertEqual(len(refs), len(rows))
            self.assertGreater(min(t.y0 for t in ticks), max(r.y1 for r in refs))
            self.assertGreaterEqual(min(r.y0 for r in refs), 0)

        rows = [dict(runId=f"run-{i}", label="ABC"[i // 3], mode="local",
                     metrics=dict(samples=240, peakRssBytes=50000000)) for i in range(9)]
        with patch.object(Figure, "savefig", check):
            draw(plt, self.batch, "E3", rows)

    def test_invalid(self):
        p = next(expand(arguments(["--experiment", "smoke"]), "test"))
        entry = make_run(p, self.results)
        self.assertEqual(self.invoke([entry], "local").returncode, 0)
        image = self.batch / "charts/smoke.png"
        self.assertGreater(image.stat().st_size, 5000)
        image.unlink()
        (self.results / p["runId"] / "requests.csv").unlink()
        for entries in ([], [dict(entry, status="failed")], [entry], [dict(entry, runId="wrong")]):
            self.assertNotEqual(self.invoke(entries, "local").returncode, 0)
            self.assertTrue((self.batch / "failed_runs.csv").is_file())
            self.assertFalse(image.exists())
