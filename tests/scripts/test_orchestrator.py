from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from .metrics import read_json
from .plans import DEFAULTS, ROOT, expand
from .run import arguments, run_batch
from .runtime import ClusterSession, ConfigError, SCRIPTS, special, write_json

FAKE = r"""
const fs = require("fs"), path = require("path");
const plan = JSON.parse(fs.readFileSync(process.argv[3]));
const dir = process.argv[5], offline = plan.experiment === "E3";
const {runId, experiment, group, repeat} = plan;
const file = f => path.join(dir, f);
const payload = offline ? "tMs,key,truth,level,event,rate\n1000,x,1,1,enter,12\n" :
   "eventId,committedAt,startMs,endMs,instanceId,version,status,classification\nx,1,10,11,B,1,302,stale\n";
const report = {runId,experiment,group,repeat,status:"passed",limitations:[],metrics:offline ?
    {precision:.85,recall:.96,detectDelayMs:3,exitDelayMs:4,peakRssBytes:2000000} :
    {staleRatio:1,maxStaleMs:9,unrecovered:true}};
if(plan.test==="mismatch")report.runId="wrong";
fs.writeFileSync(file("summary.json"), JSON.stringify(report));
if(plan.test!=="missing") fs.writeFileSync(file(offline?"events.csv":"reads.csv"),
    plan.test==="empty"?payload.split("\n")[0]:plan.test==="bad_columns"?"a,b\n1,2\n":payload);
if(plan.test==="error") process.exit(3);
"""


def dry(*args):
    proc = subprocess.run([sys.executable, "tests/scripts/run.py", "--dry-run", *args],
                          cwd=ROOT, capture_output=True, text=True, check=True)
    return [json.loads(line) for line in proc.stdout.splitlines()[1:]]


def plans(exp, batch="test"):
    return list(expand(arguments(["--experiment", exp, "--repeat", "1"]), batch))


class OrchestratorTests(unittest.TestCase):
    def test_matrix(self):
        runs = dry("--experiment", "all", "--mode", "formal", "--seed", "42")
        self.assertEqual(len({r["runId"] for r in runs}), 96)
        self.assertEqual(Counter(r["experiment"] for r in runs),
                         dict(E1=15, E2=6, E3=9, E4=18, E5=12, E6=18, E7=3, E8=15))
        for p in runs:
            self.assertEqual(p["seed"], 41 + p["repeat"])
            c = p["config"]
            if p["experiment"] == "E4":
                self.assertEqual(c["cache"], "off")
            if p["experiment"] == "E5":
                self.assertEqual((c["detector"], c["capacity"], c["ttlMs"]), ("sliding", 1000, 3000))
            if p["experiment"] == "E8" and p["group"] == "A":
                self.assertEqual(c, DEFAULTS["config"])
        self.assertEqual([p["group"] for p in runs if p["experiment"] == "E2"], list("ABBAAB"))
        self.assertEqual({(p["group"], p["loss"]) for p in runs if p["experiment"] == "E6"},
                         {(g, loss) for g in "ABC" for loss in ("normal", "drop")})

    def test_selections(self):
        smoke, = dry("--experiment", "smoke", "--mode", "local")
        self.assertEqual([smoke[k] for k in ("datasetSize", "users", "warmupSec", "durationSec")],
                         [100, 2, 2, 10])
        run, = dry("--experiment", "E4", "--group", "B", "--repeat", "2", "--mode", "formal", "--seed", "42")
        self.assertEqual(run["seed"], 43)
        self.assertEqual(run["config"]["fixedCount"], 1)
        self.assertEqual(len(dry("--experiment", "E1", "--e1-layer", "kv")), 6)

    def test_special_subprocesses(self):
        for exp in ("E3", "E6"):
            for case in ("valid", "missing", "error", "empty", "mismatch", "bad_columns"):
                with self.subTest(exp=exp, case=case), tempfile.TemporaryDirectory() as tmp:
                    folder = Path(tmp)
                    plan = dict(plans(exp)[0], test=case)
                    script = folder / "fake.js"
                    script.write_text(FAKE)
                    write_json(folder / "plan.json", plan)
                    with patch.dict(SCRIPTS, {plan["layer"]: str(script)}):
                        if case == "valid":
                            report = special(plan, folder)
                            self.assertEqual(report["status"], "passed")
                            if exp == "E6":
                                self.assertTrue(report["metrics"]["unrecovered"])
                        else:
                            with self.assertRaises((OSError, RuntimeError, ValueError)):
                                special(plan, folder)

    def test_e3_offline_and_nonoverwrite(self):
        with tempfile.TemporaryDirectory() as tmp, patch("scripts.run.capture_resources",
                side_effect=AssertionError("Docker")), patch("scripts.run.ClusterSession",
                side_effect=AssertionError("HTTP")):
            root = Path(tmp)
            fake = root / "fake.js"
            fake.write_text(FAKE)
            with patch.dict(SCRIPTS, offline=str(fake)):
                self.assertEqual(run_batch(plans("E3"), "test", root), 0)
            path = root / "test/manifest.json"
            before = path.read_bytes()
            self.assertTrue(all(e["status"] == "passed" for e in read_json(path)["runs"]))
            with self.assertRaises(FileExistsError):
                run_batch(plans("E3"), "test", root)
            self.assertEqual(path.read_bytes(), before)
            with self.assertRaises(FileExistsError):
                run_batch(plans("E3"), "another", root)

    def test_half_applied_config_rolls_back(self):
        current = {u: dict(DEFAULTS["config"], store="sql") for u in "AB"}
        cluster = ClusterSession(["A", "B"])
        self.addCleanup(cluster.client.close)

        def api(base, path="config", config=None):
            if config is not None:
                self.assertEqual(config["revision"], current[base]["revision"])
                if base == "B" and config["store"] == "cluster":
                    raise ConfigError("simulated write failure")
                current[base] = dict(config, revision=config["revision"] + 1)
            return current[base]

        with patch.object(cluster, "api", api), self.assertRaisesRegex(ConfigError, "rollback verified"):
            cluster.apply(DEFAULTS["config"])
        self.assertEqual(current["A"], current["B"])
        self.assertEqual(current["A"]["store"], "sql")
