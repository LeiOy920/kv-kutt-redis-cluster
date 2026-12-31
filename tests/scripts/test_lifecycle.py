"""Run the real Node bench CLI and Locust against two temporary loopback origins."""
import base64
import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

import psutil

from .metrics import REQUESTS, read_json
from .plans import DEFAULTS
from .run import run_batch
from .runtime import _merge_requests, _watch_worker, capture, http_run, worker_users
from .test_orchestrator import plans


class Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def reply(self, data, status=200, headers=None):
        body = json.dumps(data).encode()
        self.send_response(status)
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def payload(self):
        return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

    def do_GET(self):
        if self.path == "/api/kv-config":
            self.reply(self.server.config)
        elif self.path == "/api/kv-metrics":
            count = self.server.reads
            self.reply(dict(instanceId=self.server.side, revision=self.server.config["revision"],
                            totals=dict(since=1, redisReads=count, original=count, copy=0,
                                        sql=0, l1Hits=0, l1Misses=0, fallback=0),
                            nodes=[dict(nodeId=f"m{i}", role="master", readQps=i,
                                        usedBytes=10000, healthy=True) for i in range(1, 4)]))
        elif self.path.startswith("/api/v2/links?"):
            self.reply(dict(data=[dict(uuid=k, address=k, target=v) for k, v in self.server.links.items()]))
        elif self.path[1:] in self.server.links:
            if self.headers["Host"] == "links.test":
                self.server.load_connections.add(self.client_address)
            self.server.reads += 1
            self.reply(None, 302, {"Location": self.server.links[self.path[1:]]})
        else:
            self.reply({}, 404)

    def do_POST(self):
        if self.path == "/internal/kv/reset" and self.headers.get("X-KV-Internal-Token") == "test":
            self.server.reads = 0
            self.reply({})
        elif self.path == "/api/v2/links":
            data = self.payload()
            self.server.links[data["customurl"]] = data["target"]
            self.reply({}, 201)
        else:
            self.reply({}, 403)

    def do_PATCH(self):
        address = self.path.split("/")[-1]
        self.server.links[address] = self.payload()["target"]
        self.server.updates += 1
        event = dict(source=self.server.side, op="update", eventId="test", committedAt=int(time.time() * 1000),
                     keys=[dict(key="link:default:" + address, version=self.server.updates)])
        encoded = base64.urlsafe_b64encode(json.dumps(event).encode()).decode().rstrip("=")
        self.reply({}, headers={"X-KV-Commit": encoded})

    def do_PUT(self):
        data = self.payload()
        if data["revision"] != self.server.config["revision"] or self.headers.get("X-KV-Admin-Token") != "test":
            self.reply({}, 409)
            return
        self.server.config = dict(data, revision=data["revision"] + 1)
        self.reply(self.server.config)


class LifecycleTests(unittest.TestCase):
    @patch("scripts.runtime.sys.platform", "win32")
    @patch("scripts.runtime.psutil.Process")
    def test_capture_retries_scan_and_skips_vanished_child(self, process):
        proc = Mock(pid=10)
        proc.poll.return_value = None
        gone, worker = Mock(), Mock()
        gone.cmdline.side_effect = psutil.NoSuchProcess(11)
        worker.cmdline.return_value = ["python", "-m", "locust"]
        worker.cpu_percent.side_effect = [0, 73]
        process.return_value.children.side_effect = [psutil.AccessDenied(10), [gone, worker]]
        plan = dict(experiment="smoke", runId="test", warmupSec=0, durationSec=0, instances=[])
        with tempfile.TemporaryDirectory() as tmp:
            capture(plan, Path(tmp), None, 1, [proc], 0)
            self.assertEqual(read_json(Path(tmp) / "metrics.jsonl")["locustCpu"], 73)
            process.return_value.cpu_percent.assert_not_called()

    @patch("scripts.runtime.sys.platform", "win32")
    @patch("scripts.runtime.psutil.Process")
    def test_capture_early_exit_during_scan(self, process):
        proc = Mock(pid=10)
        proc.poll.return_value = 1
        child = Mock()
        child.cmdline.side_effect = psutil.AccessDenied(11)
        process.return_value.children.side_effect = [psutil.NoSuchProcess(10), [child]]
        for step in ("children", "cmdline"):
            with self.subTest(step=step), self.assertRaisesRegex(RuntimeError, "Locust exited before formal window"):
                capture(dict(warmupSec=0), None, None, 1, [proc], 0)

    @patch("scripts.runtime.os.cpu_count", return_value=16)
    def test_worker_allocation(self, cores):
        with patch.dict(os.environ):
            os.environ.pop("KV_LOCUST_WORKERS", None)
            self.assertEqual(worker_users(dict(users=100)), [25] * 4)
            self.assertEqual(worker_users(dict(users=10)), [3, 3, 2, 2])
            self.assertEqual(worker_users(dict(users=2)), [2])
            cores.return_value = 4
            self.assertEqual(worker_users(dict(users=10)), [5, 5])
            cores.return_value = None
            self.assertEqual(worker_users(dict(users=100)), [100])
            os.environ["KV_LOCUST_WORKERS"] = "3"
            self.assertEqual(worker_users(dict(users=10)), [4, 3, 3])
            self.assertEqual(worker_users(dict(users=2)), [1, 1])
            self.assertEqual(worker_users(dict(users=100, readPct=90)), [100])
            for bad in ("0", "-1", "", "abc", "1.5"):
                os.environ["KV_LOCUST_WORKERS"] = bad
                with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "KV_LOCUST_WORKERS"):
                    worker_users(dict(users=100))

    def test_merge_out_of_order_and_reject_invalid_header(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            shards = [folder / f"requests-w{i}.csv" for i in range(2)]
            a = "11,A,k1,302,1,0.123456,1\n"
            b = "2,B,k2,302,1,0.222222,1\n"
            shards[0].write_text(REQUESTS + "\n" + a + b)
            shards[1].write_text("bad\n" + b)
            with self.assertRaisesRegex(ValueError, "invalid header"):
                _merge_requests(folder, shards)
            self.assertTrue(all(path.exists() for path in shards))
            self.assertFalse((folder / "requests.csv").exists())
            shards[1].write_text(REQUESTS + "\n" + b)
            _merge_requests(folder, shards)
            self.assertEqual((folder / "requests.csv").read_text(), REQUESTS + "\n" + b + b + a)
            self.assertFalse(any(path.exists() for path in shards))

    @patch.dict(os.environ, KV_LOCUST_WORKERS="2")
    def test_worker_early_exit_kills_sibling_interpreter(self):
        script = """
import os, sys, time
from pathlib import Path
pid = Path(os.environ['KV_LOCUST_PLAN']).with_name('sibling.pid')
if os.environ['KV_LOCUST_WORKER_INDEX'] == '0':
    pid.write_text(str(os.getpid()))
    time.sleep(30)
else:
    while not pid.exists():
        time.sleep(.01)
    sys.exit(7)
"""
        plan, = plans("smoke")
        with tempfile.TemporaryDirectory() as tmp, patch("scripts.runtime.locust_command",
                return_value=[sys.executable, "-c", script]):
            with self.assertRaisesRegex(RuntimeError, "worker 1 exit=7"):
                http_run(plan, Path(tmp), None, 1)
            self.assertFalse(psutil.pid_exists(int((Path(tmp) / "sibling.pid").read_text())))

    def test_clean_exit_in_final_interval_and_error_after_end_both_fail(self):
        proc = Mock()
        for at, code, message in [(1999, 0, "during sampling"), (2001, 1, "worker 1 exit=1")]:
            with self.subTest(at=at), patch("scripts.runtime.time.time_ns", return_value=at * 1000000):
                proc.wait.return_value = code
                with self.assertRaisesRegex(RuntimeError, message):
                    _watch_worker(proc, 1, 1000, 2000)

    @patch.dict(os.environ, KV_LOCUST_WORKERS="2", KV_EXPERIMENT_MODE="1")
    def test_timeout_fails_manifest_and_kills_workers(self):
        plan, = plans("smoke")
        workers = []

        def record_workers(plan, folder, cluster, revision, procs, start, exits):
            workers.extend(procs)

        with (tempfile.TemporaryDirectory() as tmp,
              patch("scripts.run.capture_resources", return_value={}),
              patch("scripts.run.ClusterSession"),
              patch("scripts.runtime.bench"), patch("scripts.runtime.smoke_update"),
              patch("scripts.runtime.capture", side_effect=record_workers),
              patch("scripts.runtime.wait_until", return_value={object()}),
              patch("scripts.runtime.locust_command", return_value=[sys.executable, "-c",
                                                                   "import time; time.sleep(30)"])):
            folder = Path(tmp)
            self.assertEqual(run_batch([plan], "test", folder), 1)
            self.assertEqual(len(workers), 2)
            self.assertTrue(all(proc.returncode is not None for proc in workers))
            self.assertEqual(read_json(folder / "test/manifest.json")["runs"][0]["status"], "failed")
            report = read_json(folder / plan["runId"] / "summary.json")
            self.assertIn("timed out", report["limitations"][0])

    def test_smoke_end_to_end(self):
        self.run_smoke(read_pct=100)

    def test_mixed_end_to_end(self):
        self.run_smoke(read_pct=95, requested=2)

    def test_two_workers_end_to_end(self):
        self.run_smoke(read_pct=100, requested=2)

    def run_smoke(self, read_pct, requested=1):
        servers, links = [], {}
        for side in "AB":
            server = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
            servers.append(server)
            server.config = dict(DEFAULTS["config"], store="sql")
            server.load_connections = set()
            server.side, server.links, server.reads, server.updates = side, links, 0, 0
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
        plan, = plans("smoke")
        plan.update(datasetSize=4, warmupSec=1, durationSec=2, readPct=read_pct, hostHeader="links.test",
                    instances=[f"http://127.0.0.1:{s.server_port}" for s in servers])
        with tempfile.TemporaryDirectory() as tmp, patch.dict(
                os.environ, KV_EXPERIMENT_MODE="1", KV_ADMIN_TOKEN="test", KV_LOCUST_WORKERS=str(requested),
                KV_INTERNAL_TOKEN="test", KV_API_KEY="test"), patch("scripts.run.capture_resources", return_value={}):
            code = run_batch([plan], "test", Path(tmp))
            run = Path(tmp) / plan["runId"]
            report = read_json(run / "summary.json")
            self.assertEqual(code, 0, report)
            self.assertEqual(report["status"], "passed")
            self.assertEqual(report["metrics"]["errorRate"], 0)
            self.assertGreater(report["metrics"]["qps"], 0)
            workers = requested if read_pct == 100 else 1
            meta = read_json(run / "meta.json")
            self.assertEqual(meta["locustWorkers"], workers)
            self.assertEqual(meta["sequence"].get("sharding"), "stride" if workers > 1 else None)
            self.assertFalse(list(run.glob("requests-w*.csv")))
            self.assertEqual(len(list(run.glob("locust*.log"))), workers)
            if workers > 1:
                with (run / "requests.csv").open() as log:
                    samples = list(csv.DictReader(log))
                stamps = [int(row["startMs"]) for row in samples]
                self.assertEqual(stamps, sorted(stamps))
                self.assertEqual(len(samples), report["metrics"]["samples"])
                self.assertLessEqual(abs(sum(1 if r["instanceId"] == "A" else -1 for r in samples)), 1)
            if read_pct == 100:
                self.assertEqual(servers[0].updates, 2)
                self.assertFalse((run / "mixed.csv").exists())
            else:
                with (run / "mixed.csv").open() as log:
                    reader = csv.DictReader(log)
                    self.assertEqual(reader.fieldnames, "startMs,instanceId,key,operation,ok".split(","))
                    writes = [row for row in reader if row["operation"] == "write"]
                self.assertTrue(writes)
                self.assertTrue(all(row["ok"] == "1" for row in writes))
                self.assertEqual(report["metrics"]["writes"], len(writes))
            self.assertEqual(len(links), 4)
            for s in servers:
                self.assertTrue(s.load_connections)
                self.assertLessEqual(len(s.load_connections), plan["users"])
                self.assertEqual(s.config, dict(DEFAULTS["config"], revision=2, store="sql"))
            frames = [json.loads(line) for line in (run / "metrics.jsonl").read_text().splitlines()]
            self.assertGreater(max(frame["locustCpu"] for frame in frames), 0)
            for frame in frames:
                self.assertEqual(len(frame["locustWorkersCpu"]), workers)
                self.assertEqual(frame["locustCpu"], max(frame["locustWorkersCpu"]))
                self.assertEqual(len(frame["nodes"]), 3)
                self.assertNotIn("nodes", frame["B"])
