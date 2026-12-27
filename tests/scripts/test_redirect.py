import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest

import requests

from .plans import ROOT
from .runtime import locust_command, write_json
from .workload import PREFIX

spec = importlib.util.spec_from_file_location("client", ROOT / "tests/locust/locustfile.py")
client = importlib.util.module_from_spec(spec)
spec.loader.exec_module(client)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        short = self.path[1:]
        if short == "timeout":
            time.sleep(.25)
        self.send_response({"ok": 200, "missing": 404, "error": 503}.get(short, 302))
        self.send_header("Location", PREFIX + ("wrong" if short in ("bad", "k000002") else short))
        self.end_headers()

    def log_message(self, *args):
        pass


class RedirectTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def test_only_correct_location(self):
        with requests.Session() as session:
            for case in ("right", "bad", "ok", "missing", "error", "timeout"):
                with self.subTest(case=case):
                    self.assertEqual(client.verify_redirect(session, self.base, case, PREFIX + case,
                                                           timeout=.08), case == "right")
            self.assertFalse(client.verify_redirect(session, "http://127.0.0.1:1", "test", "x", .2))

    def test_headless(self):
        plan = dict(instances=[self.base] * 2, warmupSec=1, users=2, datasetSize=2,
                    traffic="uniform", seed=42)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            write_json(path / "plan.json", plan)
            start = int(time.time() * 1000) + 3200
            env = dict(os.environ, KV_LOCUST_PLAN=str(path / "plan.json"),
                       KV_LOCUST_CSV=str(path / "requests.csv"),
                       KV_FORMAL_START_MS=str(start), KV_FORMAL_END_MS=str(start + 1200))
            proc = subprocess.run(locust_command(plan), cwd=ROOT, env=env, timeout=25,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            log = proc.stdout.decode(errors="replace")
            self.assertEqual(proc.returncode, 1, log)
            self.assertIn("wrong_location", log)
            self.assertIn("/<shortlink>", log)
            with (path / "requests.csv").open() as handle:
                reader = csv.DictReader(handle)
                rows = list(reader)
                self.assertEqual(reader.fieldnames, "startMs,instanceId,key,status,locationOk,elapsedMs,ok".split(","))
            self.assertTrue(rows, log)
            self.assertEqual({r["instanceId"] for r in rows}, {"A", "B"})
            self.assertEqual({r["ok"] for r in rows}, {"0", "1"})
            self.assertTrue(all(start <= int(r["startMs"]) < start + 1200 for r in rows))
            self.assertTrue(all(int(r["ok"]) == r["key"].endswith("1") for r in rows))
