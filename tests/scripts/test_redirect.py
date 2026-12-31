import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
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
        if short.startswith("k") and self.headers.get("Host") != "links.test":
            self.send_error(400)
            return
        if short == "k000004":
            self.close_connection = True
            return
        if short == "timeout":
            time.sleep(.25)
        self.send_response({"ok": 200, "missing": 404, "error": 503, "k000003": 200}.get(short, 302))
        self.send_header("loCATion", PREFIX + ("wrong" if short in ("bad", "k000002") else short))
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

    def test_verify_redirect_fast_session(self):
        # Keep Locust's gevent monkey-patching out of the unittest process.
        script = """
import sys
from locust.contrib.fasthttp import FastHttpSession
from locust.event import EventHook
sys.path.insert(0, 'tests/locust')
from locustfile import verify_redirect
base, prefix = sys.argv[1:]
session = FastHttpSession(base, EventHook(), None, max_retries=0)
try:
    for case in ('right', 'bad', 'ok', 'timeout', 'right'):
        print(verify_redirect(session, base, case, prefix + case, timeout=.08))
finally:
    session.client.close()
"""
        proc = subprocess.run([sys.executable, "-c", script, self.base, PREFIX], cwd=ROOT,
                              timeout=15, capture_output=True)
        self.assertEqual(proc.returncode, 0, proc.stderr.decode(errors="replace"))
        self.assertEqual(proc.stdout.split(), [b"True", b"False", b"False", b"False", b"True"])

    def test_fast_http_headless(self):
        plan = dict(instances=[self.base] * 2, warmupSec=1, users=2, datasetSize=4,
                    traffic="uniform", seed=42, hostHeader="links.test")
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
            self.assertIn("http_200", log)
            self.assertIn("connection_or_timeout", log)
            self.assertNotIn("Traceback", log)
            self.assertIn("/<shortlink>", log)
            with (path / "requests.csv").open() as handle:
                reader = csv.DictReader(handle)
                rows = list(reader)
                self.assertEqual(reader.fieldnames, "startMs,instanceId,key,status,locationOk,elapsedMs,ok".split(","))
            self.assertTrue(rows, log)
            self.assertEqual({r["instanceId"] for r in rows}, {"A", "B"})
            self.assertEqual({r["ok"] for r in rows}, {"0", "1"})
            self.assertTrue(all(start <= int(r["startMs"]) < start + 1200 for r in rows))
            self.assertEqual({(r["key"][-1], r["status"], r["locationOk"], r["ok"]) for r in rows},
                             {("1", "302", "1", "1"), ("2", "302", "0", "0"),
                              ("3", "200", "1", "0"), ("4", "0", "0", "0")})
