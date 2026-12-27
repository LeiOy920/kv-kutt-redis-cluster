"""Run the real Node bench CLI and Locust against two temporary loopback origins."""
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from .metrics import read_json
from .plans import DEFAULTS
from .run import run_batch
from .test_orchestrator import plans


class Origin(BaseHTTPRequestHandler):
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
    def test_smoke_end_to_end(self):
        servers, links = [], {}
        for side in "AB":
            server = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
            servers.append(server)
            server.config = dict(DEFAULTS["config"], store="sql")
            server.side, server.links, server.reads, server.updates = side, links, 0, 0
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
        plan, = plans("smoke")
        plan.update(datasetSize=4, warmupSec=1, durationSec=2,
                    instances=[f"http://127.0.0.1:{s.server_port}" for s in servers])
        with tempfile.TemporaryDirectory() as tmp, patch.dict(
                os.environ, KV_EXPERIMENT_MODE="1", KV_ADMIN_TOKEN="test",
                KV_INTERNAL_TOKEN="test", KV_API_KEY="test"), patch("scripts.run.capture_resources", return_value={}):
            code = run_batch([plan], "test", Path(tmp))
            run = Path(tmp) / plan["runId"]
            report = read_json(run / "summary.json")
            self.assertEqual(code, 0, report)
            self.assertEqual(report["status"], "passed")
            self.assertEqual(report["metrics"]["errorRate"], 0)
            self.assertGreater(report["metrics"]["qps"], 0)
            self.assertEqual(servers[0].updates, 2)
            self.assertEqual(len(links), 4)
            for s in servers:
                self.assertEqual(s.config, dict(DEFAULTS["config"], revision=2, store="sql"))
            for line in (run / "metrics.jsonl").read_text().splitlines():
                frame = json.loads(line)
                self.assertEqual(len(frame["nodes"]), 3)
                self.assertNotIn("nodes", frame["B"])
