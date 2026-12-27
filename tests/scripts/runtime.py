"""Live adapters. The offline E3 path never constructs a ClusterSession."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import subprocess
import sys
import time

import psutil
import requests

from .metrics import http_report, validate_special
from .plans import DEFAULTS, ROOT
from .workload import KEY, PREFIX, swap_addresses

COMPOSE = ["docker", "compose", "-f", "deploy/docker-compose.yml"]
BENCH = ["node", "code/contracts/bench.js"]
SCRIPTS = {"offline": "code/kv-opt/hot-detector/e3.js", "consistency": "code/kv-opt/local-cache/e6.js"}


def write_json(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                    encoding="utf-8")
    temp.replace(path)


def execute(command, folder, stage, timeout=600):
    proc = subprocess.run(command, cwd=ROOT, capture_output=True, timeout=timeout)
    with (folder / "run.log").open("a", encoding="utf-8") as log:
        log.write(f"{stage} exit={proc.returncode}\n")
        if proc.returncode and command[:2] == BENCH:
            log.write(proc.stderr.decode("utf-8", errors="replace")[:500])
    if proc.returncode:
        raise RuntimeError(f"{stage} exit={proc.returncode}")
    return proc.stdout


def bench(folder, op, *extra):
    return execute([*BENCH, "--plan", folder / "plan.json", "--op", op, *extra], folder, op)


def special(plan, folder):
    layer = plan["layer"]
    if layer == "kv":
        command = [*COMPOSE, "run", "--rm", "--no-deps", "-T", "-w", "/app", "app-a",
                   "node", "code/kv-opt/cluster/bench.js"]
    else:
        if not (ROOT / SCRIPTS[layer]).is_file():
            raise FileNotFoundError(SCRIPTS[layer])
        command = ["node", SCRIPTS[layer]]
    out = folder.relative_to(ROOT).as_posix() if folder.is_relative_to(ROOT) else folder.as_posix()
    execute([*command, "--plan", out + "/plan.json", "--out", out], folder, layer)
    return validate_special(plan, folder)


def check_slots(plan, folder):
    keys = [KEY + a for a in ["k000001", *swap_addresses(plan)]]
    script = """const c=require('../kv-opt/cluster').createCluster();
    (async()=>{try {const a=[]; for(const k of process.argv.slice(1)) a.push(await c.getSlotOwner(k));
    console.log(JSON.stringify(a))}finally{await c.close()}})()"""
    output = execute([*COMPOSE, "exec", "-T", "app-a", "node", "-e", script, *keys],
                     folder, "E7 slot owners", timeout=30)
    owners = json.loads(output)
    write_json(folder / "slots.json", dict(zip(keys, owners, strict=True)))
    if len({o["nodeId"] for o in owners}) != 3:
        raise ValueError("E7 requires distinct masters; rerun with --swap-addresses")


class ConfigError(RuntimeError):
    pass


class ClusterSession:
    def __init__(self, instances):
        self.instances = instances
        self.client = requests.Session()
        self.client.trust_env = False
        self.client.headers["X-KV-Admin-Token"] = os.getenv("KV_ADMIN_TOKEN", "")

    def api(self, base, path="config", config=None):
        r = self.client.request("GET" if config is None else "PUT", base + DEFAULTS["paths"][path],
                                json=config, allow_redirects=False, timeout=5)
        if r.status_code != 200:
            raise ConfigError(f"{base} {path} HTTP {r.status_code}")
        return r.json()

    def configs(self):
        return [self.api(url) for url in self.instances]

    def sync(self, before, targets):
        # A previous half-applied PUT can leave revisions out of step. Catch up
        # the lower side using the desired config, then verify both values.
        revision = max(c["revision"] for c in before) + 1
        if revision - min(c["revision"] for c in before) > 10:
            raise ConfigError("unexpected revision gap")
        for url, old, target in zip(self.instances, before, targets, strict=True):
            for rev in range(old["revision"], revision):
                if self.api(url, config=dict(target, revision=rev)) != dict(target, revision=rev + 1):
                    raise ConfigError("unexpected PUT response")
        if self.configs() != [dict(c, revision=revision) for c in targets]:
            raise ConfigError("A/B config mismatch")
        return revision

    def apply(self, config):
        before = self.configs()
        try:
            return self.sync(before, [config, config])
        except Exception as exc:
            try:
                self.sync(self.configs(), before)
            except Exception as rollback:
                raise ConfigError("A/B rollback failed") from rollback
            raise ConfigError("A/B config rejected; rollback verified") from exc

    def restore(self):
        sql = dict(DEFAULTS["config"], store="sql")
        self.sync(self.configs(), [sql, sql])


def smoke_update(plan, folder):
    path = folder / "mutation.json"
    short = "k000001"

    def update(prefix):
        target = prefix + short
        write_json(path, dict(instanceId="A", op="update", key=KEY + short, target=target))
        bench(folder, "mutate", "--input", path)
        for base in plan["instances"]:
            r = requests.get(base + "/" + short, allow_redirects=False, timeout=5)
            if r.status_code != 302 or r.headers.get("Location") != target:
                raise ConfigError("smoke update redirect mismatch")

    try:
        update("https://example.org/v2/")
    finally:
        update(PREFIX)


def locust_command(plan):
    return [sys.executable, "-m", "locust", "-f", "tests/locust/locustfile.py",
            "--headless", "-u", str(plan["users"]), "-r", str(plan["users"]),
            "--stop-timeout", "6", "--only-summary", "--exit-code-on-error", "1"]


def wait_until(stamp):
    time.sleep(max(0, stamp / 1000 - time.time()))


def capture(plan, folder, cluster, revision, proc, start):
    load = psutil.Process(proc.pid)
    load.cpu_percent()
    psutil.cpu_percent()
    controlled = plan["experiment"] in ("E4", "E7")
    with (folder / "metrics.jsonl").open("x", encoding="utf-8") as log, ThreadPoolExecutor(1) as pool:
        wait_until(start)
        if proc.poll() is not None:
            raise RuntimeError("Locust exited before formal window")
        control = pool.submit(bench, folder, "start-run") if controlled else None
        try:
            for second in range(plan["durationSec"] + 1):
                wait_until(start + second * 1000)
                if second and control:
                    control.result()
                if second < plan["durationSec"] and proc.poll() is not None:
                    raise RuntimeError("Locust stopped during sampling")
                if second == plan["durationSec"] and controlled:
                    control = pool.submit(bench, folder, "stop-run")
                    controlled = False
                try:
                    cpu = load.cpu_percent()
                except psutil.NoSuchProcess:
                    if second < plan["durationSec"]:
                        raise
                    cpu = 0
                frame = dict(runId=plan["runId"], second=second, at=time.time_ns() // 1_000_000,
                             formalStartMs=start, hostCpu=psutil.cpu_percent(),
                             locustCpu=cpu)
                for side, url in zip("AB", plan["instances"]):
                    frame[side] = cluster.api(url, "metrics")
                    nodes = frame[side].pop("nodes", None)
                    if not frame.get("nodes"):
                        frame["nodes"] = nodes
                    if frame[side]["revision"] != revision:
                        frame["revisionMismatch"] = True
                log.write(json.dumps(frame, separators=(",", ":")) + "\n")
                log.flush()
            if control:
                control.result()
        finally:
            if controlled:
                pool.submit(bench, folder, "stop-run").result()


def http_run(plan, folder, cluster, revision):
    # Reserve startup time outside warmup. Locust holds users until the warmup gate.
    start = time.time_ns() // 1_000_000 + (4 + plan["warmupSec"]) * 1000
    end = start + plan["durationSec"] * 1000
    env = dict(os.environ, KV_LOCUST_PLAN=str(folder / "plan.json"),
               KV_LOCUST_CSV=str(folder / "requests.csv"), KV_FORMAL_START_MS=str(start),
               KV_FORMAL_END_MS=str(end), PYTHONUTF8="1")
    with (folder / "locust.log").open("xb") as log:
        proc = subprocess.Popen(locust_command(plan), cwd=ROOT, env=env, stdout=log, stderr=log)
        try:
            capture(plan, folder, cluster, revision, proc, start)
            code = proc.wait(timeout=15)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    report = http_report(plan, folder)
    if code:
        report["status"] = "failed"
        report["limitations"].append(f"Locust exit={code}")
    return report


def run_online(plan, folder, cluster):
    if plan["mode"] == "formal":
        # Kutt falls back to contract doubles when optional modules are absent.
        for field, module in (("detector", "hot-detector"), ("replicas", "replica-router"),
                              ("cache", "local-cache")):
            if plan["config"][field] != "off" and not (ROOT / "code/kv-opt" / module / "index.js").is_file():
                raise FileNotFoundError(f"formal run needs real module code/kv-opt/{module}")
    if plan["experiment"] == "E7":
        check_slots(plan, folder)
    cluster.configs()
    bench(folder, "seed")
    bench(folder, "reset")
    revision = cluster.apply(plan["config"])
    try:
        bench(folder, "check")
    except RuntimeError as exc:
        raise ConfigError("bench check failed after config sync") from exc
    if plan["experiment"] == "smoke":
        smoke_update(plan, folder)
    if plan["experiment"] == "E6":
        return special(plan, folder)
    return http_run(plan, folder, cluster, revision)
