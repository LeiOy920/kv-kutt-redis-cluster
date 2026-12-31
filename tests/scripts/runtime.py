"""Live adapters. The offline E3 path never constructs a ClusterSession."""
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
import csv
import json
import os
import subprocess
import sys
import time

import psutil
import requests

from .metrics import REQUESTS, http_report, rows, validate_special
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


def worker_users(plan):
    users = plan["users"]
    requested = os.getenv("KV_LOCUST_WORKERS")
    if plan.get("readPct", 100) < 100:
        workers = 1  # Per-key write locks and version tracking are process-local.
    elif requested is not None:
        if not requested.isdecimal() or int(requested) < 1:
            raise ValueError("KV_LOCUST_WORKERS must be a positive integer")
        workers = min(int(requested), users)
    elif users < 4:
        workers = 1
    else:
        workers = min(4, max(1, (os.cpu_count() or 1) // 2), users)
    base, extra = divmod(users, workers)
    return [base + (i < extra) for i in range(workers)]


def locust_command(plan):
    return [sys.executable, "-m", "locust", "-f", "tests/locust/locustfile.py",
            "--headless", "-u", str(plan["users"]), "-r", str(plan["users"]),
            "--stop-timeout", "6", "--only-summary", "--exit-code-on-error", "1"]


def _watch_worker(proc, index, start, end):
    # Observe exits even during a blocking metrics call or the last sampling interval.
    code = proc.wait()
    at = time.time_ns() // 1_000_000
    if at < end:
        when = "before formal window" if at < start else "during sampling"
        raise RuntimeError(f"Locust exited {when}: worker {index} exit={code}")
    if code:
        raise RuntimeError(f"Locust worker {index} exit={code}")


def wait_until(stamp, exits):
    timeout = max(0, stamp / 1000 - time.time())
    done, pending = wait(exits, timeout=timeout, return_when=FIRST_EXCEPTION)
    for future in done:
        future.result()
    return pending


def _prime_load(proc):
    # A Windows venv launcher waits for the interpreter running Locust.
    # Retry a transient scan failure rather than sampling an idle launcher.
    for attempt in range(2):
        try:
            load = psutil.Process(proc.pid)
            if sys.platform == "win32":
                scan_error = None
                for child in load.children():
                    try:
                        if child.cmdline()[1:3] == ["-m", "locust"]:
                            load = child
                            break
                    except psutil.Error as exc:
                        scan_error = exc
                else:
                    if scan_error:
                        raise scan_error
            load.cpu_percent()
            return load
        except psutil.Error as exc:
            if proc.poll() is not None:
                raise RuntimeError("Locust exited before formal window") from exc
            if attempt:
                raise RuntimeError("Cannot identify Locust CPU process") from exc
            time.sleep(.05)


def capture(plan, folder, cluster, revision, procs, start, exits=()):
    psutil.cpu_percent()
    if sys.platform == "win32":
        wait_until(start - plan["warmupSec"] * 1000, exits)
    loads = [_prime_load(proc) for proc in procs]
    controlled = plan["experiment"] in ("E4", "E7")
    with (folder / "metrics.jsonl").open("x", encoding="utf-8") as log, ThreadPoolExecutor(1) as pool:
        wait_until(start, exits)
        if any(proc.poll() is not None for proc in procs):
            raise RuntimeError("Locust exited before formal window")
        control = pool.submit(bench, folder, "start-run") if controlled else None
        try:
            for second in range(plan["durationSec"] + 1):
                wait_until(start + second * 1000, exits)
                if second and control:
                    control.result()
                if second < plan["durationSec"] and any(proc.poll() is not None for proc in procs):
                    raise RuntimeError("Locust stopped during sampling")
                if second == plan["durationSec"] and controlled:
                    control = pool.submit(bench, folder, "stop-run")
                    controlled = False
                cpus = []
                for load in loads:
                    try:
                        cpus.append(float(load.cpu_percent()))
                    except psutil.NoSuchProcess:
                        if second < plan["durationSec"]:
                            raise
                        cpus.append(0.0)
                frame = dict(runId=plan["runId"], second=second, at=time.time_ns() // 1_000_000,
                             formalStartMs=start, hostCpu=psutil.cpu_percent(),
                             locustWorkersCpu=cpus, locustCpu=max(cpus))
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


def _merge_requests(folder, shards):
    # Responses within a shard are in completion order, not dispatch order.
    samples = [tuple(row.values()) for path in shards for row in rows(path, REQUESTS, exact=True)]
    samples.sort(key=lambda row: int(row[0]))
    temp = folder / "requests.tmp"
    with temp.open("x", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(REQUESTS.split(","))
        writer.writerows(samples)
    temp.replace(folder / "requests.csv")
    for path in shards:
        path.unlink()


def _stop_workers(procs):
    # Killing only the Windows venv launcher leaves its interpreter running.
    children = []
    for proc in procs:
        if proc.poll() is None:
            try:
                children.extend(psutil.Process(proc.pid).children(recursive=True))
            except psutil.NoSuchProcess:
                pass
    for child in reversed(children):
        try:
            child.kill()
        except psutil.NoSuchProcess:
            pass
    for proc in procs:
        if proc.poll() is None:
            proc.kill()
    for proc in procs:
        proc.wait()
    if children:
        psutil.wait_procs(children)


def http_run(plan, folder, cluster, revision):
    allocation = worker_users(plan)
    workers = len(allocation)
    # Reserve startup time outside warmup. Locust holds users until the warmup gate.
    buffer = 4 if workers == 1 else 8
    start = time.time_ns() // 1_000_000 + (buffer + plan["warmupSec"]) * 1000
    end = start + plan["durationSec"] * 1000
    env = dict(os.environ, KV_LOCUST_PLAN=str(folder / "plan.json"),
               KV_LOCUST_WORKERS=str(workers), KV_FORMAL_START_MS=str(start),
               KV_FORMAL_END_MS=str(end), PYTHONUTF8="1")
    procs, shards, exits = [], [], []
    with ThreadPoolExecutor(workers) as pool:
        try:
            for index, users in enumerate(allocation):
                suffix = f"-w{index}" if workers > 1 else ""
                shard = folder / f"requests{suffix}.csv"
                shards.append(shard)
                worker_env = dict(env, KV_LOCUST_WORKER_INDEX=str(index), KV_LOCUST_CSV=str(shard))
                with (folder / f"locust{suffix}.log").open("xb") as log:
                    proc = subprocess.Popen(locust_command(dict(plan, users=users)), cwd=ROOT,
                                            env=worker_env, stdout=log, stderr=log)
                procs.append(proc)
                exits.append(pool.submit(_watch_worker, proc, index, start, end))
            capture(plan, folder, cluster, revision, procs, start, exits)
            if wait_until(end + 15000, exits):
                raise RuntimeError("Locust worker timed out after formal window")
        finally:
            _stop_workers(procs)
    if workers > 1:
        _merge_requests(folder, shards)
    return http_report(plan, folder)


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
