"""Run an isolated experiment batch from the repository root."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
from uuid import uuid4

import psutil

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    __package__ = "scripts"

from .metrics import IDENTITY, read_json
from .plans import DEPENDENCIES, EXPERIMENTS, ROOT, expand, expected_seconds
from .runtime import (COMPOSE, ClusterSession, ConfigError, run_online, special, worker_users, write_json)
from .workload import sequence_digest, swap_addresses


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment", choices=["all", "smoke", *EXPERIMENTS], required=True)
    parser.add_argument("--mode", choices=["formal", "local"], default="local")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--group", choices=list("ABCDEF"))
    parser.add_argument("--repeat", type=int, choices=[1, 2, 3])
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--batch-id")
    parser.add_argument("--e1-layer", choices=["http", "kv", "both"], default="both")
    parser.add_argument("--swap-addresses", nargs=2, metavar=("AT20", "AT40"))
    args = parser.parse_args(argv)
    if args.experiment == "smoke" and args.mode != "local":
        parser.error("smoke requires local mode")
    if args.batch_id is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", args.batch_id):
        parser.error("invalid batch id")
    return args


def capture_resources():
    try:
        result = subprocess.run([*COMPOSE, "config", "--format", "json"], cwd=ROOT,
                                capture_output=True, timeout=10, check=True)
        services = json.loads(result.stdout)["services"]
        return {name: {k: service.get(k) for k in ("image", "mem_limit", "cpus")}
                for name, service in services.items()}
    except (OSError, subprocess.SubprocessError, ValueError, KeyError):
        return {"unavailable": True}


def metadata(plan, commit, resources):
    meta = dict(runId=plan["runId"], mode=plan["mode"], gitCommit=commit,
                timestamp=datetime.now().astimezone().isoformat(), owner=os.getenv("KV_OPERATOR", "T1"),
                command=[sys.executable, *sys.argv], cpu=platform.processor(), cores=psutil.cpu_count(),
                ramBytes=psutil.virtual_memory().total, platform=platform.platform(),
                python=platform.python_version(), resources=resources,
                initialState={"http": "reset then check and warmup", "kv": "runId namespace",
                              "offline": "new process", "consistency": "reset then B prewarm"}[plan["layer"]])
    if plan["layer"] in ("kv", "http"):
        meta["sequence"] = dict(sequence_digest(plan, 10000), prefixCount=10000)
    else:
        meta["sequence"] = dict(seed=plan["seed"], generator=plan["layer"])
    if plan["layer"] == "http":
        meta["locustWorkers"] = len(worker_users(plan))
        if meta["locustWorkers"] > 1:
            meta["sequence"]["sharding"] = "stride"
    return meta


def comparisons(entries, results):
    # A may run last after group rotation. Only compare a passed, same-repeat A.
    baselines = {}
    selected = [e for e in entries if e["experiment"] in ("E4", "E8") and e["status"] == "passed"]
    for entry in selected:
        if entry["group"] == "A":
            baselines[entry["experiment"], entry["repeat"]] = read_json(
                results / entry["runId"] / "summary.json")["metrics"]
    for entry in selected:
        path = results / entry["runId"] / "summary.json"
        report = read_json(path)
        metrics = report["metrics"]
        exp = entry["experiment"]
        base = baselines.get((exp, entry["repeat"]))
        fields = {"extraBytes": "usedBytes"} if exp == "E4" else {"deltaQps": "qps", "deltaP99Ms": "p99Ms"}
        for label, name in fields.items():
            metrics[label] = metrics[name] - base[name] if base else None
        if not base:
            report["limitations"].append("no passed same-repeat A baseline")
        write_json(path, report)


def run_batch(plans, batch, results):
    batch_dir = results / batch
    batch_dir.mkdir(parents=True, exist_ok=False)
    manifest = dict(batchId=batch, mode=plans[0]["mode"], runs=[])
    target = batch_dir / "manifest.json"
    write_json(target, manifest)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    resources, cluster, abort = None, None, False
    try:
        for plan in plans:
            folder = results / plan["runId"]
            folder.mkdir(exist_ok=False)
            write_json(folder / "plan.json", plan)
            layer = plan["layer"]
            if layer != "offline" and resources is None:
                resources = capture_resources()
            write_json(folder / "meta.json", metadata(plan, commit, {} if layer == "offline" else resources))
            entry = {k: plan[k] for k in (*IDENTITY, "layer", "mode")}
            entry.update(status="incomplete", path=f"results/{folder.name}")
            manifest["runs"].append(entry)
            write_json(target, manifest)
            print(f"Running {folder.name}", flush=True)
            try:
                if layer in ("offline", "kv"):
                    report = special(plan, folder)
                else:
                    if os.getenv("KV_EXPERIMENT_MODE") != "1":
                        raise RuntimeError("requires KV_EXPERIMENT_MODE=1")
                    if cluster is None:
                        cluster = ClusterSession(plan["instances"])
                    report = run_online(plan, folder, cluster)
                    if (report["metrics"].get("wrongLocation") or
                            "unexpected config revision" in report["limitations"]):
                        abort = True
            except Exception as exc:
                if isinstance(exc, ConfigError):
                    abort = True
                error = f"{type(exc).__name__}: {exc}"
                print(f"{folder.name} failed: {error}", file=sys.stderr)
                if (folder / "summary.json").exists():
                    (folder / "summary.json").rename(folder / "subprocess-summary.json")
                report = dict({k: plan[k] for k in IDENTITY}, status="failed", metrics={}, limitations=[error])
            write_json(folder / "summary.json", report)
            entry["status"] = report["status"]
            print(entry["status"], *report["limitations"], flush=True,
                  file=sys.stdout if entry["status"] == "passed" else sys.stderr)
            write_json(target, manifest)
            if abort:
                manifest["aborted"] = True
                break
    finally:
        if cluster:
            try:
                cluster.restore()
            except Exception as exc:
                manifest["restoreError"] = str(exc)
                print(f"SQL restore failed: {exc}", file=sys.stderr)
            finally:
                cluster.client.close()
        comparisons(manifest["runs"], results)
        write_json(target, manifest)
        print(f"Manifest: {target}")
    return int("restoreError" in manifest or any(e["status"] != "passed" for e in manifest["runs"]))


def main(argv=None):
    args = arguments(argv)
    batch = args.batch_id or f"{args.mode}-{datetime.now():%Y%m%d-%H%M%S}-{uuid4().hex[:8]}"
    plans = list(expand(args, batch))
    if not plans:
        raise ValueError("no matching experiments")
    for p in plans:
        if p["experiment"] == "E7":
            swap_addresses(p)
    print(f"{batch}: {len(plans)} runs, estimated active seconds {expected_seconds(plans)} "
          "(excludes setup and offline virtual time)")
    if args.dry_run:
        for plan in plans:
            print(json.dumps(dict(plan, dependencies=DEPENDENCIES[plan["layer"]])))
        return 0
    return run_batch(plans, batch, ROOT / "results")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        sys.exit(f"run failed: {exc}")
