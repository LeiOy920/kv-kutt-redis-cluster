"""Single-process headless Locust client. Importing verify_redirect needs no Locust runtime."""
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

import requests


def redirect_error(response, expected):
    if response.status_code != 302:
        return f"http_{response.status_code}" if response.status_code else "connection_or_timeout"
    if response.headers.get("Location") != expected:
        return "wrong_location"
    return None


def verify_redirect(session, base_url, address, expected_target, timeout=5.0):
    try:
        response = session.get(f"{base_url.rstrip('/')}/{address}", allow_redirects=False,
                               timeout=timeout)
        return redirect_error(response, expected_target) is None
    except requests.RequestException:
        return False


def now_ms():
    return time.time_ns() // 1_000_000


if "KV_LOCUST_PLAN" in os.environ:
    from gevent import sleep, spawn
    from gevent.lock import Semaphore
    from locust import HttpUser, events, task
    from locust.exception import StopUser

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from scripts.workload import KEY, PREFIX, Workload

    plan_file = Path(os.environ["KV_LOCUST_PLAN"])
    plan = json.loads(plan_file.read_text(encoding="utf-8-sig"))
    output = Path(os.environ["KV_LOCUST_CSV"])
    start = int(os.environ["KV_FORMAL_START_MS"])
    end = int(os.environ["KV_FORMAL_END_MS"])
    warmup = start - plan["warmupSec"] * 1000
    streams = [Workload(plan), Workload(plan)]
    counters = [0, 0]
    prefix = plan.get("targetPrefix", PREFIX)
    common_host = plan.get("hostHeader") or urlsplit(plan["instances"][0]).hostname
    locks, versions, targets = {}, {}, {}
    handles = []

    def make_csv(path, columns):
        handle = path.open("x", encoding="utf-8", newline="")
        handles.append(handle)
        writer = csv.writer(handle)
        writer.writerow(columns.split(","))
        handle.flush()
        return writer

    raw = make_csv(output, "startMs,instanceId,key,status,locationOk,elapsedMs,ok")
    if plan.get("readPct", 100) < 100:
        mixed = make_csv(output.with_name("mixed.csv"), "startMs,instanceId,key,operation,ok")

    @events.test_start.add_listener
    def schedule(environment, **kwargs):
        def finish():
            while now_ms() < end:
                sleep(0.25)
                for handle in handles:
                    handle.flush()
            environment.runner.quit()
        spawn(finish)

    @events.quitting.add_listener
    def close_files(**kwargs):
        for handle in handles:
            handle.close()

    def mutate(short, instance, stamp, formal):
        key = KEY + short
        with locks.setdefault(short, Semaphore()):
            version = versions.get(short, 1) + 1
            target = f"https://example.org/v{version}/{short}"
            body = dict(instanceId=instance, op="update", key=key, target=target)
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "input.json"
                path.write_text(json.dumps(body), encoding="utf-8")
                proc = subprocess.run(["node", "code/contracts/bench.js", "--plan", plan_file,
                                       "--op", "mutate", "--input", path], timeout=60,
                                      stdout=subprocess.DEVNULL)
            if formal:
                mixed.writerow([stamp, instance, key, "write", int(proc.returncode == 0)])
            proc.check_returncode()
            versions[short], targets[short] = version, target

    class ShortLinkUser(HttpUser):
        host = plan["instances"][0]

        def on_start(self):
            self.client.trust_env = False
            sleep(max(0, (warmup - now_ms()) / 1000))

        @task
        def request_link(self):
            stamp = now_ms()
            if stamp >= end:
                raise StopUser()
            formal = stamp >= start
            index = counters[formal] % 2
            counters[formal] += 1
            base, instance = plan["instances"][index], "AB"[index]
            short, op = streams[formal].next((stamp - start) / 1000)
            if op == "write":
                mutate(short, instance, stamp, formal)
                return
            version = versions.get(short)
            writing = short in locks and locks[short].locked()
            expected = targets.get(short, prefix + short)
            begin = time.perf_counter_ns()
            with self.client.get(f"{base}/{short}", headers={"Host": common_host},
                                 allow_redirects=False, catch_response=True, timeout=5.0,
                                 name="/<shortlink>") as response:
                elapsed = (time.perf_counter_ns() - begin) / 1e6
                if (writing or versions.get(short) != version or
                        (short in locks and locks[short].locked())):
                    if formal:
                        mixed.writerow([stamp, instance, KEY + short, "uncertain", ""])
                    return
                error = redirect_error(response, expected)
                if error:
                    response.failure(error)
                else:
                    response.success()
                if formal:
                    raw.writerow([stamp, instance, KEY + short, response.status_code or 0,
                                  int(response.headers.get("Location") == expected),
                                  f"{elapsed:.6f}", int(error is None)])
