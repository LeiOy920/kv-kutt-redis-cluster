"""Headless Locust worker. Importing verify_redirect needs no Locust runtime."""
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


def _redirect_error(status, location_ok):
    if status != 302:
        return f"http_{status}" if status else "connection_or_timeout"
    if not location_ok:
        return "wrong_location"
    return None


def redirect_error(response, expected):
    status = response.status_code
    return _redirect_error(status, status == 302 and response.headers is not None
                           and response.headers.get("Location") == expected)


def verify_redirect(session, base_url, address, expected_target, timeout=5.0):
    url = f"{base_url.rstrip('/')}/{address}"
    # Importing Locust monkey-patches the caller. Only use it if already loaded.
    fast = sys.modules.get("locust.contrib.fasthttp")
    if fast and isinstance(session, fast.FastHttpSession):
        from gevent import Timeout
        # FastHttpSession sends unknown GET kwargs (including timeout) as query parameters.
        with Timeout(timeout, False):
            with session.get(url, allow_redirects=False, catch_response=True) as response:
                return (response.request_meta["exception"] is None and
                        redirect_error(response, expected_target) is None)
        return False
    try:
        response = session.get(url, allow_redirects=False, timeout=timeout)
        return redirect_error(response, expected_target) is None
    except requests.RequestException:
        return False


def now_ms():
    return time.time_ns() // 1_000_000


if "KV_LOCUST_PLAN" in os.environ:
    from gevent import sleep, spawn
    from gevent.lock import Semaphore
    from locust import FastHttpUser, events, task
    from locust.contrib.fasthttp import FastHttpSession
    from locust.exception import StopUser

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from scripts.workload import KEY, PREFIX, Workload

    plan_file = Path(os.environ["KV_LOCUST_PLAN"])
    plan = json.loads(plan_file.read_text(encoding="utf-8-sig"))
    output = Path(os.environ["KV_LOCUST_CSV"])
    start = int(os.environ["KV_FORMAL_START_MS"])
    end = int(os.environ["KV_FORMAL_END_MS"])
    warmup = start - plan["warmupSec"] * 1000
    workers = int(os.getenv("KV_LOCUST_WORKERS", "1"))
    worker_index = int(os.getenv("KV_LOCUST_WORKER_INDEX", "0"))
    streams = [Workload(plan, stride=workers, offset=worker_index) for _ in range(2)]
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
    is_mixed = plan.get("readPct", 100) < 100
    if is_mixed:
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

    class ShortLinkUser(FastHttpUser):
        host = plan["instances"][0]
        default_headers = {"Host": common_host}
        network_timeout = connection_timeout = 5.0
        concurrency = 1
        insecure = False

        def on_start(self):
            # Each user issues one request at a time. Keep one pool per origin.
            self.sessions = (self.client, FastHttpSession(
                base_url=plan["instances"][1], request_event=self.environment.events.request,
                user=self, headers=self.default_headers, concurrency=self.concurrency,
                connection_timeout=self.connection_timeout, network_timeout=self.network_timeout,
                max_retries=self.max_retries, insecure=self.insecure))
            sleep(max(0, (warmup - now_ms()) / 1000))

        def on_stop(self):
            for session in self.sessions:
                session.client.close()

        @task
        def request_link(self):
            stamp = now_ms()
            if stamp >= end:
                raise StopUser()
            formal = stamp >= start
            index = (counters[formal] + worker_index) % 2
            counters[formal] += 1
            instance = "AB"[index]
            short, op = streams[formal].next((stamp - start) / 1000)
            if op == "write":
                mutate(short, instance, stamp, formal)
                return
            expected = prefix + short
            if is_mixed:
                version = versions.get(short)
                writing = short in locks and locks[short].locked()
                expected = targets.get(short, expected)
            begin = time.perf_counter_ns()
            with self.sessions[index].get("/" + short, allow_redirects=False, catch_response=True,
                                          name="/<shortlink>") as response:
                elapsed = (time.perf_counter_ns() - begin) / 1e6
                if is_mixed and (writing or versions.get(short) != version or
                                 (short in locks and locks[short].locked())):
                    if formal:
                        mixed.writerow([stamp, instance, KEY + short, "uncertain", ""])
                    return
                status = response.status_code or 0
                if status == 302 and response.request_meta["exception"] is not None:
                    # A body read can time out after the redirect headers arrived.
                    status = 0
                location_ok = response.headers is not None and response.headers.get("Location") == expected
                error = _redirect_error(status, location_ok)
                if error:
                    response.failure(error)
                else:
                    response.success()
                if formal:
                    raw.writerow([stamp, instance, KEY + short, status, int(location_ok),
                                  f"{elapsed:.6f}", int(error is None)])
