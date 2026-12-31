"""Compute per-run statistics directly from the formal samples."""
import csv
import hashlib
import json
import math
from statistics import fmean, pstdev

from .workload import KEY, swap_addresses

REQUESTS = "startMs,instanceId,key,status,locationOk,elapsedMs,ok"
SPECIAL = {
    "offline": ("events.csv", "tMs,key,truth,level,event,rate"),
    "consistency": ("reads.csv", "eventId,committedAt,startMs,endMs,instanceId,version,status,classification"),
    "kv": ("operations.csv", "seq,startMs,key,elapsedMs,ok,error"),
}
IDENTITY = ("runId", "experiment", "group", "repeat")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def rows(path, columns, *, exact=False):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        needed = columns.split(",")
        if not set(needed).issubset(reader.fieldnames or ()) or (exact and reader.fieldnames != needed):
            raise ValueError(f"{path.name}: invalid header")
        count = 0
        for row in reader:
            if None in row or any(row[k] is None for k in needed):
                raise ValueError(f"{path.name}: truncated row")
            count += 1
            yield row
        if not count:
            raise ValueError(f"{path.name}: no samples")


def check_identity(data, expected):
    if any(data[k] != expected[k] for k in IDENTITY):
        raise ValueError("run identity mismatch")


def validate_special(plan, folder):
    report = read_json(folder / "summary.json")
    check_identity(report, plan)
    if report["status"] != "passed" or not isinstance(report["metrics"], dict) or not report["metrics"]:
        raise ValueError("subprocess did not return passed metrics")
    name, columns = SPECIAL[plan["layer"]]
    count = 0
    sequence = hashlib.sha256()
    next_seq, pending = 1, {}
    timings = []
    for row in rows(folder / name, columns):
        if "runId" in row and row["runId"] != plan["runId"]:
            raise ValueError("CSV runId mismatch")
        if plan["layer"] == "offline":
            int(row["tMs"])
            if not row["key"]:
                raise ValueError("missing trace key")
        elif plan["layer"] == "consistency":
            if not row["eventId"] or not row["classification"] or int(row["endMs"]) < int(row["startMs"]):
                raise ValueError("invalid read sample")
        else:
            elapsed = float(row["elapsedMs"])
            seq = int(row["seq"])
            if (seq < next_seq or seq in pending or int(row["ok"]) != 1 or row["error"] or
                    not math.isfinite(elapsed) or elapsed < 0):
                raise ValueError("invalid KV operation")
            # Cluster workers finish out of order. bench.js hashes keys at dispatch.
            pending[seq] = row["key"]
            while next_seq in pending:
                sequence.update((pending.pop(next_seq) + "\n").encode())
                next_seq += 1
            timings.append(elapsed)
        count += 1
    metrics = report["metrics"]
    if "samples" in metrics and count != metrics["samples"]:
        raise ValueError("subprocess sample count mismatch")
    if plan["layer"] == "kv":
        if (pending or count != metrics["ops"] or not math.isclose(count / plan["durationSec"], metrics["qps"])
                or not math.isclose(percentile99(timings), metrics["p99Ms"], abs_tol=1e-6)
                or sequence.hexdigest() != metrics.get("sequenceSha256", sequence.hexdigest())):
            raise ValueError("KV samples disagree with summary")
    report["metrics"]["samples"] = count
    if "unrecovered" in report:
        report["metrics"]["unrecovered"] = report["unrecovered"]
    report.setdefault("limitations", [])
    return report


def percentile99(latencies):
    return sorted(latencies)[math.ceil(0.99 * len(latencies)) - 1] if latencies else None


def ratio(num, denom):
    return num / denom if denom else None


def cv(values):
    return ratio(pstdev(values), fmean(values)) if values else None


def recovery(shares, swap, stop):
    """shares[i] describes [i,i+1). Stop before the next swap."""
    baseline = shares[swap - 5:swap]
    if len(baseline) != 5 or None in baseline:
        return None
    ceiling = fmean(baseline) * 1.1
    for i in range(swap, min(stop, len(shares)) - 2):
        if all(v is not None and v <= ceiling for v in shares[i:i + 3]):
            return i - swap
    return None


def split_ratio(folder):
    original = copies = 0
    for side in "AB":
        for row in rows(folder / f"sources-{side}.csv", "key,original,copy"):
            if row["key"] == KEY + "k000001":
                original += int(row["original"])
                copies += int(row["copy"])
    return ratio(copies, original + copies)


def request_metrics(plan, folder, start):
    duration = plan["durationSec"]
    times, sides, seconds = [], set(), set()
    attempts = wrong = 0
    for row in rows(folder / "requests.csv", REQUESTS, exact=True):
        offset = int(row["startMs"]) - start
        if not 0 <= offset < duration * 1000 or row["instanceId"] not in ("A", "B"):
            raise ValueError("invalid formal sample")
        seconds.add(offset // 1000)
        sides.add(row["instanceId"])
        attempts += 1
        valid = row["status"] == "302" and row["locationOk"] == "1"
        wrong += row["status"] == "302" and not valid
        elapsed = float(row["elapsedMs"])
        if int(row["ok"]) != valid or not math.isfinite(elapsed) or elapsed < 0:
            raise ValueError("invalid redirect sample")
        if valid:
            times.append(elapsed)
    return dict(samples=attempts, successes=len(times), qps=len(times) / duration,
                p99Ms=percentile99(times), wrongLocation=wrong,
                errorRate=(attempts - len(times)) / attempts,
                coverage=len(seconds) == duration and len(sides) == 2)


def poll_metrics(plan, frames):
    if len(frames) != plan["durationSec"] + 1:
        raise ValueError("missing metrics samples")
    stats, issues = {}, []
    for i, frame in enumerate(frames):
        if frame["runId"] != plan["runId"] or frame["second"] != i:
            raise ValueError("wrong metrics identity or order")
        if (frame["formalStartMs"] != frames[0]["formalStartMs"] or
                abs(frame["at"] - frames[0]["formalStartMs"] - i * 1000) > 750):
            issues.append("metrics sampling gap")
    for side in "AB":
        series = [frame[side] for frame in frames]
        if any(s["instanceId"] != side for s in series):
            raise ValueError("wrong instance")
        if any(s["revision"] is None for s in series) or len({s["revision"] for s in series}) != 1:
            issues.append(f"{side} config changed")
        if (any(s["totals"]["since"] is None for s in series)
                or len({s["totals"]["since"] for s in series}) != 1):
            issues.append(f"{side} totals.since changed")
    if any(f["A"]["revision"] != f["B"]["revision"] for f in frames):
        issues.append("A/B revision mismatch")
    if issues:
        return stats, sorted(set(issues))
    for field in ("redisReads", "l1Hits", "l1Misses", "fallback", "sql", "original", "copy"):
        stats[field] = sum(frames[-1][s]["totals"][field] - frames[0][s]["totals"][field]
                           for s in "AB")
        if any(b[s]["totals"][field] < a[s]["totals"][field]
               for s in "AB" for a, b in zip(frames, frames[1:])):
            issues.append("counter decreased")
    stats["l1HitRate"] = ratio(stats["l1Hits"], stats["l1Hits"] + stats["l1Misses"])
    if plan["config"]["store"] == "cluster":
        samples = []
        for frame in frames[1:]:
            masters = {n["nodeId"]: n for n in frame["nodes"] or [] if n["role"] == "master"}
            if (len(masters) != 3 or any(not n["healthy"] or n["readQps"] is None or
                                        n["usedBytes"] is None for n in masters.values()) or
                    (samples and masters.keys() != samples[0].keys())):
                return stats, issues + ["incomplete master samples"]
            samples.append(masters)
        means = {key: fmean(m[key]["readQps"] for m in samples) for key in samples[0]}
        stats.update(masterReadQps=means, maxReadQps=max(means.values()), cv=cv(list(means.values())),
                     usedBytes=sum(n["usedBytes"] for n in samples[-1].values()))
        stats["busyShare"] = [ratio(max(n["readQps"] for n in m.values()),
                                    sum(n["readQps"] for n in m.values())) for m in samples]
        if stats["cv"] is None:
            issues.append("no master reads")
    return stats, issues


def timeline(plan, events, shares, start):
    swaps = []
    addresses = ["k000001", *swap_addresses(plan)]
    for j, (sec, stop) in enumerate([(20, 40), (40, 60)]):
        window = [e for e in events if sec <= (e["at"] - start) / 1000 < stop]
        old, new = KEY + addresses[j], KEY + addresses[j+1]

        def first(key, field, value):
            return min(((e["at"] - start) / 1000 for e in window if e["key"] == key
                        and e.get(field) == value), default=None)

        delay = recovery(shares, sec, stop)
        swaps.append(dict(swapSec=sec, key=new, detectSec=first(new, "event", "enter"),
                          createSec=first(new, "action", "create"), reclaimSec=first(old, "action", "remove"),
                          recoverySec=delay, recoveredAtSec=None if delay is None else sec + delay))
    return swaps


def http_report(plan, folder):
    frames = [json.loads(line) for line in (folder / "metrics.jsonl").read_text(encoding="utf-8").splitlines()]
    stats, issues = poll_metrics(plan, frames)
    start = frames[0]["formalStartMs"]
    stats.update(request_metrics(plan, folder, start))
    if not stats["coverage"]:
        issues.append("partial formal request window or missing instance")
    if any(f.get("revisionMismatch") for f in frames):
        issues.append("unexpected config revision")
    if sum(f.get("hostCpu", 0) >= 95 or f.get("locustCpu", 0) >= 95 for f in frames) >= 3:
        issues.append("possible load-generator saturation (>=95% CPU for 3 samples)")
    exp = plan["experiment"]
    notes = []
    if exp in ("E4", "E7"):
        events = []
        for side in "AB":
            path = folder / f"events-{side}.jsonl"
            for line in path.read_text(encoding="utf-8").splitlines():
                event = json.loads(line)
                if not event["key"] or not isinstance(event["at"], int):
                    raise ValueError("invalid event")
                events.append(event)
        if exp == "E4":
            stats["splitRatio"] = split_ratio(folder)
            stats["actualCopies"] = max((len(r["copies"]) for f in frames for r in f["A"]["routes"]
                                         if r["key"] == KEY + "k000001"), default=0)
            if stats["splitRatio"] is None:
                issues.append("no successful cluster reads for rank 1")
        elif "busyShare" in stats:
            stats["timeline"] = timeline(plan, events, stats["busyShare"], start)
            for swap in stats["timeline"]:
                for name in ("detectSec", "createSec", "reclaimSec", "recoverySec"):
                    if swap[name] is None:
                        notes.append(f"{swap['key']} {name} not observed before next boundary")
    if exp == "E5" and stats.get("l1HitRate") is None:
        notes.append("no L1 lookups")
    if plan.get("readPct", 100) < 100:
        samples = folder / "mixed.csv"
        with samples.open(encoding="utf-8") as log:
            writes = errors = uncertain = 0
            for sample in csv.DictReader(log):
                if sample["operation"] == "write":
                    writes += 1
                    errors += sample["ok"] != "1"
                else:
                    uncertain += 1
        stats.update(writes=writes, failedWrites=errors, uncertainReads=uncertain)
        if errors:
            issues.append("failed synthetic writes")
    if stats["errorRate"]:
        issues.append("failed formal redirects")
    status = "failed" if stats["errorRate"] else "incomplete" if issues else "passed"
    return dict({k: plan[k] for k in IDENTITY}, status=status, metrics=stats, limitations=issues + notes)
