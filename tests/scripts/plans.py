"""Expand the v1.1 minimum matrix without probing any services."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULTS = json.loads((ROOT / "code/contracts/defaults.json").read_text(encoding="utf-8"))
EXP = DEFAULTS["experiment"]
EXPERIMENTS = [f"E{i}" for i in range(1, 9)]
SLIDING = dict(detector="sliding")
ADAPTIVE = dict(**SLIDING, replicas="adaptive")
FIXED = dict(replicas="fixed", fixedKeys=EXP["e4"]["fixedKeys"], fixedCount=2)
MATRIX = {
    "smoke": [{}],
    "E1": [dict(store=s) for s in ("sql", "single", "cluster")],
    "E2": [{}, {}],
    "E3": [dict(detector=d) for d in ("fixed", "sliding", "cms")],
    "E4": [{}, dict(FIXED, fixedCount=1), FIXED, ADAPTIVE,
           dict(FIXED, route="random"), dict(FIXED, route="latency")],
    "E5": [dict(SLIDING, cache=c) for c in ("off", "lru", "lfu", "hot")],
    "E6": [dict(cache="lru", invalidation=i) for i in ("ttl", "pubsub", "hybrid")],
    "E7": [ADAPTIVE],
    "E8": [{}, SLIDING, ADAPTIVE, dict(SLIDING, cache="lru"), dict(ADAPTIVE, cache="lru")],
}
DEPENDENCIES = {
    "http": "bench.js + A/B + Locust",
    "kv": "Compose app-a + cluster/bench.js",
    "offline": "Node hot-detector/e3.js",
    "consistency": "bench.js + A/B + local-cache/e6.js",
}


def variants(experiment, e1_layer):
    for i, overrides in enumerate(MATRIX[experiment]):
        group = chr(65 + i)
        config = dict(DEFAULTS["config"], **overrides)
        if experiment == "E3":
            yield group, config, dict(layer="offline", algorithm=config["detector"],
                                      warmupSec=0, durationSec=120, traffic="trace")
        elif experiment == "E6":
            for loss in EXP["e6"]["loss"]:
                yield group, config, dict(layer="consistency", loss=loss, warmupSec=0,
                                          durationSec=10, pollMs=50, observationMs=10000)
        elif experiment == "smoke":
            yield group, config, dict(layer="http", **EXP["smoke"], warmupSec=2)
        elif experiment == "E7":
            yield group, config, dict(layer="http", traffic="hot-swap",
                                      swapAddresses=EXP["e7"]["addresses"], swapSec=[20, 40])
        elif experiment == "E2" and group == "A":
            yield group, config, dict(layer="http", traffic="uniform")
        elif experiment != "E1" or e1_layer != "kv":
            yield group, config, dict(layer="http")
    if experiment == "E1" and e1_layer != "http":
        for group, store in [("B", "single"), ("C", "cluster")]:
            yield group, dict(DEFAULTS["config"], store=store), dict(layer="kv")


def expand(args, batch):
    experiments = EXPERIMENTS if args.experiment == "all" else [args.experiment]
    fields = ("datasetSize", "users", "readPct", "traffic", "alpha", "warmupSec",
              "durationSec", "instances", "targetPrefix")
    base = {k: EXP[k] for k in fields}
    for exp in experiments:
        options = list(variants(exp, args.e1_layer))
        for repeat in range(1, 2 if exp == "smoke" else 4):
            if args.repeat and args.repeat != repeat:
                continue
            shift = (repeat - 1) % len(options)
            for group, config, extra in options[shift:] + options[:shift]:
                if args.group and group != args.group:
                    continue
                plan = dict(base, **extra)
                suffix = plan.get("loss", plan["layer"])
                run_id = f"{batch}-{exp}-{group}-{suffix}-r{repeat}"
                plan.update(runId=run_id, experiment=exp, group=group, config=config,
                            mode=args.mode, seed=args.seed + repeat - 1, repeat=repeat)
                if exp == "E3":
                    plan["tracePath"] = f"results/{run_id}/trace.csv"
                if exp == "E7":
                    if args.swap_addresses:
                        plan["swapAddresses"] = args.swap_addresses
                    plan["slotCheck"] = "Compose app-a / getSlotOwner"
                yield plan


def expected_seconds(plans):
    return sum(p["warmupSec"] + p["durationSec"] for p in plans if p["layer"] != "offline")
