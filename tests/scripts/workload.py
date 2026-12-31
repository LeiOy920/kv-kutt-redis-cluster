"""The same logical-key stream as code/kv-opt/cluster/bench.js."""
import hashlib
import math
from bisect import bisect_right
from itertools import accumulate

PREFIX = "https://example.org/v1/"
KEY = "link:default:"
GENERATOR = "mulberry32-inverse-cdf-v1"
MASK = 0xFFFFFFFF


def mulberry32(seed):
    state = seed & MASK
    while True:
        state = (state + 0x6D2B79F5) & MASK
        t = ((state ^ (state >> 15)) * (state | 1)) & MASK
        t ^= (t + ((t ^ (t >> 7)) * (t | 61))) & MASK
        yield (t ^ (t >> 14)) / 2**32


def address(rank):
    if not 1 <= rank <= 999999:
        raise ValueError("synthetic rank out of range")
    return f"k{rank:06d}"


def swap_addresses(plan):
    values = plan.get("swapAddresses", ["k005001", "k009001"])
    if len(values) != 2 or len(set(["k000001", *values])) != 3:
        raise ValueError("E7 needs three distinct keys")
    for value in values:
        rank = int(value[1:])
        if value != address(rank) or rank > plan["datasetSize"]:
            raise ValueError("invalid E7 key")
    return values


class Workload:
    def __init__(self, plan, *, stride=1, offset=0):
        if not (isinstance(stride, int) and isinstance(offset, int) and 0 <= offset < stride):
            raise ValueError("expected integer stride >= 1 and 0 <= offset < stride")
        self.size = plan["datasetSize"]
        address(self.size)
        self.traffic = plan.get("traffic", "zipf")
        self.pct = plan.get("readPct", 100)
        self.rng = mulberry32(plan["seed"])
        self.skips = range(stride - 1)
        for _ in range(offset):
            next(self.rng)
        self.choices = mulberry32(plan["seed"] ^ 0xBA5E)
        alpha = plan.get("alpha", 1.2)
        if (self.traffic not in ("zipf", "uniform", "hot-swap") or
                not 0 <= self.pct <= 100 or not math.isfinite(alpha) or alpha <= 0):
            raise ValueError("invalid workload")
        if self.traffic != "uniform":
            self.cdf = list(accumulate(r ** -alpha for r in range(1, self.size + 1)))
        if self.traffic == "hot-swap":
            a, b = (int(s[1:]) for s in swap_addresses(plan))
            self.swaps = ({}, {1: a, a: 1}, {1: b, a: 1, b: a})

    def at_rank(self, rank, elapsed_sec=0):
        if self.traffic == "hot-swap":
            phase = (elapsed_sec >= 20) + (elapsed_sec >= 40)
            rank = self.swaps[phase].get(rank, rank)
        return address(rank)

    def next(self, elapsed_sec=0):
        u = next(self.rng)
        for _ in self.skips:
            next(self.rng)
        if self.traffic == "uniform":
            rank = 1 + int(u * self.size)
        else:
            rank = 1 + bisect_right(self.cdf, u * self.cdf[-1])
        read = self.pct == 100 or next(self.choices) * 100 < self.pct
        return self.at_rank(rank, elapsed_sec), "read" if read else "write"


def sequence_digest(plan, count):
    """Reference prefix at t=0. Swap times and observed timestamps live in the plan/CSV."""
    stream, digest = Workload(plan), hashlib.sha256()
    for _ in range(count):
        short, op = stream.next()
        tag = "" if stream.pct == 100 else op + " "
        digest.update(f"{tag}{KEY}{short}\n".encode())
    return dict(generator=GENERATOR, seed=plan["seed"], sha256=digest.hexdigest())
