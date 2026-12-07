"""PR wall-clock model for the Linux PR workflow (the CI clean sheet, 2026-12-07, round 3).

Inputs: per-target Linux test times (test_times_run47784509679_linux.tsv). Assumptions, each named:
P = 3 tests at once per 4-vCPU runner (core measured 3.56; memory-bound lanes lower);
O = per-job overhead (pre-Bazel ~45 s + analysis: ~60 s with --config=no-c measured on CI, ~200+ s with the C toolchain);
plan job 60 s; product build 330 s (608 s today less the bazel10 analysis of //..., moved nightly) or 200 s;
arm64 shards estimated; a target over the cap is split into ceil(t/cap) pieces at +10% each (step 4).
Shards packed longest-first; jobs list-scheduled longest-first onto C slots. Runner pickup latency not modelled.
Run: python3 parallelism_model.py
"""
import csv, heapq, math, os

HERE = os.path.dirname(os.path.abspath(__file__))
T = [float(r["best_estimate_s"] or 0) for r in csv.DictReader(open(os.path.join(HERE, "test_times_run47784509679_linux.tsv")), delimiter="\t")]
P = 3.0

def split(ts, cap):
    out = []
    for t in ts:
        k = max(1, math.ceil(t / cap)) if cap else 1
        out += [t / k * 1.1 if k > 1 else t] * k
    return out

def shards(ts, n):
    b = [[0, 0.0, 0.0] for _ in range(n)]
    for t in sorted(ts, reverse=True):
        i = min(range(n), key=lambda j: b[j][0])
        b[i][1] += t; b[i][2] = max(b[i][2], t); b[i][0] = max(b[i][2], b[i][1] / P)
    return [x[0] for x in b]

def wall(jobs, c):
    s = [0.0] * c; heapq.heapify(s); end = 0
    for d in sorted(jobs, reverse=True):
        t = heapq.heappop(s); heapq.heappush(s, t + d); end = max(end, t + d)
    return end

if __name__ == "__main__":
    for o, cap, prod, arm, label in (
        (300, None, 330, [420] * 3, "today's overhead (C toolchain), no pole split, arm x3"),
        (120, None, 330, [420] * 3, "no-C overhead, no pole split, arm x3"),
        (120, 180, 330, [210] * 6, "no-C overhead, poles split <=3 min, arm x6"),
        (120, 180, 200, [210] * 6, "same, product build 3.3 min"),
    ):
        ts = split(T, cap)
        print(label)
        for n in (8, 12, 16, 20, 24, 30):
            jobs = [s + o for s in shards(ts, n)] + [prod + o] + [a + o for a in arm] + [40]
            cells = "  ".join("C=%d %5.1f" % (c, (60 + wall(jobs, c)) / 60) for c in (8, 20, 60, 500))
            print("  N=%2d  %s   runner-min %d" % (n, cells, sum(jobs) / 60))
