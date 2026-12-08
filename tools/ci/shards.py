"""THE PR SHARD MAP (the CI clean sheet, 2026-12-07, phase 1; docs/records/ci-clean-sheet-2026-12-07/PLAN.md section 14).

Packs every test target of the PR lanes into N shards by MEASURED time, and writes tools/ci/shards.json, which
gate.yml's plan job reads. Generated, never edited by hand; //tools/ci:shards_test holds the committed map against the
lanes' tests (every one in exactly one job).

    python3 tools/ci/shards.py --lanes lanes.tsv --times times.tsv --count 12 > tools/ci/shards.json

--lanes  `lane<TAB>target` for every lane of //gates:lanes (tools/ci/lanes_tsv.sh writes it from `bazel query`).
--times  `target<TAB>seconds`, or the evidence TSV (columns target and best_estimate_s): a run's per-target test time,
         by wall time (tools/ci/run_times.py <run id>).
--count  the number of test shards (the one setting that follows the organization's concurrency).
--cpus   optional `target<TAB>N` for the tests tagged `cpu:N` (repack.sh writes it from `bazel query`): such a test
         holds N of the runner's cores while it runs, so its time counts N times toward its shard's load.
--shards optional `target<TAB>N` for the tests with a shard_count (repack.sh writes it): a target's time is its
         slowest shard's (Bazel's summary gives that), and its N shards all run in its job.

What it decides:
- Lanes whose job does more than `bazel test` stay whole jobs of their own (WHOLE_LANES: the warehouse builds two
  native images first and runs its server once); the product build is the workflow's own job.
- A target in a lane that reaches a native image (C_LANES) needs the C toolchain at analysis; such targets are packed
  into their own shards, which run without --config=no-c. Every other shard runs with it (217 s -> 13 s of analysis).
- The shard count is split between the two pools by their time, at least one shard each; inside a pool, longest first
  onto the shard whose estimated wall is least, a shard's wall being max(its longest target, its sum / PARALLEL).
- A target with no measured time is given UNMEASURED_S, and listed in the map's "unmeasured" so the next repack has it.
"""

import argparse
import csv
import json
import sys

# tests a 4-vCPU runner runs at once, measured by wall time (run 47978610275, 2026-12-08: the JVM shards ran their
# tests' wall time 3.3-3.9 times over, the browser shards' 1.8-3.3; tools/ci/run_times.py gives the wall times)
PARALLEL = 3.5
# the C pool's (checks, datacube, ui): their browser and JS tests run fewer at once (2.5; it was 1.5 on in-JVM times,
# 2026-12-07, which read a browser test as 0 s)
PARALLEL_C = 2.5
UNMEASURED_S = 30.0
# the least a test costs a job (2026-12-08): by wall time the 247 tests whose test.xml carries no time took 0.7 s each
# (run 47978610275; 5 s until their wall times were measured)
FLOOR_S = 1.0
C_LANES = {"checks", "datacube", "ui"}
WHOLE_LANES = {"warehouse": False}  # lane -> noc


def read_lanes(path):
    lanes = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            lane, target = line.split("\t")
            lanes.setdefault(lane, []).append(target)
    return lanes


def read_times(path):
    times = {}
    with open(path, encoding="utf-8") as f:
        rows = list(csv.reader(f, delimiter="\t"))
    header = rows[0]
    if "target" in header:
        ti, si = header.index("target"), header.index("best_estimate_s" if "best_estimate_s" in header else "seconds")
        body = rows[1:]
    else:
        ti, si, body = 0, 1, rows
    for r in body:
        if len(r) > max(ti, si) and r[si]:
            times[r[ti]] = max(times.get(r[ti], FLOOR_S), float(r[si]))
    return times


def read_cpus(path):
    cpus = {}
    if path:
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    target, n = line.split("\t")
                    cpus[target] = int(n)
    return cpus


def pack(targets, times, n, parallel=PARALLEL, cpus=None, shards=None):
    cpus = cpus or {}
    shards = shards or {}
    bins = [{"targets": [], "sum": 0.0, "max": 0.0} for _ in range(n)]

    def wall(b):
        return max(b["max"], b["sum"] / parallel)

    for t in sorted(targets, key=lambda t: (-times.get(t, UNMEASURED_S), t)):
        s = times.get(t, UNMEASURED_S)
        b = min(bins, key=wall)
        b["targets"].append(t)
        b["sum"] += s * cpus.get(t, 1) * shards.get(t, 1)
        b["max"] = max(b["max"], s)
    return [(sorted(b["targets"]), wall(b)) for b in bins if b["targets"]]


def build(lanes, times, count, cpus=None, split=None):
    jobs, pools = [], {True: [], False: []}
    member = {}
    for lane, targets in lanes.items():
        for t in targets:
            member.setdefault(t, set()).add(lane)
    for t in sorted(member):
        if member[t] & set(WHOLE_LANES):
            continue  # a whole lane's job runs it
        pools[not (member[t] & C_LANES)].append(t)  # in any lane that reaches a native image: the C pool
    for lane, noc in sorted(WHOLE_LANES.items()):
        if lane in lanes:
            jobs.append({"key": lane, "noc": noc, "targets": ["//gates:" + lane], "est_s": None})
    # a pool's load is its measured time over its parallelism: the C pool's shards run fewer tests at once
    weight = lambda t: times.get(t, UNMEASURED_S) * (cpus or {}).get(t, 1) * (split or {}).get(t, 1)
    load = {k: sum(weight(t) for t in v) / (PARALLEL if k else PARALLEL_C) for k, v in pools.items()}
    total = sum(load.values()) or 1.0
    n_c = max(1, round(count * load[False] / total)) if pools[False] else 0
    n_noc = max(1, count - n_c) if pools[True] else 0
    shards = []
    for noc, n in ((True, n_noc), (False, n_c)):
        for targets, est in pack(pools[noc], times, n, PARALLEL if noc else PARALLEL_C, cpus, split):
            shards.append({"noc": noc, "targets": targets, "est_s": round(est)})
    shards.sort(key=lambda s: -s["est_s"])
    for i, s in enumerate(shards, 1):
        s["key"] = "shard-%02d" % i
        # THE LANES IT HOLDS, for its job's name (the user, 2026-12-07: sane names for developers): each lane and how
        # many of its tests, most first
        held = {}
        for t in s["targets"]:
            for lane in sorted(member[t]):
                held[lane] = held.get(lane, 0) + 1
        s["lanes"] = dict(sorted(held.items(), key=lambda kv: (-kv[1], kv[0])))
        s["title"] = "%s: %s" % (s["key"], ", ".join("%s %d" % kv for kv in s["lanes"].items()))
    unmeasured = sorted(t for v in pools.values() for t in v if t not in times)
    return {
        "generated_by": "tools/ci/shards.py",
        "count": count,
        "parallel": PARALLEL,
        "parallel_c": PARALLEL_C,
        "shards": [{k: s[k] for k in ("key", "title", "noc", "est_s", "lanes", "targets")} for s in shards],
        "whole_lanes": jobs,
        # every lane's tests, for a failure's lane in the job summary (tools/ci/failures-by-lane.py)
        "lanes": {lane: sorted(targets) for lane, targets in sorted(lanes.items())},
        "unmeasured": unmeasured,
    }


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("--lanes", required=True)
    ap.add_argument("--times", required=True)
    ap.add_argument("--count", type=int, required=True)
    ap.add_argument("--cpus", default="")
    ap.add_argument("--shards", default="")
    a = ap.parse_args(argv)
    json.dump(build(read_lanes(a.lanes), read_times(a.times), a.count, read_cpus(a.cpus), read_cpus(a.shards)),
              sys.stdout, indent=1, sort_keys=False)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main(sys.argv[1:])
