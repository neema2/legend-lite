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
--incompatible optional, one test a line: the lanes' tests Bazel finds incompatible with the map's platform
         (repack.sh asks it: `bazel cquery --platforms`), which no job of the map holds.

What it decides:
- A test Bazel would skip on the map's platform (target_compatible_with) is in no job of the map (CI where Bazel judges,
  PR 3, 2026-12-10): a shard whose every test Bazel skips leaves it no test to run, and Bazel exits 4. The map lists
  them ("incompatible"), and //tools/ci:shards_test holds every lane test in exactly one job or in that list.
- Lanes whose job does more than `bazel test` stay whole jobs of their own (WHOLE_LANES: the warehouse builds its
  native images first and keeps the wheel it built); the product build is the workflow's own job.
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
# lane -> noc: a lane kept as one job (the warehouse: its native images built first, its wheel kept beside its tests;
# its launch check, here until 2026-12-10, is //warehouse:launch_test now). Its tests packed into the late shards
# instead measured 9.5 min against 9.7, within a run's noise, for two more jobs at the peak: the user, 2026-12-08,
# "revert the warehouse split"
WHOLE_LANES = {"warehouse": False}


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


def pack(targets, times, n, parallel=PARALLEL, cpus=None, shards=None, needs=None, ready=None):
    """Longest first, each target onto the shard where it ends soonest. A late shard starts when the slowest build job
    its tests read is ready (`needs`, `ready`: knob 1, 2026-12-08), so a test that reads a slow job goes where that job
    is waited for already, rather than holding a fast shard back."""
    cpus = cpus or {}
    shards = shards or {}
    needs = needs or {}
    ready = ready or {}
    bins = [{"targets": [], "sum": 0.0, "max": 0.0, "start": 0.0} for _ in range(n)]

    def wall(b):
        return b["start"] + max(b["max"], b["sum"] / parallel)

    for t in sorted(targets, key=lambda t: (-times.get(t, UNMEASURED_S), t)):
        s = times.get(t, UNMEASURED_S)
        w = s * cpus.get(t, 1) * shards.get(t, 1)
        start = max([ready.get(k, 0.0) for k in needs.get(t, ())] + [0.0])

        def after(b):
            return max(b["start"], start) + max(b["max"], s, (b["sum"] + w) / parallel)

        # on a tie, the shard whose tests a later start would delay least (an empty shard delays none)
        b = min(bins, key=lambda b: (after(b), (max(b["start"], start) - b["start"]) * len(b["targets"])))
        b["targets"].append(t)
        b["start"] = max(b["start"], start)
        b["sum"] += w
        b["max"] = max(b["max"], s)
    return [(sorted(b["targets"]), wall(b)) for b in bins if b["targets"]]


def build(lanes, times, count, cpus=None, split=None, late=None, count_late=0, needs=None, ready=None,
          parallel=PARALLEL, parallel_c=PARALLEL_C, c_lanes=None, key_prefix="shard", incompatible=None):
    """`count` early shards and `count_late` late ones: a LATE test reads a piece of the build stage (`late`, from
    tools/ci/builds.json by repack.sh) and its shard starts after the stage; every other test's shard starts with it.
    An `incompatible` test (Bazel's answer for the map's platform) is in no job."""
    late = late or set()
    needs = needs or {}
    incompatible = set(incompatible or ())
    c_lanes = C_LANES if c_lanes is None else set(c_lanes)
    jobs, pools = [], {(stage, noc): [] for stage in ("early", "late") for noc in (True, False)}
    member = {}
    for lane, targets in lanes.items():
        for t in targets:
            member.setdefault(t, set()).add(lane)
    for t in sorted(member):
        if t in incompatible:
            continue  # Bazel would skip it on this map's platform: no job holds it
        if member[t] & set(WHOLE_LANES):
            continue  # a whole lane's job runs it
        # in any lane that reaches a native image: the C pool
        pools[("late" if t in late else "early", not (member[t] & c_lanes))].append(t)
    for lane, noc in sorted(WHOLE_LANES.items()):
        # a whole lane's job runs its suite, which skips its incompatible tests itself; a lane with none left has no job
        runs = [t for t in lanes.get(lane, ()) if t not in incompatible]
        if runs:
            # a whole lane waits for the build jobs its tests read (knob 1, 2026-12-08)
            waits = sorted({k for t in runs for k in needs.get(t, ())})
            jobs.append({"key": lane, "noc": noc, "targets": ["//gates:" + lane], "est_s": None, "waits_for": waits})
    # a pool's load is its measured time over its parallelism: the C pool's shards run fewer tests at once
    weight = lambda t: times.get(t, UNMEASURED_S) * (cpus or {}).get(t, 1) * (split or {}).get(t, 1)
    shards = []
    for stage, n_stage in (("early", count), ("late", count_late)):
        p = {noc: pools[(stage, noc)] for noc in (True, False)}
        if not any(p.values()):
            continue
        if n_stage < 1:
            raise ValueError("%s tests and no %s shard (--count%s)" % (stage, stage, "-late" if stage == "late" else ""))
        load = {k: sum(weight(t) for t in v) / (parallel if k else parallel_c) for k, v in p.items()}
        total = sum(load.values()) or 1.0
        n_c = max(1, round(n_stage * load[False] / total)) if p[False] else 0
        n_noc = max(1, n_stage - n_c) if p[True] else 0
        for noc, n in ((True, n_noc), (False, n_c)):
            for targets, est in pack(p[noc], times, n, parallel if noc else parallel_c, cpus, split,
                                     needs if stage == "late" else None, ready if stage == "late" else None):
                shards.append({"stage": stage, "noc": noc, "targets": targets, "est_s": round(est)})
    shards.sort(key=lambda s: (s["stage"] != "early", -s["est_s"]))
    for i, s in enumerate(shards, 1):
        s["key"] = "%s-%02d" % (key_prefix, i)
        # THE LANES IT HOLDS, for its job's name (the user, 2026-12-07: sane names for developers): each lane and how
        # many of its tests, most first
        held = {}
        for t in s["targets"]:
            for lane in sorted(member[t]):
                held[lane] = held.get(lane, 0) + 1
        s["lanes"] = dict(sorted(held.items(), key=lambda kv: (-kv[1], kv[0])))
        s["title"] = "%s: %s" % (s["key"], ", ".join("%s %d" % kv for kv in s["lanes"].items()))
        # WHAT A LATE SHARD WAITS FOR (knob 1, 2026-12-08): the build stage's jobs its tests read, not the whole stage --
        # the stage's last job (PCT's edge contracts) is read by one shard, and every late shard waited on it
        s["waits_for"] = sorted({k for t in s["targets"] for k in needs.get(t, ())}) if s["stage"] == "late" else []
    unmeasured = sorted(t for v in pools.values() for t in v if t not in times)
    return {
        "generated_by": "tools/ci/shards.py",
        "count": count,
        "count_late": count_late,
        "parallel": parallel,
        "parallel_c": parallel_c,
        # the lanes whose shards keep the C toolchain (the PR map's checks, datacube, ui; the night's extra map its own)
        "c_lanes": sorted(c_lanes),
        "shards": [{k: s[k] for k in ("key", "title", "stage", "noc", "est_s", "waits_for", "lanes", "targets")} for s in shards],
        "whole_lanes": jobs,
        # the lanes' tests Bazel finds incompatible with the map's platform, in no job (CI where Bazel judges, PR 3)
        "incompatible": sorted(t for t in member if t in incompatible),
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
    ap.add_argument("--late", default="", help="the late tests, one a line (repack.sh: rdeps of tools/ci/builds.json)")
    ap.add_argument("--count-late", type=int, default=0)
    ap.add_argument("--needs", default="", help="`test<TAB>job,job`: the build stage's jobs a test reads (repack.sh)")
    ap.add_argument("--builds", default="", help="tools/ci/builds.json: each build job's ready_s")
    # A PLATFORM'S OWN MAP (the nightly redesign, 2026-12-08): the tests its runner runs at once (macOS's 7 GB: one)
    ap.add_argument("--parallel", type=float, default=PARALLEL)
    ap.add_argument("--parallel-c", type=float, default=PARALLEL_C)
    # THE NIGHT'S EXTRA MAP (the nightly redesign, 2026-12-08, §9.5): its lanes that need the C toolchain (comma-separated;
    # the default is the PR lanes' checks, datacube, ui), and its keys' prefix (`extra`: a key unique in the night)
    ap.add_argument("--c-lanes", default=None)
    ap.add_argument("--key-prefix", default="shard")
    # THE TESTS BAZEL SKIPS ON THE MAP'S PLATFORM (CI where Bazel judges, PR 3, 2026-12-10): repack.sh's cquery, one a line
    ap.add_argument("--incompatible", default="")
    a = ap.parse_args(argv)
    late = set(open(a.late, encoding="utf-8").read().split()) if a.late else set()
    incompatible = set(open(a.incompatible, encoding="utf-8").read().split()) if a.incompatible else set()
    needs = {}
    if a.needs:
        for line in open(a.needs, encoding="utf-8"):
            if line.strip():
                t, ks = line.rstrip("\n").split("\t")
                needs[t] = [k for k in ks.split(",") if k]
    ready = {}
    if a.builds:
        b = json.load(open(a.builds, encoding="utf-8"))
        ready = {g["key"]: float(g.get("ready_s", 0)) for g in b["builds"]}
        ready["product"] = float(b.get("product_ready_s", 0))
    json.dump(build(read_lanes(a.lanes), read_times(a.times), a.count, read_cpus(a.cpus), read_cpus(a.shards), late,
                    a.count_late, needs, ready, a.parallel, a.parallel_c,
                    None if a.c_lanes is None else [l for l in a.c_lanes.split(",") if l], a.key_prefix, incompatible),
              sys.stdout, indent=1, sort_keys=False)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main(sys.argv[1:])
