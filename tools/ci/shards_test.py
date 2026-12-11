"""The PR shard map against the lanes as Bazel sees them (tools/ci/BUILD.bazel says why; the CI clean sheet, 2026-12-07,
phase 1). Every lane test in exactly one job; no job's test outside the lanes; a shard that runs with --config=no-c holds
no test of a lane that reaches a native image; every lane of //gates:lanes is read here. Each platform's own map is held
to its platform's suite the same way (tools/ci/platform_suites.bzl; CI where Bazel judges, PR 5, 2026-12-11). Fix:
tools/ci/repack.sh."""

import glob
import json
import os
import sys
import unittest

import shards

HERE = os.path.dirname(os.path.abspath(__file__))
ARGS = sys.argv[1:]
sys.argv[1:] = []


def lines(path):
    with open(path, encoding="utf-8") as f:
        return {l.strip() for l in f if l.strip()}


# THE SUITE EACH CI PLATFORM RUNS (tools/ci/platform_suites.bzl, as tools/ci/BUILD.bazel passes it): platform -> (the
# suite, the file of its tests as Bazel sees them now)
SUITES = {k[len("suite:"):]: tuple(v.split("=", 1))
          for k, v in (a.split("=", 1) for a in ARGS if a.startswith("suite:"))}


class ShardMap(unittest.TestCase):
    # the PR map, Linux x86-64's; each platform's own (tools/ci/shards-<platform>.json, the nightly redesign,
    # 2026-12-08) is held to the same rules, against its own platform's suite, by the subclasses made below
    MAP = "shards.json"
    PLATFORM = "linux"
    PREFIX = ""

    @classmethod
    def setUpClass(cls):
        # the PR lanes' arguments, or (NightlyMap) the night's extra lanes', which tools/ci/BUILD.bazel passes prefixed
        # `nightly-`
        prefix = cls.PREFIX
        args = [a[len(prefix):] for a in ARGS if a.startswith(prefix)] if prefix else [a for a in ARGS if not a.startswith("nightly-")]
        cls.lanes_total = lines(args[0])
        pairs = [a.split("=", 1) for a in args[1:]]
        cls.lanes = {k: lines(v) for k, v in pairs if ":" not in k}
        # tools/ci/stage.bzl, as BUILD.bazel passes it: each build job's lane tests that read its pieces, and its pieces
        cls.reads = {k[len("reads:"):]: lines(v) for k, v in pairs if k.startswith("reads:")}
        cls.pieces = {k[len("piece:"):]: v.split(",") for k, v in pairs if k.startswith("piece:")}
        # THE TESTS THE MAP HOLDS (CI where Bazel judges, PR 5, 2026-12-11): its platform's suite's lanes'; the night's
        # extra map, its own lanes
        if cls.PLATFORM:
            cls.suite, path = SUITES[cls.PLATFORM]
            cls.total = lines(path)
        else:
            cls.suite, cls.total = "the night's extra lanes", cls.lanes_total
        with open(os.path.join(HERE, cls.MAP), encoding="utf-8") as f:
            cls.map = json.load(f)

    def whole(self, w):
        """A whole lane's job's tests: its lane's suite's, or (a lane in parts, CI where Bazel judges, PR 6, 2026-12-11:
        shards.py's WHOLE_LANE_PARTS) the tests it names."""
        if len(w["targets"]) == 1 and w["targets"][0].startswith("//gates:"):
            return sorted(self.lanes[w["targets"][0].split(":", 1)[1]])
        return sorted(w["targets"])

    def jobs(self):
        out = [(s["key"], s["noc"], s["targets"]) for s in self.map["shards"]]
        for w in self.map["whole_lanes"]:
            out.append((w["key"], w["noc"], self.whole(w)))
        return out

    def test_a_whole_lanes_jobs_hold_its_tests_alone(self):
        # its jobs run gates-run.yml's steps for that lane (the warehouse's images, launch check, wheel): a part holds
        # only the lane's tests, and the lane's own job is among them
        for w in self.map["whole_lanes"]:
            lane = w.get("lane", w["key"])
            self.assertEqual([], sorted(set(self.whole(w)) - self.lanes[lane]), w["key"] + " runs tests outside " + lane)
        keys = {w["key"] for w in self.map["whole_lanes"]}
        self.assertEqual(set(), {w.get("lane", w["key"]) for w in self.map["whole_lanes"]} - keys,
                         "a whole lane in parts without the lane's own job")

    def test_every_lane_is_read_here(self):
        self.assertEqual(self.lanes_total, set().union(*self.lanes.values()),
                         "a lane of //gates:lanes is missing from tools/ci/BUILD.bazel's _LANES")

    def test_every_suite_test_in_exactly_one_job(self):
        # the map's platform's suite (tools/ci/platform_suites.bzl): Linux x86-64's map every lane test, the others'
        # //gates:lanes_every_platform's, and nothing else
        seen = {}
        for key, _, targets in self.jobs():
            for t in targets:
                seen.setdefault(t, []).append(key)
        missing = sorted(self.total - set(seen))
        twice = sorted(t for t, ks in seen.items() if len(ks) > 1)
        extra = sorted(set(seen) - self.total)
        fix = ("%s, against %s: run tools/ci/repack.sh (the PR map: no arguments, it packs from main's last green run)"
               % (self.MAP, self.suite))
        self.assertEqual([], missing, "tests in no shard of " + fix)
        self.assertEqual([], twice, "tests in two jobs of " + fix)
        self.assertEqual([], extra, "a job runs a test its platform's suite does not hold, in " + fix)

    def test_the_maps_lanes_are_its_suites_whole(self):
        # what gates-run.yml's lanes mode runs on the platform, a job a lane, `bazel test //gates:<lane>` (CI where
        # Bazel judges, PR 5, 2026-12-11): the suite's lanes, each whole -- a platform runs a lane or not, never part
        held = {lane: set(tests) for lane, tests in self.map["lanes"].items()}
        self.assertEqual(self.total, set().union(*held.values()), self.MAP + " holds the lanes of " + self.suite +
                         " and nothing else: run tools/ci/repack.sh")
        for lane, tests in sorted(held.items()):
            self.assertEqual(sorted(self.lanes.get(lane, ())), sorted(tests),
                             "%s's lane %s, as Bazel sees it now: run tools/ci/repack.sh" % (self.MAP, lane))

    def test_every_shard_names_its_stage(self):
        # gate.yml's linux-early runs the early shards with the build stage, its linux the late ones after it
        self.assertEqual(set(), {s["stage"] for s in self.map["shards"]} - {"early", "late"})

    def test_the_map_names_its_shard_count(self):
        # repack.sh reads it back as the default count (until 2026-12-08 the map wrote a shard's lane counts here)
        self.assertIsInstance(self.map["count"], int)
        self.assertIsInstance(self.map["count_late"], int)
        # each stage's count, plus at most one shard more a stage when both kinds of runner have its tests
        self.assertGreaterEqual(self.map["count"] + self.map["count_late"] + 2, len(self.map["shards"]))

    def test_a_shard_waits_only_for_a_job_of_the_build_stage(self):
        # gates-run.yml's wait fails a shard whose waits_for names no job of the stage (tools/ci/stage_wait.py); a key
        # renamed in builds.json without a repack is caught here, before a run (the landing audit, 2026-12-08)
        with open(os.path.join(HERE, "builds.json"), encoding="utf-8") as f:
            keys = {"product"} | {b["key"] for b in json.load(f)["builds"]}
        for job in self.map["shards"] + self.map["whole_lanes"]:
            self.assertEqual([], sorted(set(job.get("waits_for") or []) - keys),
                             job["key"] + " waits for a job the build stage does not have: run tools/ci/repack.sh")

    def test_the_stage_bazel_reads_is_the_stage_the_workflow_builds(self):
        with open(os.path.join(HERE, "builds.json"), encoding="utf-8") as f:
            builds = json.load(f)
        written = {b["key"]: b["targets"] for b in builds["builds"]}
        written["product"] = builds["product_heavy"]
        self.assertEqual(written, self.pieces, "tools/ci/stage.bzl and tools/ci/builds.json differ: edit both")

    def test_a_test_that_reads_a_piece_waits_for_its_job(self):
        # an early shard holding one would build the piece again beside the stage; a late one not waiting for its job
        # would start before the piece is uploaded (the landing audit's nit, 2026-12-08: the placement was unguarded)
        where = {}
        for s in self.map["shards"]:
            for t in s["targets"]:
                where[t] = (s["key"], s["stage"], set(s.get("waits_for") or []))
        for w in self.map["whole_lanes"]:
            for t in self.whole(w):
                where[t] = (w["key"], "late", set(w.get("waits_for") or []))
        wrong = sorted("%s reads %s's pieces but %s %s" % (t, job, key, "is early" if stage == "early" else "does not wait for it")
                       for job, tests in self.reads.items() for t in tests if t in where
                       for key, stage, waits in [where[t]] if stage == "early" or job not in waits)
        self.assertEqual([], wrong, "run tools/ci/repack.sh")

    def test_no_c_shards_hold_no_native_image_lane_test(self):
        c_tests = set().union(*(self.lanes[l] for l in self.map.get("c_lanes", shards.C_LANES) if l in self.lanes))
        for key, noc, targets in self.jobs():
            if noc:
                self.assertEqual([], sorted(set(targets) & c_tests), key + " runs --config=no-c over a C lane's test")


class Bites(unittest.TestCase):
    def test_a_target_in_a_c_lane_and_another_goes_to_the_c_pool(self):
        m = shards.build({"core": ["//a:x"], "checks": ["//a:x"]}, {}, 2)
        self.assertEqual([False], [s["noc"] for s in m["shards"]])

    def test_a_whole_lane_target_is_left_to_its_job(self):
        m = shards.build({"core": ["//a:x", "//a:y"], "warehouse": ["//a:x"]}, {}, 2)
        self.assertEqual(["//a:y"], [t for s in m["shards"] for t in s["targets"]])

    def test_the_longest_target_starts_its_own_shard(self):
        m = shards.build({"core": ["//a:big", "//a:s1", "//a:s2"]}, {"//a:big": 300, "//a:s1": 10, "//a:s2": 10}, 2)
        self.assertEqual(["//a:big"], m["shards"][0]["targets"])

    def test_a_test_holding_cores_counts_them(self):
        # a cpu:4 test's 100 s fill a 3.5-test runner: the three 100 s tests go to the other shard
        times = {"//a:big": 100, "//a:s1": 100, "//a:s2": 100, "//a:s3": 100}
        m = shards.build({"core": sorted(times)}, times, 2, {"//a:big": 4})
        self.assertIn(["//a:big"], [s["targets"] for s in m["shards"]])

    def test_a_late_test_goes_to_a_late_shard(self):
        m = shards.build({"core": ["//a:x", "//a:y"]}, {}, 1, late={"//a:y"}, count_late=1)
        self.assertEqual({"early": ["//a:x"], "late": ["//a:y"]}, {s["stage"]: s["targets"] for s in m["shards"]})

    def test_late_tests_and_no_late_shard_is_refused(self):
        with self.assertRaises(ValueError):
            shards.build({"core": ["//a:x", "//a:y"]}, {}, 1, late={"//a:y"})

    def test_a_test_that_waits_long_joins_the_shard_that_waits_for_it(self):
        # //a:slow reads the slow job (ready at 300 s): it joins //a:slow2's shard, never the fast shard's
        times = {"//a:slow": 10, "//a:slow2": 10, "//a:fast": 10, "//a:fast2": 10}
        needs = {"//a:slow": ["slow"], "//a:slow2": ["slow"], "//a:fast": ["fast"], "//a:fast2": ["fast"]}
        m = shards.build({"core": sorted(times)}, times, 1, late=set(times), count_late=2, needs=needs,
                         ready={"slow": 300, "fast": 60})
        self.assertIn(["//a:slow", "//a:slow2"], [s["targets"] for s in m["shards"]])

    def test_the_count_written_is_the_count_asked(self):
        self.assertEqual(3, shards.build({"core": ["//a:x", "//a:y", "//a:z"]}, {}, 3)["count"])

    def test_a_whole_lanes_part_is_a_job_of_its_own(self):
        # CI where Bazel judges, PR 6: the warehouse lane's DataCube tests beside its own job, each waiting for its own
        m = shards.build({"warehouse": ["//datacube:p", "//python:q", "//warehouse:r"], "core": ["//a:x"]}, {}, 1,
                         needs={"//datacube:p": ["product"], "//python:q": ["image_compiler"]})
        self.assertEqual([("warehouse", ["//python:q", "//warehouse:r"], ["image_compiler"]),
                          ("warehouse_datacube", ["//datacube:p"], ["product"])],
                         [(w["key"], w["targets"], w["waits_for"]) for w in m["whole_lanes"]])

    def test_a_whole_lane_with_no_part_is_its_suite(self):
        m = shards.build({"warehouse": ["//python:q"], "core": ["//a:x"]}, {}, 1)
        self.assertEqual([["//gates:warehouse"]], [w["targets"] for w in m["whole_lanes"]])

    def test_the_early_c_count_when_named(self):
        # by load the C pool takes two of four shards; named, three, and the map keeps the count for the next repack
        lanes = {"core": ["//a:j%d" % i for i in range(6)], "checks": ["//c:c%d" % i for i in range(6)]}
        times = {t: 100 for v in lanes.values() for t in v}
        by_load = shards.build(lanes, times, 4)
        named = shards.build(lanes, times, 4, count_c=3)
        self.assertEqual(2, sum(1 for s in by_load["shards"] if not s["noc"]))
        self.assertEqual(3, sum(1 for s in named["shards"] if not s["noc"]))
        self.assertEqual((None, 3), (by_load["count_c"], named["count_c"]))


# each platform's map (tools/ci/platform_suites.bzl), held to every rule the PR map is, against its platform's suite
for _platform in sorted(SUITES):
    if (_platform, shards.map_of(_platform, HERE)) == (ShardMap.PLATFORM, ShardMap.MAP):
        continue  # the PR map: ShardMap itself
    globals()["ShardMap_" + _platform.replace("-", "_")] = type(
        "ShardMap_" + _platform, (ShardMap,), {"MAP": shards.map_of(_platform, HERE), "PLATFORM": _platform})


class PlatformSuites(unittest.TestCase):
    """THE SUITE EACH CI PLATFORM RUNS (tools/ci/platform_suites.bzl; CI where Bazel judges, PR 5, 2026-12-11): one
    table, which Bazel loads (tools/ci/BUILD.bazel) and repack.sh reads (shards.py), naming suites of //gates:lanes'
    tests; a PR, which runs on Linux x86-64, runs every lane."""

    @classmethod
    def setUpClass(cls):
        cls.lanes_total = lines([a for a in ARGS if not a.startswith("nightly-")][0])

    def test_the_packer_reads_the_table_bazel_loads(self):
        self.assertEqual({p: suite for p, (suite, _) in SUITES.items()},
                         shards.platform_suites(os.path.join(HERE, "platform_suites.bzl")))

    def test_a_pr_runs_every_lane(self):
        self.assertEqual("//gates:lanes", SUITES["linux"][0])
        self.assertEqual(self.lanes_total, lines(SUITES["linux"][1]))

    def test_every_suite_holds_lane_tests_alone(self):
        for platform, (suite, path) in sorted(SUITES.items()):
            self.assertEqual([], sorted(lines(path) - self.lanes_total),
                             platform + "'s " + suite + ": tests in no lane")

    def test_every_map_is_a_platforms_or_the_nights(self):
        # a map no platform reads would be held to nothing; two platforms of different suites cannot share one
        maps = {os.path.basename(p) for p in glob.glob(os.path.join(HERE, "shards-*.json"))}
        self.assertEqual(set(), maps - {"shards-linux-nightly.json"} - {shards.map_of(p, HERE) for p in SUITES})
        for platform, (suite, _) in sorted(SUITES.items()):
            self.assertEqual(suite, shards.suite_of_map(shards.map_of(platform, HERE), shards.platform_suites()))


class NightlyMap(ShardMap):
    """The night's extra map (tools/ci/shards-linux-nightly.json: //gates:nightly_extra's lanes, the nightly redesign,
    2026-12-08, NIGHTLY-DESIGN.md §9.5), held to every rule the PR map is, against its own lanes."""
    MAP = "shards-linux-nightly.json"
    PLATFORM = None
    PREFIX = "nightly-"

    def test_every_lane_is_read_here(self):
        self.assertEqual(self.lanes_total, set().union(*self.lanes.values()),
                         "a lane of //gates:nightly_extra is missing from tools/ci/BUILD.bazel's _NIGHTLY_LANES")


if __name__ == "__main__":
    unittest.main()
