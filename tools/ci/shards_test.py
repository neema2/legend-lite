"""The PR shard map against the lanes as Bazel sees them (tools/ci/BUILD.bazel says why; the CI clean sheet, 2026-12-07,
phase 1). Every lane test in exactly one job; no job's test outside the lanes; a shard that runs with --config=no-c holds
no test of a lane that reaches a native image; every lane of //gates:lanes is read here. Each platform's map the same,
but for the tests Bazel skips on that platform (CI where Bazel judges, PR 3, 2026-12-10): those are in no job, listed
in the map's "incompatible" (repack.sh asks Bazel), each still a test that can be incompatible (a target_compatible_with
in it or in what it depends on), and no job is left with nothing Bazel runs (it would exit 4). Fix: tools/ci/repack.sh."""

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


class ShardMap(unittest.TestCase):
    # the PR map; each platform's own (tools/ci/shards-<platform>.json, the nightly redesign, 2026-12-08) is held to the
    # same rules by the subclasses made below
    MAP = "shards.json"
    PREFIX = ""

    @classmethod
    def setUpClass(cls):
        # the PR lanes' arguments, or (NightlyMap) the night's extra lanes', which tools/ci/BUILD.bazel passes prefixed
        # `nightly-`
        prefix = cls.PREFIX
        args = [a[len(prefix):] for a in ARGS if a.startswith(prefix)] if prefix else [a for a in ARGS if not a.startswith("nightly-")]
        cls.total = lines(args[0])
        pairs = [a.split("=", 1) for a in args[1:]]
        cls.lanes = {k: lines(v) for k, v in pairs if ":" not in k}
        # tools/ci/stage.bzl, as BUILD.bazel passes it: each build job's lane tests that read its pieces, and its pieces
        cls.reads = {k[len("reads:"):]: lines(v) for k, v in pairs if k.startswith("reads:")}
        cls.pieces = {k[len("piece:"):]: v.split(",") for k, v in pairs if k.startswith("piece:")}
        # tools/ci/BUILD.bazel's `constrained`: the lanes' tests that can be incompatible with a platform (a
        # target_compatible_with in the test or in what it depends on)
        cls.constrained = [lines(v) for k, v in pairs if k == "constrained:tests"][0]
        with open(os.path.join(HERE, cls.MAP), encoding="utf-8") as f:
            cls.map = json.load(f)
        # the tests Bazel skips on the map's platform (repack.sh's cquery; a map packed before 2026-12-10 lists none)
        cls.incompatible = set(cls.map.get("incompatible", []))

    def jobs(self):
        out = [(s["key"], s["noc"], s["targets"]) for s in self.map["shards"]]
        for w in self.map["whole_lanes"]:
            lane = w["targets"][0].split(":", 1)[1]
            # the lane's suite: Bazel skips its incompatible tests itself
            out.append((w["key"], w["noc"], sorted(self.lanes[lane] - self.incompatible)))
        return out

    def test_every_lane_is_read_here(self):
        self.assertEqual(self.total, set().union(*self.lanes.values()),
                         "a lane of //gates:lanes is missing from tools/ci/BUILD.bazel's _LANES")

    def test_every_lane_test_in_exactly_one_job(self):
        seen = {}
        for key, _, targets in self.jobs():
            for t in targets:
                seen.setdefault(t, []).append(key)
        missing = sorted(self.total - self.incompatible - set(seen))
        twice = sorted(t for t, ks in seen.items() if len(ks) > 1)
        extra = sorted(set(seen) - self.total)
        skipped = sorted(set(seen) & self.incompatible)
        self.assertEqual([], missing, "tests in no shard: run tools/ci/repack.sh (no arguments: it packs from main's last green run)")
        self.assertEqual([], twice, "tests in two jobs: run tools/ci/repack.sh (no arguments: it packs from main's last green run)")
        self.assertEqual([], extra, "a shard runs a test no lane holds: run tools/ci/repack.sh (no arguments: it packs from main's last green run)")
        self.assertEqual([], skipped, "a shard holds a test the map lists as incompatible with its platform: run tools/ci/repack.sh")

    def test_a_test_left_out_can_still_be_incompatible(self):
        # the map's "incompatible" is Bazel's answer for its platform when it was packed, over the tests that can be
        # incompatible: one that is no lane's, or can be no more (no target_compatible_with left in it or in what it
        # depends on), has changed since, and would otherwise be left out of this platform silently (CI where Bazel
        # judges, PR 3, 2026-12-10)
        self.assertEqual([], sorted(self.incompatible - self.total),
                         "the map lists as incompatible a test no lane holds: run tools/ci/repack.sh")
        self.assertEqual([], sorted(self.incompatible - self.constrained),
                         "the map lists as incompatible a test with no target_compatible_with left in it or in what it "
                         "depends on: run tools/ci/repack.sh")

    def test_every_job_holds_a_test_its_platform_runs(self):
        # a job whose every test Bazel skips leaves it no test to run: it exits 4, a red job for nothing
        for key, _, targets in self.jobs():
            self.assertTrue(set(targets) - self.incompatible, key + " holds no test its platform runs: run tools/ci/repack.sh")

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
            for t in self.lanes[w["targets"][0].split(":", 1)[1]]:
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

    # CI where Bazel judges, PR 3 (2026-12-10): a test Bazel skips on the map's platform is in no job
    def test_an_incompatible_test_is_in_no_shard_and_listed(self):
        m = shards.build({"core": ["//a:x", "//a:y"], "ui": ["//a:browser"]}, {}, 3, incompatible={"//a:browser"})
        self.assertEqual(["//a:x", "//a:y"], sorted(t for s in m["shards"] for t in s["targets"]))
        self.assertEqual(["//a:browser"], m["incompatible"])

    def test_a_shard_of_incompatible_tests_alone_is_never_made(self):
        # the two browser tests would fill the C pool's shard by themselves: with them left out, no C shard at all
        m = shards.build({"core": ["//a:x"], "datacube": ["//a:b1", "//a:b2"]}, {}, 2, incompatible={"//a:b1", "//a:b2"})
        self.assertEqual([["//a:x"]], [s["targets"] for s in m["shards"]])

    def test_a_whole_lane_with_nothing_compatible_has_no_job(self):
        m = shards.build({"core": ["//a:x"], "warehouse": ["//a:w"]}, {}, 1, incompatible={"//a:w"})
        self.assertEqual([], m["whole_lanes"])
        m = shards.build({"core": ["//a:x"], "warehouse": ["//a:w", "//a:v"]}, {}, 1, incompatible={"//a:w"})
        self.assertEqual(["warehouse"], [w["key"] for w in m["whole_lanes"]])

    def test_a_label_no_lane_holds_is_not_listed(self):
        self.assertEqual([], shards.build({"core": ["//a:x"]}, {}, 1, incompatible={"//elsewhere:t"})["incompatible"])


# each platform's map, held to every rule the PR map is
for _path in sorted(glob.glob(os.path.join(HERE, "shards-*.json"))):
    _name = os.path.basename(_path)
    if _name == "shards-linux-nightly.json":
        continue  # the night's extra lanes: NightlyMap below
    globals()["ShardMap_" + _name[len("shards-"):-len(".json")].replace("-", "_")] = type(
        "ShardMap_" + _name, (ShardMap,), {"MAP": _name})


class NightlyMap(ShardMap):
    """The night's extra map (tools/ci/shards-linux-nightly.json: //gates:nightly_extra's lanes, the nightly redesign,
    2026-12-08, NIGHTLY-DESIGN.md §9.5), held to every rule the PR map is, against its own lanes."""
    MAP = "shards-linux-nightly.json"
    PREFIX = "nightly-"

    def test_every_lane_is_read_here(self):
        self.assertEqual(self.total, set().union(*self.lanes.values()),
                         "a lane of //gates:nightly_extra is missing from tools/ci/BUILD.bazel's _NIGHTLY_LANES")


if __name__ == "__main__":
    unittest.main()
