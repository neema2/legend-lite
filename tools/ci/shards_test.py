"""The PR shard map against the lanes as Bazel sees them (tools/ci/BUILD.bazel says why; the CI clean sheet, 2026-12-07,
phase 1). Every lane test in exactly one job; no job's test outside the lanes; a shard that runs with --config=no-c holds
no test of a lane that reaches a native image; every lane of //gates:lanes is read here. Fix: tools/ci/repack.sh."""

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
    @classmethod
    def setUpClass(cls):
        cls.total = lines(ARGS[0])
        cls.lanes = {k: lines(v) for k, v in (a.split("=", 1) for a in ARGS[1:])}
        with open(os.path.join(HERE, "shards.json"), encoding="utf-8") as f:
            cls.map = json.load(f)

    def jobs(self):
        out = [(s["key"], s["noc"], s["targets"]) for s in self.map["shards"]]
        for w in self.map["whole_lanes"]:
            lane = w["targets"][0].split(":", 1)[1]
            out.append((w["key"], w["noc"], sorted(self.lanes[lane])))
        return out

    def test_every_lane_is_read_here(self):
        self.assertEqual(self.total, set().union(*self.lanes.values()),
                         "a lane of //gates:lanes is missing from tools/ci/BUILD.bazel's _LANES")

    def test_every_lane_test_in_exactly_one_job(self):
        seen = {}
        for key, _, targets in self.jobs():
            for t in targets:
                seen.setdefault(t, []).append(key)
        missing = sorted(self.total - set(seen))
        twice = sorted(t for t, ks in seen.items() if len(ks) > 1)
        extra = sorted(set(seen) - self.total)
        self.assertEqual([], missing, "tests in no shard: run tools/ci/repack.sh")
        self.assertEqual([], twice, "tests in two jobs: run tools/ci/repack.sh")
        self.assertEqual([], extra, "a shard runs a test no lane holds: run tools/ci/repack.sh")

    def test_every_shard_names_its_stage(self):
        # gate.yml's linux-early runs the early shards with the build stage, its linux the late ones after it
        self.assertEqual(set(), {s["stage"] for s in self.map["shards"]} - {"early", "late"})

    def test_the_map_names_its_shard_count(self):
        # repack.sh reads it back as the default count (until 2026-12-08 the map wrote a shard's lane counts here)
        self.assertIsInstance(self.map["count"], int)
        self.assertIsInstance(self.map["count_late"], int)
        # each stage's count, plus at most one shard more a stage when both kinds of runner have its tests
        self.assertGreaterEqual(self.map["count"] + self.map["count_late"] + 2, len(self.map["shards"]))

    def test_no_c_shards_hold_no_native_image_lane_test(self):
        c_tests = set().union(*(self.lanes[l] for l in shards.C_LANES if l in self.lanes))
        for key, noc, targets in self.jobs():
            if noc:
                self.assertEqual([], sorted(set(targets) & c_tests), key + " runs --config=no-c over a C lane's test")


class Bites(unittest.TestCase):
    def test_a_target_in_a_c_lane_and_another_goes_to_the_c_pool(self):
        m = shards.build({"core": ["//a:x"], "checks": ["//a:x"]}, {}, 2)
        self.assertEqual([False], [s["noc"] for s in m["shards"]])

    def test_a_whole_lane_target_is_left_to_its_job(self):
        kept = dict(shards.WHOLE_LANES)
        shards.WHOLE_LANES.clear()
        shards.WHOLE_LANES["whole"] = False
        try:
            m = shards.build({"core": ["//a:x", "//a:y"], "whole": ["//a:x"]}, {}, 2)
        finally:
            shards.WHOLE_LANES.clear()
            shards.WHOLE_LANES.update(kept)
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


if __name__ == "__main__":
    unittest.main()
