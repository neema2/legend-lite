"""The night's verdict and the PR's plan from it (tools/ci/night_report.py, night_plan.py, nightly_verdict.py's list;
the nightly redesign, 2026-12-08). Each rule on planted inputs."""

import json
import os
import tempfile
import unittest

import night_caps
import night_plan
import night_report
import nightly_verdict

SHARDS = {
    "shards": [{"key": "shard-03", "targets": ["//core:a_test", "//core:b_test"]}],
    "whole_lanes": [{"key": "warehouse", "targets": ["//gates:warehouse"]}],
}
BUILDS = {"builds": [{"key": "image_engine", "targets": ["//native:engine"]}]}


def job(name, conclusion):
    return {"name": name, "conclusion": conclusion}


GREEN_NEEDS = {c: {"result": "success"} for c in (
    "linux-build", "linux-early", "linux", "macos-build", "macos-early", "macos", "heavy", "heavy-cloud")}


class Report(unittest.TestCase):
    def v(self, jobs, failed=None, needs=None):
        return night_report.verdict(jobs, needs or GREEN_NEEDS, failed or {}, SHARDS, BUILDS)

    def test_a_green_night_is_green_everywhere(self):
        fams = self.v([job("macos-early / shard-03: core 2 (macos)", "success")])
        self.assertFalse(any(f["red"] for f in fams.values()))

    def test_a_listed_failure_gives_its_targets_not_the_platform(self):
        fams = self.v([job("macos-early / shard-03: core 2 (macos)", "failure")],
                      {("macos", "shard-03"): ["//core:a_test"]})
        self.assertEqual((True, False, ["//core:a_test"]), (fams["macos"]["red"], fams["macos"]["whole"], fams["macos"]["tests"]))

    def test_a_build_failure_makes_the_platform_whole(self):
        fams = self.v([job("windows-early / shard-03: core 2 (windows)", "failure")], {("windows", "shard-03"): ["BUILD"]})
        self.assertTrue(fams["windows"]["whole"])

    def test_a_stage_job_without_a_list_makes_the_platform_whole_and_names_its_builds(self):
        fams = self.v([job("macos-build / image_engine (macos)", "failure")])
        self.assertTrue(fams["macos"]["whole"])
        self.assertEqual(["//native:engine"], fams["macos"]["builds"])

    def test_the_matrix_failing_makes_the_platform_whole(self):
        fams = self.v([job("linux-arm / lane matrix", "failure")])
        self.assertTrue(fams["linux-arm"]["whole"])

    def test_a_heavy_job_without_a_list_goes_to_the_issue_alone(self):
        fams = self.v([job("heavy / heavy_pct (linux)", "failure")])
        self.assertTrue(fams["heavy"]["whole"])
        _, reds, _ = night_plan.plan({"families": fams})
        self.assertEqual(([], []), reds["linux"])

    def test_a_heavy_listed_failure_is_read_under_linux(self):
        fams = self.v([job("heavy / heavy_pct (linux)", "failure")], {("linux", "heavy_pct"): ["//pct:pct_sqlite"]})
        self.assertEqual(["//pct:pct_sqlite"], fams["heavy"]["tests"])
        self.assertFalse(fams["linux"]["red"])

    def test_a_cloud_group_is_its_own_family(self):
        fams = self.v([job("heavy-cloud / heavy_cloud_bigquery (linux)", "failure")])
        self.assertTrue(fams["heavy_cloud"]["red"])
        self.assertFalse(fams["heavy"]["red"])

    def test_a_caller_that_did_not_succeed_with_no_red_job_is_whole(self):
        needs = dict(GREEN_NEEDS, windows={"result": "cancelled"})
        fams = self.v([], needs=needs)
        self.assertTrue(fams["windows"]["red"] and fams["windows"]["whole"])

    def test_a_skipped_caller_is_a_trials_choice_not_red(self):
        needs = dict(GREEN_NEEDS, windows={"result": "skipped"})
        fams = night_report.verdict([], needs, {}, SHARDS, BUILDS, scope="macos")
        self.assertFalse(fams["windows"]["red"])

    def test_a_skipped_caller_in_a_whole_night_is_whole(self):
        needs = dict(GREEN_NEEDS, heavy={"result": "skipped"})
        self.assertTrue(self.v([], needs=needs)["heavy"]["whole"])

    def test_the_nightlys_own_jobs_are_no_family(self):
        fams = self.v([job("nightly green", "failure"), job("when", "failure")])
        self.assertFalse(any(f["red"] for f in fams.values()))

    def test_the_artifacts_are_read_by_platform_and_key(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "failed=macos=shard-03"))
            with open(os.path.join(d, "failed=macos=shard-03", "failed.txt"), "w") as f:
                f.write("//core:a_test\n")
            os.makedirs(os.path.join(d, "unrelated"))
            self.assertEqual({("macos", "shard-03"): ["//core:a_test"]}, night_report.read_failed(d))


class Plan(unittest.TestCase):
    def fam(self, **kw):
        base = {"red": True, "whole": False, "tests": [], "builds": []}
        base.update(kw)
        return base

    def test_no_night_runs_nothing_more(self):
        out, reds, _ = night_plan.plan()
        self.assertFalse(any(out.values()))
        self.assertFalse(any(t or b for t, b in reds.values()))

    def test_a_red_platform_with_targets_runs_them_alone(self):
        out, reds, _ = night_plan.plan({"families": {"macos": self.fam(tests=["//core:a_test"])}})
        self.assertFalse(out["macos"])
        self.assertEqual((["//core:a_test"], []), reds["macos"])

    def test_a_platform_that_failed_to_build_joins_whole(self):
        out, reds, _ = night_plan.plan({"families": {"windows": self.fam(whole=True, tests=["//core:a_test"])}})
        self.assertTrue(out["windows"])
        self.assertEqual(([], []), reds["windows"])

    def test_linux_and_heavy_reds_join_one_linux_job(self):
        _, reds, _ = night_plan.plan({"families": {"linux": self.fam(tests=["//core:a_test"]),
                                                   "heavy": self.fam(tests=["//pct:pct_sqlite"])}})
        self.assertEqual((["//core:a_test", "//pct:pct_sqlite"], []), reds["linux"])

    def test_the_cloud_and_a_whole_heavy_red_are_the_issues_alone(self):
        _, reds, _ = night_plan.plan({"families": {"heavy": self.fam(whole=True, tests=["//gates:x"]),
                                                   "heavy_cloud": self.fam(tests=["//pct:pct_bigquery"])}})
        self.assertEqual(([], []), reds["linux"])

    def test_an_unread_night_fails_closed(self):
        out, _, _ = night_plan.plan(unread="the nightly's runs could not be read")
        self.assertTrue(all(out.values()))

    def test_a_night_without_a_verdict_falls_back_to_its_red_platforms(self):
        out, _, _ = night_plan.plan(fallback=["macos"])
        self.assertEqual({"macos": True, "windows": False, "linux-arm": False}, out)

    def test_the_label_joins_every_platform_and_drops_their_narrow_jobs(self):
        out, reds, _ = night_plan.plan({"families": {"macos": self.fam(tests=["//core:a_test"])}}, label_all=True)
        self.assertTrue(all(out.values()))
        self.assertEqual(([], []), reds["macos"])

    def test_the_outputs_name_every_key(self):
        out, reds, _ = night_plan.plan({"families": {"macos": self.fam(tests=["//a:b", "//c:d"])}})
        got = dict(l.split("=", 1) for l in night_plan.lines(out, reds))
        self.assertEqual("true", got["macos-reds"])
        self.assertEqual("//a:b //c:d", got["macos-tests"])
        self.assertEqual("false", got["linux-reds"])


class VerdictList(unittest.TestCase):
    def run_it(self, code, text, known=""):
        with tempfile.TemporaryDirectory() as d:
            out, lst, failed = (os.path.join(d, n) for n in ("bazel.out", "known.txt", "failed.txt"))
            with open(out, "w") as f:
                f.write(text)
            with open(lst, "w") as f:
                f.write(known)
            os.environ["FAILED_OUT"] = failed
            try:
                rc = nightly_verdict.main(code, out, lst)
            finally:
                del os.environ["FAILED_OUT"]
            written = open(failed).read().split() if os.path.exists(failed) else None
            return rc, written

    def test_an_unlisted_failure_is_written(self):
        self.assertEqual((1, ["//core:a_test"]), self.run_it(3, "//core:a_test   FAILED in 2.0s\n"))

    def test_a_listed_failure_writes_nothing(self):
        self.assertEqual((0, None), self.run_it(3, "//core:a_test   FAILED in 2.0s\n", "//core:a_test\n"))

    def test_a_build_error_writes_build(self):
        self.assertEqual((1, ["BUILD"]), self.run_it(1, "ERROR: something\n"))



class Caps(unittest.TestCase):
    HERE = os.path.dirname(os.path.abspath(__file__))

    def test_the_maps_give_every_caller_its_jobs(self):
        size = night_caps.sizes(self.HERE)
        self.assertEqual({"heavy", "heavy-cloud"} | {p + s for p in night_caps.PLATFORMS for s in ("", "-build", "-early")},
                         set(size))
        self.assertTrue(all(v >= 1 for v in size.values()))

    def test_enough_slots_is_every_job_at_once(self):
        size = night_caps.sizes(self.HERE)
        self.assertEqual(size, night_caps.caps(sum(size.values()), size))

    def test_fewer_slots_stay_within_them(self):
        size = night_caps.sizes(self.HERE)
        got = night_caps.caps(75, size)
        self.assertLessEqual(sum(got.values()), 75)
        self.assertTrue(all(1 <= got[k] <= size[k] for k in size))


if __name__ == "__main__":
    unittest.main()
