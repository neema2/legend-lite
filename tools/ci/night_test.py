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
    "linux-build", "linux-early", "linux", "linux-extra-early", "linux-extra", "macos-build", "macos-early", "macos",
    "cloud")}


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

    def test_a_stage_job_that_died_gives_its_builds_not_the_platform(self):
        # 2026-12-09: a stage job's late shards run all the same and build what it did not; until then this made the
        # platform whole
        fams = self.v([job("macos-build / image_engine (macos)", "failure")])
        self.assertEqual((True, False, ["//native:engine"]), (fams["macos"]["red"], fams["macos"]["whole"], fams["macos"]["builds"]))
        out, reds, _ = night_plan.plan({"families": fams})
        self.assertEqual((False, ([], ["//native:engine"])), (out["macos"], reds["macos"]))

    def test_a_shard_that_died_gives_its_tests_not_the_platform(self):
        # 2026-12-09: an arm runner shut down mid-shard (no list), and the night sent all of Linux arm to every PR
        fams = self.v([job("linux-arm / shard-03: core 2 (linux-arm)", "failure")],
                      needs=dict(GREEN_NEEDS, **{"linux-arm": {"result": "failure"}}))
        self.assertEqual((True, False, ["//core:a_test", "//core:b_test"]),
                         (fams["linux-arm"]["red"], fams["linux-arm"]["whole"], fams["linux-arm"]["tests"]))
        out, reds, _ = night_plan.plan({"families": fams})
        self.assertEqual((False, (["//core:a_test", "//core:b_test"], [])), (out["linux-arm"], reds["linux-arm"]))

    def test_a_linux_x86_shard_that_died_joins_its_tests_on_the_linux_job(self):
        fams = self.v([job("linux / shard-03: core 2 (linux)", "failure")])
        _, reds, _ = night_plan.plan({"families": fams})
        self.assertEqual((["//core:a_test", "//core:b_test"], []), reds["linux"])

    def test_a_stage_jobs_build_error_still_makes_the_platform_whole(self):
        # the user's ruling (the whole platform only if the night failed to build): a stage job that failed to build
        # writes BUILD (gates-run.yml, 2026-12-09), which the died rule never reads as died
        fams = self.v([job("macos-build / image_engine (macos)", "failure")], {("macos", "image_engine"): ["BUILD"]})
        out, _, _ = night_plan.plan({"families": fams})
        self.assertTrue(fams["macos"]["whole"] and out["macos"])

    def test_a_listed_build_failure_still_makes_the_platform_whole(self):
        fams = self.v([job("linux-arm / shard-03: core 2 (linux-arm)", "failure")], {("linux-arm", "shard-03"): ["BUILD"]})
        out, _, _ = night_plan.plan({"families": fams})
        self.assertTrue(fams["linux-arm"]["whole"] and out["linux-arm"])

    def test_the_matrix_failing_makes_the_platform_whole(self):
        fams = self.v([job("linux-arm / lane matrix", "failure")])
        self.assertTrue(fams["linux-arm"]["whole"])

    def test_an_extra_job_without_a_list_goes_to_the_issue_alone(self):
        fams = self.v([job("linux-extra-early / extra-03: nightly_pct 5 (linux)", "failure")])
        self.assertTrue(fams["linux"]["red"] and fams["linux"]["whole"])
        _, reds, _ = night_plan.plan({"families": fams})
        self.assertEqual(([], []), reds["linux"])

    def test_an_extra_listed_failure_is_linux_x86s(self):
        fams = self.v([job("linux-extra / extra-10: nightly_reports 1 (linux)", "failure")],
                      {("linux", "extra-10"): ["//pct:pct_sqlite"]})
        self.assertEqual(["//pct:pct_sqlite"], fams["linux"]["tests"])

    def test_the_cloud_is_its_own_family(self):
        fams = self.v([job("cloud / cloud_bigquery (linux)", "failure")])
        self.assertTrue(fams["cloud"]["red"])
        self.assertFalse(fams["linux"]["red"])

    def test_a_caller_that_did_not_succeed_with_no_red_job_is_whole(self):
        needs = dict(GREEN_NEEDS, windows={"result": "cancelled"})
        fams = self.v([], needs=needs)
        self.assertTrue(fams["windows"]["red"] and fams["windows"]["whole"])

    def test_a_skipped_caller_is_a_trials_choice_not_red(self):
        needs = dict(GREEN_NEEDS, windows={"result": "skipped"})
        fams = night_report.verdict([], needs, {}, SHARDS, BUILDS, scope="macos")
        self.assertFalse(fams["windows"]["red"])

    def test_a_skipped_caller_in_a_whole_night_is_whole(self):
        needs = dict(GREEN_NEEDS, cloud={"result": "skipped"})
        self.assertTrue(self.v([], needs=needs)["cloud"]["whole"])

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

    def test_linux_reds_join_one_linux_job(self):
        _, reds, _ = night_plan.plan({"families": {"linux": self.fam(tests=["//core:a_test", "//pct:pct_sqlite"])}})
        self.assertEqual((["//core:a_test", "//pct:pct_sqlite"], []), reds["linux"])

    def test_the_cloud_and_a_whole_linux_red_are_the_issues_alone(self):
        _, reds, _ = night_plan.plan({"families": {"linux": self.fam(whole=True, tests=["//gates:x"]),
                                                   "cloud": self.fam(tests=["//pct:pct_bigquery"])}})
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

    def test_an_infrastructure_exit_is_red_and_writes_no_list(self):
        # 2026-12-09: BuildBuddy unreachable twice (exit 34) is a job that died, not a build error: no BUILD, and red
        for code in (32, 34, 36, 37, 38, 39):
            self.assertEqual((1, None), self.run_it(code, "ERROR: Failed to query remote execution capabilities\n"))




class KnownRed(unittest.TestCase):
    """The known-red list's rule (2026-12-09, the user: a single pass is not a fix): an entry leaves after three passing
    nights in a row; one that passes and fails is FLAKY."""

    def test_three_passing_nights_can_leave(self):
        leave, flaky = night_report.judge_known({"//a:x": "passed"}, [{"//a:x": "passed"}, {"//a:x": "passed"}])
        self.assertEqual((["//a:x"], []), (leave, flaky))

    def test_one_pass_is_not_enough(self):
        self.assertEqual(([], []), night_report.judge_known({"//a:x": "passed"}, []))

    def test_a_pass_after_a_failure_is_flaky(self):
        self.assertEqual(([], ["//a:x"]), night_report.judge_known({"//a:x": "passed"}, [{"//a:x": "failed"}]))

    def test_a_night_that_did_not_run_it_does_not_count(self):
        leave, _ = night_report.judge_known({"//a:x": "passed"}, [{}, {"//a:x": "passed"}, {"//a:x": "passed"}])
        self.assertEqual([], leave)

    def test_history_reads_newest_first_by_the_folders_names(self):
        # the report job names each night's folder by its time without the colons, then its run id (nightly.yml)
        with tempfile.TemporaryDirectory() as d:
            for name, verdict in (("2026-12-08T064100Z-2", "older"), ("2026-12-09T064100Z-1", "newer")):
                os.makedirs(os.path.join(d, name))
                with open(os.path.join(d, name, "night-verdict.json"), "w") as f:
                    json.dump({"night": True, "scope": "all", "complete": True, "known": {"//a:x": verdict}}, f)
            self.assertEqual([{"//a:x": "newer"}, {"//a:x": "older"}], night_report.read_history(d))

    def test_an_incomplete_night_is_no_history(self):
        with tempfile.TemporaryDirectory() as d:
            for name, complete in (("2026-12-09T064100Z-1", False), ("2026-12-08T064100Z-2", True)):
                os.makedirs(os.path.join(d, name))
                with open(os.path.join(d, name, "night-verdict.json"), "w") as f:
                    json.dump({"night": True, "scope": "all", "complete": complete, "known": {"//a:x": "passed"}}, f)
            self.assertEqual([{"//a:x": "passed"}], night_report.read_history(d))

    def test_a_run_by_hand_is_no_history(self):
        # 2026-12-09: only a night counts (a scheduled run, or the clock's); a verdict from before the field is no night
        with tempfile.TemporaryDirectory() as d:
            for name, extra in (("2026-12-09T170000Z-3", {"night": False}), ("2026-12-09T120000Z-2", {}),
                                ("2026-12-08T064100Z-1", {"night": True})):
                os.makedirs(os.path.join(d, name))
                with open(os.path.join(d, name, "night-verdict.json"), "w") as f:
                    json.dump(dict(extra, scope="all", complete=True, known={"//a:x": name}), f)
            self.assertEqual([{"//a:x": "2026-12-08T064100Z-1"}], night_report.read_history(d))

    def test_only_a_night_lets_an_entry_leave(self):
        # three passing nights before, and tonight a pass: a night lets it leave, a run by hand never does
        with tempfile.TemporaryDirectory() as d:
            hist = os.path.join(d, "history")
            for i in (1, 2):
                os.makedirs(os.path.join(hist, "2026-12-0%dT064100Z-%d" % (i, i)))
                with open(os.path.join(hist, "2026-12-0%dT064100Z-%d" % (i, i), "night-verdict.json"), "w") as f:
                    json.dump({"night": True, "scope": "all", "complete": True, "known": {"//a:x": "passed"}}, f)
            failed = os.path.join(d, "failed")
            os.makedirs(os.path.join(failed, "known=linux=shard-03"))
            with open(os.path.join(failed, "known=linux=shard-03", "known.txt"), "w") as f:
                f.write("//a:x\tpassed\n")
            paths = {}
            for name, content in (("jobs.json", []), ("needs.json", GREEN_NEEDS), ("shards.json", dict(SHARDS)),
                                  ("builds.json", BUILDS)):
                paths[name] = os.path.join(d, name)
                with open(paths[name], "w") as f:
                    json.dump(content, f)
            for night, expected in (("true", ["//a:x"]), ("false", [])):
                out = os.path.join(d, "verdict-%s.json" % night)
                env = dict(os.environ, NIGHT_HISTORY=hist, NIGHT=night)
                old = os.environ.copy()
                os.environ.clear()
                os.environ.update(env)
                try:
                    night_report.main([paths["jobs.json"], paths["needs.json"], failed, paths["shards.json"],
                                       paths["builds.json"], out, "9", "abc", "all"])
                finally:
                    os.environ.clear()
                    os.environ.update(old)
                with open(out) as f:
                    v = json.load(f)
                self.assertEqual((night == "true", expected), (v["night"], v["known_leave"]))

    def test_tonights_results_are_read_by_entry_failed_wins(self):
        with tempfile.TemporaryDirectory() as d:
            for name, text in (("known=linux=shard-01", "//a:x\tpassed\n"), ("known=macos=shard-02", "//a:x\tfailed\n")):
                os.makedirs(os.path.join(d, name))
                with open(os.path.join(d, name, "known.txt"), "w") as f:
                    f.write(text)
            self.assertEqual({"//a:x": "failed"}, night_report.read_known(d))

    def test_a_suites_members_are_judged_as_its_entry(self):
        with tempfile.TemporaryDirectory() as d:
            out, lst, known = (os.path.join(d, n) for n in ("bazel.out", "known.txt", "known_out.txt"))
            with open(out, "w") as f:
                f.write("//p:s_a   PASSED in 1.0s\n//p:s_b   FAILED in 2.0s\n")
            with open(lst, "w") as f:
                f.write("# a note\n//p:s\n//p:s_a\t//p:s\n//p:s_b\t//p:s\n//p:s_b\t//p:other\n")
            os.environ["KNOWN_OUT"] = known
            try:
                rc = nightly_verdict.main(3, out, lst)
            finally:
                del os.environ["KNOWN_OUT"]
            self.assertEqual(0, rc)
            # a member of two entries answers for both
            self.assertEqual("//p:other\tfailed\n//p:s\tfailed\n", open(known).read())


class Caps(unittest.TestCase):
    HERE = os.path.dirname(os.path.abspath(__file__))

    def test_the_maps_give_every_caller_its_jobs(self):
        size = night_caps.sizes(self.HERE)
        self.assertEqual({"linux-extra", "linux-extra-early"} | {p + s for p in night_caps.PLATFORMS for s in ("", "-build", "-early")},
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
