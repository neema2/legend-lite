"""The night's verdict and the PR's plan from it (tools/ci/night_report.py, night_plan.py, nightly_verdict.py's list;
the nightly redesign, 2026-12-08; the one rule of 2026-12-09). Each rule on planted inputs."""

import json
import os
import tempfile
import unittest

import night_caps
import night_plan
import night_report
import nightly_verdict

# a platform's map: an early and a late shard, an extra lane's shard (Linux x86's night) holding a measurement and a
# heavy correctness test, and the warehouse kept whole
SHARDS = {
    "shards": [
        {"key": "shard-03", "stage": "early", "targets": ["//core:a_test", "//core:b_test"], "lanes": {"core": 2}},
        {"key": "shard-07", "stage": "late", "targets": ["//datacube:c_test"], "lanes": {"datacube": 1}},
        {"key": "extra-02", "stage": "early", "targets": ["//core:seam_benchmark", "//pct:pct_sqlite"],
         "lanes": {"nightly_reports": 1, "nightly_pct": 1}},
    ],
    "whole_lanes": [{"key": "warehouse", "targets": ["//gates:warehouse"]}],
    "lanes": {"core": ["//core:a_test", "//core:b_test"], "datacube": ["//datacube:c_test"],
              "nightly_reports": ["//core:seam_benchmark"], "nightly_pct": ["//pct:pct_sqlite"]},
}
BUILDS = {"builds": [{"key": "image_engine", "targets": ["//native:engine"]}]}


def job(name, conclusion):
    return {"name": name, "conclusion": conclusion}


GREEN_NEEDS = {c: {"result": "success"} for c in (
    "linux-build", "linux-early", "linux", "linux-extra-early", "linux-extra", "macos-build", "macos-early", "macos",
    "cloud")}


def groups(fam):
    return {g["key"]: g["tests"] for g in fam["groups"]}


class Report(unittest.TestCase):
    """The one rule (the user, 2026-12-09; docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-AND-PRS.md): tests to the PRs,
    by the night shard that held them; never a whole platform, never a build; measurements, the cloud and checks that
    name no test to the issue alone."""

    def v(self, jobs, failed=None, needs=None, scope="all"):
        return night_report.verdict(jobs, needs or GREEN_NEEDS, failed or {}, SHARDS, BUILDS, scope)

    def test_a_green_night_is_green_everywhere(self):
        fams = self.v([job("macos-early / shard-03: core 2 (macos)", "success")])
        self.assertFalse(any(f["red"] for f in fams.values()))

    def test_a_listed_failure_gives_its_tests(self):
        fams = self.v([job("macos-early / shard-03: core 2 (macos)", "failure")],
                      {("macos", "shard-03"): ["//core:a_test"]})
        self.assertEqual((True, {"shard-03": ["//core:a_test"]}, []),
                         (fams["macos"]["red"], groups(fams["macos"]), fams["macos"]["died"]))

    def test_a_shard_that_died_gives_its_own_tests(self):
        # 2026-12-09: an arm runner shut down mid-shard (no list), and the night sent all of Linux arm to every PR
        fams = self.v([job("linux-arm / shard-07: datacube 1 (linux-arm)", "failure")])
        self.assertEqual({"shard-07": ["//datacube:c_test"]}, groups(fams["linux-arm"]))
        self.assertEqual(["linux-arm / shard-07: datacube 1 (linux-arm)"], fams["linux-arm"]["died"])
        self.assertTrue(fams["linux-arm"]["groups"][0]["tz"])

    def test_a_build_error_naming_no_test_gives_the_shards_own_tests(self):
        # Bazel failed before naming a test (BUILD): none of the shard's tests got judged; still never the platform
        fams = self.v([job("windows-early / shard-03: core 2 (windows)", "failure")], {("windows", "shard-03"): ["BUILD"]})
        self.assertEqual({"shard-03": ["//core:a_test", "//core:b_test"]}, groups(fams["windows"]))
        self.assertEqual([], fams["windows"]["died"])

    def test_a_build_job_goes_to_the_issue_alone(self):
        # its tests, which could not build, are named FAILED TO BUILD by their own shards (they run all the same)
        for listed in (None, ["BUILD"]):
            failed = {("macos", "image_engine"): listed} if listed else {}
            fams = self.v([job("macos-build / image_engine (macos)", "failure")], failed)
            self.assertEqual(([], 1), (fams["macos"]["groups"], len(fams["macos"]["issue"])))

    def test_a_check_that_names_no_test_goes_to_the_issue_alone_and_never_died(self):
        # the product job and product_checks hold no test; never run again for them (the review of 2026-12-09)
        fams = self.v([job("linux-build / product (linux)", "failure"),
                       job("linux-early / product_checks: the product (linux)", "failure")])
        self.assertEqual(([], 2, []), (fams["linux"]["groups"], len(fams["linux"]["issue"]), fams["linux"]["died"]))

    def test_a_build_job_never_died(self):
        # its late shards built what it did not; its re-run would re-run them all (the review of 2026-12-09)
        fams = self.v([job("macos-build / image_engine (macos)", "failure")])
        self.assertEqual([], fams["macos"]["died"])

    def test_a_build_callers_failed_setup_job_never_died(self):
        # the scenario audit of 2026-12-09: its re-run would re-run the platform's late shards, which ran all the same
        fams = self.v([job("macos-build / lane matrix", "failure")])
        self.assertEqual(([], [], 1), (fams["macos"]["died"], fams["macos"]["groups"], len(fams["macos"]["issue"])))
        fams = self.v([job("cloud / lane matrix", "failure")])
        self.assertEqual(["the cloud's jobs did not run: its setup job failed (cloud)"], fams["cloud"]["issue"])

    def test_a_failed_setup_job_gives_its_callers_tests_and_died(self):
        # the review of 2026-12-09: a caller's matrix that never ran reached no PR
        fams = self.v([job("macos / lane matrix", "failure")])
        self.assertEqual({"shard-07": ["//datacube:c_test"], "warehouse": ["//gates:warehouse"]}, groups(fams["macos"]))
        self.assertEqual(["macos / lane matrix"], fams["macos"]["died"])

    def test_a_check_after_passing_tests_goes_to_the_issue_alone(self):
        # the warehouse's launch check failed, its tests passed (CHECK, gates-run.yml)
        fams = self.v([job("macos / warehouse (macos)", "failure")], {("macos", "warehouse"): ["CHECK"]})
        self.assertEqual(([], 1, []), (fams["macos"]["groups"], len(fams["macos"]["issue"]), fams["macos"]["died"]))

    def test_a_measurement_goes_to_the_issue_and_a_heavy_correctness_test_to_the_prs(self):
        # the user, 2026-12-09: "we keep the measurement ones off PR if they failed"
        fams = self.v([job("linux-extra-early / extra-02: nightly_reports 1 (linux)", "failure")],
                      {("linux", "extra-02"): ["//core:seam_benchmark", "//pct:pct_sqlite"]})
        self.assertEqual({"extra-02": ["//pct:pct_sqlite"]}, groups(fams["linux"]))
        self.assertEqual(["//core:seam_benchmark (a measurement)"], fams["linux"]["issue"])

    def test_an_extra_shard_that_died_splits_the_same_way(self):
        fams = self.v([job("linux-extra-early / extra-02: nightly_reports 1 (linux)", "failure")])
        self.assertEqual({"extra-02": ["//pct:pct_sqlite"]}, groups(fams["linux"]))
        self.assertEqual(["//core:seam_benchmark (a measurement)"], fams["linux"]["issue"])

    def test_the_cloud_is_the_issues_alone(self):
        fams = self.v([job("cloud / cloud_bigquery (linux)", "failure")])
        self.assertEqual((True, [], ["//gates:cloud_bigquery (cloud)"], []),
                         (fams["cloud"]["red"], fams["cloud"]["groups"], fams["cloud"]["issue"], fams["cloud"]["died"]))
        self.assertFalse(fams["linux"]["red"])

    def test_a_caller_that_never_ran_gives_its_stages_tests(self):
        # cancelled, or failed before its matrix: its shards' tests did not get tested (the late ones and the warehouse)
        fams = self.v([], needs=dict(GREEN_NEEDS, macos={"result": "cancelled"}))
        self.assertEqual({"shard-07": ["//datacube:c_test"], "warehouse": ["//gates:warehouse"]}, groups(fams["macos"]))
        fams = self.v([], needs=dict(GREEN_NEEDS, **{"linux-extra-early": {"result": "failure"}}))
        self.assertEqual({"extra-02": ["//pct:pct_sqlite"]}, groups(fams["linux"]))
        fams = self.v([], needs=dict(GREEN_NEEDS, **{"macos-build": {"result": "failure"}}))
        self.assertEqual(([], True), (fams["macos"]["groups"], fams["macos"]["red"]))

    def test_a_skipped_caller_is_a_trials_choice_not_red(self):
        needs = dict(GREEN_NEEDS, windows={"result": "skipped"})
        self.assertFalse(self.v([], needs=needs, scope="macos")["windows"]["red"])
        # every platform but the cloud's: its skipped cloud is no red
        self.assertFalse(self.v([], needs=dict(GREEN_NEEDS, cloud={"result": "skipped"}), scope="all-but-cloud")["cloud"]["red"])

    def test_a_skipped_caller_in_a_whole_night_gives_its_tests(self):
        fams = self.v([], needs=dict(GREEN_NEEDS, macos={"result": "skipped"}))
        self.assertEqual({"shard-07": ["//datacube:c_test"], "warehouse": ["//gates:warehouse"]}, groups(fams["macos"]))

    def test_the_nightlys_own_jobs_are_no_family(self):
        fams = self.v([job("nightly green", "failure"), job("when", "failure")])
        self.assertFalse(any(f["red"] for f in fams.values()))

    def test_a_job_green_now_with_a_list_was_flaky(self):
        # 2026-12-09: the night ran its failed jobs again; this one passed, its first attempt's list is still there
        jobs = [job("macos-early / shard-03: core 2 (macos)", "success"), job("macos / shard-07: datacube 1 (macos)", "success")]
        self.assertEqual(["//core:a_test"], night_report.flaky_tests(jobs, {("macos", "shard-03"): ["//core:a_test"]}))
        self.assertEqual({"red": False, "groups": []},
                         {k: self.v(jobs, {("macos", "shard-03"): ["//core:a_test"]})["macos"][k] for k in ("red", "groups")})

    def test_the_artifacts_are_read_by_platform_and_key(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "failed=macos=shard-03"))
            with open(os.path.join(d, "failed=macos=shard-03", "failed.txt"), "w") as f:
                f.write("//core:a_test\n")
            os.makedirs(os.path.join(d, "unrelated"))
            self.assertEqual({("macos", "shard-03"): ["//core:a_test"]}, night_report.read_failed(d))


class Plan(unittest.TestCase):
    def fam(self, groups):
        return {"red": True, "groups": [{"key": k, "tests": t, "tz": False} for k, t in groups.items()], "issue": []}

    def test_no_night_runs_nothing_more(self):
        out, groups_, _ = night_plan.plan()
        self.assertFalse(any(out.values()) or any(groups_.values()))

    def test_each_platforms_red_tests_join_one_job_a_night_shard(self):
        out, g, _ = night_plan.plan({"families": {"macos": self.fam({"shard-03": ["//a:x", "//a:y"], "shard-07": ["//b:z"]}),
                                                  "linux": self.fam({"extra-02": ["//pct:pct_sqlite"]})}})
        self.assertFalse(any(out.values()))
        self.assertEqual([{"key": "shard-03", "targets": "//a:x //a:y", "tz": False}, {"key": "shard-07", "targets": "//b:z", "tz": False}], g["macos"])
        self.assertEqual("//pct:pct_sqlite", g["linux"][0]["targets"])

    def test_a_night_never_sends_a_whole_platform(self):
        out, g, _ = night_plan.plan({"families": {"windows": {"red": True, "groups": [], "issue": ["x"]},
                                                  "cloud": {"red": True, "groups": [], "issue": ["y (cloud)"]}}})
        self.assertFalse(any(out.values()) or any(g.values()))

    def test_an_unread_night_fails_open(self):
        # the user, 2026-12-09: a whole platform on every PR was "way too heavy for PR"; gate.yml warns
        out, g, notes = night_plan.plan(unread="the nightly's runs could not be read")
        self.assertFalse(any(out.values()) or any(g.values()))
        self.assertTrue(notes)

    def test_a_verdict_from_before_the_rule_is_read_by_its_tests(self):
        out, g, _ = night_plan.plan({"families": {"macos": {"red": True, "whole": True, "tests": ["//a:x"], "builds": ["//n:e"]}}})
        self.assertEqual((False, [{"key": "night", "targets": "//a:x", "tz": False}]), (out["macos"], g["macos"]))

    def test_a_verdict_naming_what_is_not_a_label_is_read_as_unread(self):
        # the landing audit, 2026-12-09: a test that is not a label would reach Bazel's command line as a flag
        for groups in ({"shard-03": ["//a:x", "--run_under=/bin/sh"]}, {"shard-03": ["//a:x;rm"]}, {"../x": ["//a:x"]}):
            out, g, notes = night_plan.plan({"families": {"macos": self.fam(groups), "linux": self.fam({"shard-01": ["//b:y"]})}})
            self.assertFalse(any(out.values()) or any(g.values()), groups)
            self.assertIn("could not be read", notes[-1])

    def test_the_shard_maps_labels_and_keys_are_all_plain(self):
        here = os.path.dirname(os.path.abspath(__file__))
        for name in os.listdir(here):
            if name.startswith("shards") and name.endswith(".json"):
                with open(os.path.join(here, name), encoding="utf-8") as f:
                    for shard in json.load(f).get("shards", []):
                        night_plan.checked([{"key": shard["key"], "targets": " ".join(shard["targets"])}])

    def test_the_label_joins_every_platform_and_keeps_the_red_tests(self):
        out, g, _ = night_plan.plan({"families": {"macos": self.fam({"shard-03": ["//a:x"]})}}, label_all=True)
        self.assertTrue(all(out.values()))
        self.assertEqual(1, len(g["macos"]))

    def test_the_outputs_name_every_key(self):
        out, g, _ = night_plan.plan({"families": {"macos": self.fam({"shard-03": ["//a:b", "//c:d"]})}})
        got = dict(l.split("=", 1) for l in night_plan.lines(out, g))
        self.assertEqual(("true", "false"), (got["macos-reds"], got["linux-reds"]))
        self.assertEqual([{"key": "shard-03", "targets": "//a:b //c:d", "tz": False}], json.loads(got["macos-groups"]))
        self.assertEqual([], json.loads(got["linux-arm-groups"]))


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
        # 2026-12-09: BuildBuddy unreachable twice (exit 34) is a job that died, not a build error: no BUILD, and red,
        # its exit Bazel's (an infrastructure exit, which auto-rerun.yml's signatures know)
        for code in (32, 34, 36, 37, 38, 39):
            self.assertEqual((code, None), self.run_it(code, "ERROR: Failed to query remote execution capabilities\n"))

    def test_an_infrastructure_exit_part_way_is_still_a_job_that_died(self):
        # the scenario audit of 2026-12-09: after Bazel named some tests (a failure, the rest NO STATUS), and above all
        # when the only ones named were known reds, which read green
        text = "//core:a_test   FAILED in 2.0s\n//core:b_test   NO STATUS\n"
        self.assertEqual((34, None), self.run_it(34, text))
        self.assertEqual((34, None), self.run_it(34, "//core:a_test   FAILED in 2.0s\n", "//core:a_test\n"))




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
