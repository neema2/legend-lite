"""The simple nightly's decisions, each on the case that matters (docs/records/ci-clean-sheet-2026-12-07/
NIGHTLY-SIMPLE.md): the GitHub client, which runs are nights, each job's verdict, the night's report, telling people,
the re-run rule, and the night's share of the runners. The runs and jobs in testdata/ are real ones,
trimmed to the fields read (and a fork's name and title replaced)."""

import contextlib
import datetime
import io
import json
import os
import re
import subprocess
import tempfile
import unittest
import zipfile
from unittest import mock

import yaml

import bep
import gh as github
import night_caps
import night_report
import night_tell
import nights
import pr_plan
import rerun

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ID = 1136484595


def data(name):
    with open(os.path.join(HERE, "testdata", name), encoding="utf-8") as f:
        return json.load(f)


RUNS = data("runs.json")


class FakeGitHub(github.GitHub):
    """Answers by path; records each call (method, path, auth, body)."""

    def __init__(self, answers):
        self.calls = []
        self.answers = answers

        def transport(method, url, headers, body):
            path = url.replace(github.API + "/", "")
            self.calls.append((method, path, "Authorization" in headers, json.loads(body) if body else None))
            answer = self.answers.get((method, path), self.answers.get(path))
            if callable(answer):
                answer = answer()
            if answer is None:
                return 404, {}, b'{"message": "Not Found"}'
            if isinstance(answer, tuple):
                return answer
            return 200, {}, answer if isinstance(answer, bytes) else json.dumps(answer).encode()

        super().__init__("o/r", "TOKEN", transport, sleep=lambda s: None)


def sequence(*answers):
    it = iter(answers)
    return lambda: next(it)


class Client(unittest.TestCase):
    def test_a_read_is_tried_again_and_an_error_body_never_becomes_the_answer(self):
        gh = FakeGitHub({"x": sequence((502, {}, b'{"message": "Server Error"}'), (200, {}, b'{"ok": 1}'))})
        self.assertEqual({"ok": 1}, gh.get("x"))

    def test_a_read_that_keeps_failing_raises(self):
        gh = FakeGitHub({"x": (502, {}, b"{}")})
        with self.assertRaises(github.ApiError):
            gh.get("x")
        self.assertEqual(3, len(gh.calls))

    def test_a_write_is_tried_once(self):
        gh = FakeGitHub({("POST", "c"): (502, {}, b"{}")})
        with self.assertRaises(github.ApiError):
            gh.write("POST", "c", {"body": "b"})
        self.assertEqual(1, len(gh.calls))

    def test_jobs_are_read_fifty_a_page(self):
        base = "repos/o/r/actions/runs/7/jobs?per_page=50&page=%d"
        gh = FakeGitHub({base % 1: {"jobs": [{"id": i} for i in range(50)]}, base % 2: {"jobs": [{"id": 50}]}})
        self.assertEqual(51, len(gh.jobs(7)))

    def test_a_logs_redirect_is_followed_without_the_token(self):
        gh = FakeGitHub({"repos/o/r/actions/jobs/1/logs": (302, {"location": "https://blob.example/log"}, b""),
                         "https://blob.example/log": (200, {}, b"\x1b[31mERROR\x1b[0m")})
        self.assertIn("ERROR", gh.text("repos/o/r/actions/jobs/1/logs"))
        self.assertEqual([True, False], [auth for _, _, auth, _ in gh.calls])


class Nights(unittest.TestCase):
    def test_the_nights_own_runs_on_main_are_ours(self):
        self.assertTrue(nights.is_night(RUNS["schedule_main"], REPO_ID))
        self.assertTrue(nights.is_night(dict(RUNS["schedule_main"], event="workflow_dispatch"), REPO_ID))

    def test_a_forks_run_shaped_as_a_night_is_no_night(self):
        self.assertFalse(nights.is_ours(RUNS["fork_as_night"], REPO_ID))
        # even with the event faked: the head repository is the fork's
        self.assertFalse(nights.is_ours(dict(RUNS["fork_as_night"], event="schedule"), REPO_ID))
        self.assertFalse(nights.is_ours(dict(RUNS["schedule_main"], head_repository=None), REPO_ID))

    def test_a_dispatch_from_another_branch_or_another_path_is_no_night(self):
        self.assertFalse(nights.is_ours(RUNS["dispatch_other_branch"], REPO_ID))
        self.assertFalse(nights.is_ours(dict(RUNS["schedule_main"], path=".github/workflows/x/nightly.yml"), REPO_ID))

    def test_a_trial_is_ours_and_no_night(self):
        trial = dict(RUNS["schedule_main"], event="workflow_dispatch", display_title="nightly: trial (macos)")
        self.assertTrue(nights.is_ours(trial, REPO_ID))
        self.assertFalse(nights.is_night(trial, REPO_ID))

    def test_a_run_that_skipped_itself_ran_nothing(self):
        own = [{"name": n, "started_at": "t", "conclusion": "success"} for n in nights.OWN_JOBS]
        self.assertFalse(nights.ran(own + [{"name": "macos / x (macos)", "started_at": None, "conclusion": "skipped"}]))
        self.assertTrue(nights.ran(own + [{"name": "macos / x (macos)", "started_at": "t", "conclusion": "failure"}]))

    SINCE = datetime.datetime(2026, 12, 10, 6, 41, tzinfo=datetime.timezone.utc)  # 12:41's window: six hours back

    def recent(self, runs, ran_ids):
        listing = "repos/o/r/actions/workflows/nightly.yml/runs?branch=main&event=%s&created=>=2026-12-10&per_page=30"
        ran = {"jobs": [{"name": "linux / shard-01 (linux)", "started_at": "t", "conclusion": "success"}]}
        answers = {listing % "schedule": {"workflow_runs": runs}, listing % "workflow_dispatch": {"workflow_runs": []}}
        answers.update({"repos/o/r/actions/runs/%d/jobs?per_page=50&page=1" % i: ran for i in ran_ids})
        return nights.night_ran_since(FakeGitHub(answers), REPO_ID, self.SINCE, 9)

    def test_a_night_skips_for_another_in_the_last_six_hours_and_never_for_a_forks_run(self):
        late = dict(RUNS["schedule_main"], id=1, created_at="2026-12-10T12:20:00Z")  # the 00:41 night, 12 hours late
        fork = dict(RUNS["fork_as_night"], id=2, event="schedule", created_at="2026-12-10T12:30:00Z")
        self.assertIsNone(self.recent([fork], [2]))
        self.assertEqual(1, self.recent([fork, late], [1, 2]))

    def test_the_night_twelve_hours_before_is_no_reason_to_skip(self):
        on_time = dict(RUNS["schedule_main"], id=1, created_at="2026-12-10T00:41:00Z")
        self.assertIsNone(self.recent([on_time], [1]))

    def test_the_listings_ask_only_for_the_schedules_and_dispatches_runs(self):
        # a stranger's PR runs are `pull_request`: thirty of them can never crowd the night out (the review of #176)
        gh = FakeGitHub({})
        with self.assertRaises(github.ApiError):
            nights.night_ran_since(gh, REPO_ID, self.SINCE, 9)
        self.assertIn("event=schedule", gh.calls[0][1])


class Bep(unittest.TestCase):
    """bep.py over Bazel's own event logs (testdata/bep/README.md says how each was made)."""

    def read(self, name):
        return bep.read(os.path.join(HERE, "testdata", "bep", name))

    def short(self, r, key):
        return [t.split(":")[-1] for t in r[key]]

    def test_every_case_bazel_wrote(self):
        cases = {
            # file: (exit, failed, flaky, passed, no_result, not_built, analysis_failed, skipped)
            "all_pass.json": ((0, "SUCCESS"), [], [], ["passes"], [], [], [], []),
            "pass_fail_flaky.json": ((3, "TESTS_FAILED"), ["fails"], ["flaky"], ["passes"], [], [], [], []),
            "timeout.json": ((3, "TESTS_FAILED"), ["times_out"], [], ["passes"], [], [], [], []),
            "build_and_analysis.json": ((1, "BUILD_FAILURE"), ["fails"], [], ["passes"], [], ["build_fails"],
                                        ["analysis_fails"], []),
            # a dead cache: Bazel's exit 34, the test cut with no status -- no result, never a failure
            "dead_cache.json": ((34, "REMOTE_ERROR"), [], [], [], ["reads_fresh"], [], [], []),
            "dead_cache_fallback.json": ((0, "SUCCESS"), [], [], ["reads_fresh"], [], [], [], []),
            # a test incompatible with the platform: skipped by design, never "did not build" (the audit of PR #188)
            "skipped.json": ((0, "SUCCESS"), [], [], ["passes"], [], [], [], ["incompatible"]),
        }
        for name, (ex, failed, flaky, passed, no_result, not_built, analysis_failed, skipped) in cases.items():
            r = self.read(name)
            self.assertTrue(r["complete"], name)
            self.assertEqual({"code": ex[0], "name": ex[1]}, r["exit"], name)
            got = tuple(self.short(r, k) for k in ("failed", "flaky", "passed", "no_result", "not_built",
                                                   "analysis_failed", "skipped"))
            self.assertEqual((failed, flaky, passed, no_result, not_built, analysis_failed, skipped), got, name)

    def test_a_flaky_test_counts_its_attempts_and_its_last_run_time(self):
        self.assertEqual({"status": "FLAKY", "attempts": 2, "seconds": 0.028},
                         self.read("pass_fail_flaky.json")["tests"]["//tmp_bep_probe:flaky"])

    def test_a_log_cut_short_is_read_as_far_as_it_goes_and_marked_incomplete(self):
        with open(os.path.join(HERE, "testdata", "bep", "pass_fail_flaky.json"), encoding="utf-8") as f:
            text = f.read()
        cut = text[: text.index('{"id":{"buildFinished"')] + '{"id":{"testSumm'
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "log.json")
            with open(path, "w", encoding="utf-8") as f:
                f.write(cut)
            r = bep.read(path)
        self.assertEqual((False, None, ["fails"]), (r["complete"], r["exit"], self.short(r, "failed")))
        self.assertIn("incomplete", bep.summary(r))

    def test_an_unknown_event_is_skipped_never_fatal(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "log.json")
            with open(path, "w", encoding="utf-8") as f:
                f.write('{"id":{"somethingNew":{}},"somethingNew":{}}\n{}\n{"id":{"buildFinished":{}},'
                        '"finished":{"exitCode":{"name":"SUCCESS"}}}\n')
            r = bep.read(path)
        self.assertEqual((True, {"code": 0, "name": "SUCCESS"}), (r["complete"], r["exit"]))

    def test_no_event_log_at_all_is_an_incomplete_result_never_an_error(self):
        r = bep.read(os.path.join(HERE, "testdata", "bep", "no-such-file.json"))
        self.assertEqual((False, None, []), (r["complete"], r["exit"], r["failed"]))
        self.assertIn("no end", bep.summary(r))

    def test_each_run_of_a_test_is_kept_a_retry_apart(self):
        # version 3 (the cloud jobs within eight minutes, 2026-12-11): each run, its shard and attempt, its start after
        # the job's first test's
        runs = self.read("pass_fail_flaky.json")["runs"]
        self.assertEqual([(1, 1, "FAILED"), (1, 2, "PASSED")],
                         [(x["shard"], x["attempt"], x["status"]) for x in runs["//tmp_bep_probe:flaky"]])
        self.assertEqual((0.0, 0.044), (runs["//tmp_bep_probe:passes"][0]["start"],
                                        runs["//tmp_bep_probe:passes"][0]["seconds"]))
        self.assertTrue(all(x["start"] >= 0 for rs in runs.values() for x in rs))

    def test_a_sharded_tests_shards_and_its_slowest_cases_from_its_own_test_xml(self):
        # a planted log: a test of two shards, each shard's test.xml on this runner, and a cached test whose test.xml
        # stayed in the cache (not on this runner): its run kept, no start, no case
        with tempfile.TemporaryDirectory() as d:
            def xml(name, cases):
                path = os.path.join(d, name)
                with open(path, "w", encoding="utf-8") as f:
                    f.write('<testsuites><testsuite name="s">%s</testsuite></testsuites>' % "".join(
                        '<testcase classname="com.x.%s" name="%s" time="%s"><system-out>a secret</system-out>'
                        '</testcase>' % c for c in cases))
                return "file://" + path

            def result(label, shard, start_ms, ms, xml_uri, cached=False, attempt=1):
                ev = {"id": {"testResult": {"label": label, "run": 1, "shard": shard, "attempt": attempt}},
                      "testResult": {"testActionOutput": [{"name": "test.log", "uri": "file:///nowhere/test.log"},
                                                          {"name": "test.xml", "uri": xml_uri}],
                                     "testAttemptDurationMillis": str(ms), "status": "PASSED",
                                     "testAttemptStartMillisEpoch": str(start_ms)}}
                if cached:
                    ev["testResult"]["executionInfo"] = {"cachedRemotely": True}
                return json.dumps(ev)

            one = xml("one.xml", [("IslandTest", "slow()", "90.5"), ("IslandTest", "quick()", "1.25")])
            two = xml("two.xml", [("IslandTest", "slower()", "300"), ("IslandTest", "none()", "0")])
            log = os.path.join(d, "log.json")
            with open(log, "w", encoding="utf-8") as f:
                f.write("\n".join([
                    result("//c:island", 1, 1_000_000, 95_000, one),
                    result("//c:island", 2, 1_030_000, 305_000, two),
                    result("//c:island", 2, 1_400_000, 290_000, two, attempt=2),
                    result("//c:cached", 1, 5_000, 12_000, "file://" + os.path.join(d, "absent.xml"), cached=True),
                    '{"id":{"buildFinished":{}},"finished":{"exitCode":{"name":"SUCCESS"}}}']) + "\n")
            r = bep.read(log)
        self.assertEqual([(1, 1, 0.0, 95.0), (2, 1, 30.0, 305.0), (2, 2, 400.0, 290.0)],
                         [(x["shard"], x["attempt"], x["start"], x["seconds"]) for x in r["runs"]["//c:island"]])
        self.assertEqual([(None, True)], [(x["start"], x["cached"]) for x in r["runs"]["//c:cached"]])
        # the slowest first, a case of no time left out, nothing of the file but the names and times
        self.assertEqual({"//c:island": [["IslandTest#slower()", 300.0], ["IslandTest#slower() (attempt 2)", 300.0],
                                         ["IslandTest#slow()", 90.5], ["IslandTest#quick()", 1.25]]}, r["cases"])
        self.assertNotIn("secret", json.dumps(r))
        text = bep.summary(r)
        self.assertIn("`//c:island`: 1: 95, 2: 305, 2 (attempt 2): 290", text)
        self.assertIn("300.0 s `IslandTest#slower()` (`//c:island`)", text)

    def test_the_summary_names_each_kind_of_trouble(self):
        text = bep.summary(self.read("build_and_analysis.json"))
        for part in ("Bazel exited 1 (BUILD_FAILURE)", "//tmp_bep_probe:fails", "Did not build", "Did not analyse"):
            self.assertIn(part, text)
        text = bep.summary(self.read("skipped.json"))
        self.assertNotIn("Did not build", text)
        self.assertIn("1 skipped as incompatible", text)


# a night re-run once: its two attempts' starts
STARTS = {1: "2026-12-10T00:41:00Z", 2: "2026-12-10T02:00:00Z"}


def job(name, conclusion="success", attempt=1, test=True):
    """A job of the run, started in this attempt (a job a re-run did not run keeps its first start); a test job's
    results step runs, a build job's is skipped (gates-run.yml)."""
    return {"name": name, "conclusion": conclusion, "started_at": STARTS[attempt].replace(":00Z", ":30Z"),
            "steps": [{"name": night_report.RESULTS_STEP, "conclusion": "success" if test else "skipped"}]}


def bep_results(failed=(), flaky=(), tests=None, complete=True, exit_code=(3, "TESTS_FAILED")):
    """One attempt's results.json."""
    return {"complete": complete, "exit": {"code": exit_code[0], "name": exit_code[1]}, "failed": list(failed),
            "flaky": list(flaky), "not_built": [], "analysis_failed": [], "tests": tests or {}}


def res(failed=(), flaky=(), tests=None, complete=True, exit_code=(3, "TESTS_FAILED"), earlier=None):
    """A job's results by attempt, as night_report.read_results gives them: attempt 1's; or, with `earlier`, that as
    attempt 1's and these as attempt 2's."""
    r = bep_results(failed, flaky, tests, complete, exit_code)
    return {1: r} if earlier is None else {1: earlier, 2: r}


def tonight(jobs, results):
    return night_report.tonight(jobs, results, STARTS)


def judged(jobs, results, previous=None, run=1):
    """tonight() then compare(), with the run id main() sets between them."""
    r = tonight(jobs, results)
    r["run"] = run
    return night_report.compare(r, {} if previous is None else previous)


class Report(unittest.TestCase):
    def test_every_job_of_a_real_night_parses_to_a_family(self):
        for j in data("night_jobs.json"):
            parsed = night_report.parse_job(j["name"])
            if parsed is not None:
                self.assertIn(night_report.family_of(parsed[0], parsed[2]), night_report.FAMILIES, j["name"])

    def test_failed_tests_go_under_their_family_and_the_cloud_apart(self):
        r = tonight(
            [job("macos-early / shard-03: core 2 (macos)", "failure"), job("cloud / cloud_bigquery (linux)", "failure")],
            {("macos", "shard-03"): res(["//core:a_test"]), ("linux", "cloud_bigquery"): res(["//pct:pct_bigquery"])})
        self.assertEqual({"macos": ["//core:a_test"], "cloud": ["//pct:pct_bigquery"]}, r["failures"])
        self.assertTrue(r["complete"])

    def test_a_job_with_no_result_fails_closed(self):
        r = judged(
            [job("linux-arm / shard-14: x (linux-arm)", "failure"), job("linux-known-red / known_red (linux)")],
            {("linux", "known_red"): res(tests={"//a:known": {"status": "PASSED"}})})
        self.assertEqual("no result", r["jobs"][0]["why"])
        self.assertFalse(r["complete"])
        self.assertEqual([], r["ready"])
        self.assertTrue(r["to_do"])

    def test_a_green_test_job_with_no_whole_results_is_no_result(self):
        # the second audit of PR #188, S1: its results step, upload and the download never colour a job, so a green job
        # with no results.json may hide a flaky test; a build job owes none
        r = judged([job("linux / shard-01: a (linux)"), job("linux-early / shard-02: b (linux)"),
                    job("linux-build / product (linux)", test=False)],
                   {("linux", "shard-02"): res(exit_code=(0, "SUCCESS"), complete=False)})
        self.assertEqual(["linux / shard-01: a (linux)", "linux-early / shard-02: b (linux)"],
                         [j["name"] for j in r["jobs"]])
        self.assertEqual({"no result"}, {j["why"] for j in r["jobs"]})
        self.assertFalse(r["complete"])

    def test_a_red_job_whose_bazel_never_ran_is_no_result(self):
        # the same audit, S2: bep.py writes a results.json with no log at all (incomplete, no exit)
        nothing = bep.read(os.path.join(HERE, "testdata", "bep", "no-such-file.json"))
        r = judged([job("linux / shard-01: a (linux)", "failure"), job("linux-known-red / known_red (linux)")],
                   {("linux", "shard-01"): {1: nothing},
                    ("linux", "known_red"): res(tests={"//a:x": {"status": "PASSED"}})})
        self.assertEqual(["no result"], [j["why"] for j in r["jobs"]])
        self.assertEqual((False, []), (r["complete"], r["ready"]))

    def test_a_skipped_test_job_is_no_result_never_a_pass(self):
        r = tonight([job("windows / shard-02: z (windows)", "skipped")], {})
        self.assertEqual(("no result (skipped)", False), (r["jobs"][0]["why"], r["complete"]))

    def test_a_caller_that_failed_before_its_matrix_is_a_job_with_no_result(self):
        # the review of #176: a bare `macos` failing left the night "complete", and an entry ready to come off
        r = judged(
            [job("macos", "failure"), job("nightly green", "failure"), job("linux-known-red / known_red (linux)")],
            {("linux", "known_red"): res(tests={"//a:x": {"status": "PASSED"}})})
        self.assertEqual([("macos", "macos", "no result")], [(j["name"], j["family"], j["why"]) for j in r["jobs"]])
        self.assertEqual((False, []), (r["complete"], r["ready"]))

    def test_a_failure_naming_no_test_says_bazels_exit_and_nothing_else_reaches_the_text(self):
        r = tonight([job("windows / shard-02: z (windows)", "failure")],
                                 {("windows", "shard-02"): res(["@everyone <b>"], exit_code=(1, "BUILD_FAILURE"))})
        self.assertEqual(("no test named (Bazel exited 1 BUILD_FAILURE)", {}), (r["jobs"][0]["why"], r["failures"]))
        r["run"] = 1
        night_report.compare(r, {})
        r.update(attempt=1, previous=None)
        self.assertNotIn("@everyone", night_report.summary(r, "u"))

    def test_new_and_still_red_against_the_previous_night(self):
        r = {"failures": {"macos": ["//a:new", "//a:old"]}, "earlier_failed": {}, "flaky": {}, "jobs": [], "known": {},
             "complete": True, "run": 9}
        night_report.compare(r, {"failures": {"macos": ["//a:old"], "windows": ["//a:gone"]}})
        self.assertEqual(({"macos": ["//a:new"]}, {"macos": ["//a:old"]}), (r["new"], r["still"]))
        r2 = night_report.compare(dict(r), None)
        self.assertIsNone(r2["new"])

    def test_a_known_red_that_passed_is_ready_and_flaky_or_failed_is_not(self):
        jobs = [job("linux-known-red / known_red (linux)"), job("cloud-known-red / cloud_bigquery_known_red (linux)")]
        results = {("linux", "known_red"): res(["//a:z"], tests={"//a:x": {"status": "PASSED"},
                                                                 "//a:y": {"status": "FLAKY"},
                                                                 "//a:z": {"status": "FAILED"}}),
                   ("linux", "cloud_bigquery_known_red"): res(tests={"//b:q": {"status": "PASSED"}})}
        r = judged(jobs, results)
        self.assertEqual(["//a:x", "//b:q"], r["ready"])
        self.assertEqual({"//a:x": "passed", "//a:y": "flaky", "//a:z": "failed", "//b:q": "passed"}, r["known"])
        # a flaky known red is told as every flaky test is (the final audit of PR #188: it read "still failing")
        self.assertEqual(({}, [], {"linux": ["//a:y"]}), (r["failures"], r["jobs"], r["flaky"]))

    def test_a_failure_on_an_earlier_attempt_is_told_though_the_job_passed(self):
        r = judged([job("linux / shard-01: a (linux)", attempt=2)],
                   {("linux", "shard-01"): res(exit_code=(0, "SUCCESS"), earlier=bep_results(["//a:hid"]))})
        self.assertEqual(({"linux": ["//a:hid"]}, {}, True), (r["earlier_failed"], r["failures"], r["to_do"]))

    def test_a_flaky_test_on_an_earlier_attempt_is_told(self):
        # the audit of PR #188, its finding 6: only the last attempt's flaky tests were read
        r = judged([job("linux / shard-01: a (linux)", attempt=2)],
                   {("linux", "shard-01"): res(exit_code=(0, "SUCCESS"), earlier=bep_results(flaky=["//a:f"]))})
        self.assertEqual({"linux": ["//a:f"]}, r["flaky"])

    def test_a_known_red_that_passed_only_on_a_rerun_is_flaky_never_ready(self):
        # its finding 7: a known red failing on the attempt before is no earlier failure (it is known to fail); the
        # final audit: passing on the rerun alone makes it flaky, not ready to come off
        r = judged([job("linux-known-red / known_red (linux)", attempt=2)],
                   {("linux", "known_red"): res(tests={"//a:x": {"status": "PASSED"}},
                                                earlier=bep_results(["//a:x"], tests={"//a:x": {"status": "FAILED"}}))})
        self.assertEqual(({}, [], {"linux": ["//a:x"]}, "flaky"),
                         (r["earlier_failed"], r["ready"], r["flaky"], r["known"]["//a:x"]))

    def test_a_known_red_job_bazel_did_not_finish_judging_is_no_result(self):
        # the final audit: a dead cache (exit 34) cuts the known reds with no status; the job stays green
        # (continue-on-error), so only its results can say it judged nothing
        dead = bep.read(os.path.join(HERE, "testdata", "bep", "dead_cache.json"))
        r = judged([job("linux-known-red / known_red (linux)")], {("linux", "known_red"): {1: dead}})
        self.assertEqual((["no result"], False, [], True),
                         ([j["why"] for j in r["jobs"]], r["complete"], r["ready"], r["to_do"]))
        self.assertEqual({"no result"}, set(r["known"].values()))

    def test_an_empty_quarantine_is_a_quiet_night(self):
        # the quarantine stays, normally empty (the user, 2026-12-10): Bazel exits 4 on a suite with no test, and the
        # night has nothing to do
        empty = bep.read(os.path.join(HERE, "testdata", "bep", "no_tests.json"))
        self.assertEqual({"code": 4, "name": "NO_TESTS_FOUND"}, empty["exit"])
        r = judged([job("linux-known-red / known_red (linux)"),
                    job("cloud-known-red / cloud_bigquery_known_red (linux)")],
                   {("linux", "known_red"): {1: empty}, ("linux", "cloud_bigquery_known_red"): {1: empty}})
        self.assertEqual(([], True, {}, False), (r["jobs"], r["complete"], r["known"], r["to_do"]))

    def test_a_failure_on_every_attempt_is_tonights_never_a_hidden_one(self):
        # the final audit: a job re-run that failed again named its test as failing "on an earlier attempt of a job
        # that later passed"; an earlier attempt names only what the last did not
        r = judged([job("linux / shard-01: a (linux)", "failure", attempt=2)],
                   {("linux", "shard-01"): res(["//a:t"], earlier=bep_results(["//a:t", "//a:other"]))})
        self.assertEqual(({"linux": ["//a:t"]}, {"linux": ["//a:other"]}), (r["failures"], r["earlier_failed"]))
        r.update(attempt=2, previous=None)
        self.assertNotIn("later passed", night_report.summary(r, "u"))

    def test_the_known_red_callers_are_linux_and_the_cloud(self):
        self.assertEqual(("linux", "cloud"), (night_report.family_of("linux-known-red", None),
                                              night_report.family_of("cloud-known-red", None)))

    def test_a_job_a_rerun_ran_is_read_from_that_attempt_alone(self):
        # its finding 8: attempt 2 re-ran the job and lost its runner; attempt 1's results describe nothing of it
        r = judged([job("linux / shard-01: a (linux)", "failure", attempt=2),
                    job("linux-known-red / known_red (linux)", attempt=2)],
                   {("linux", "shard-01"): {1: bep_results(exit_code=(34, "REMOTE_ERROR"))},
                    ("linux", "known_red"): {1: bep_results(tests={"//a:x": {"status": "PASSED"}})}})
        self.assertEqual(["no result", "no result"], [j["why"] for j in r["jobs"]])
        self.assertEqual((False, []), (r["complete"], r["ready"]))

    def test_a_job_a_rerun_did_not_run_is_read_from_its_own_attempt(self):
        r = judged([job("linux / shard-01: a (linux)", attempt=1)], {("linux", "shard-01"): res(exit_code=(0, "SUCCESS"))})
        self.assertEqual(([], True), (r["jobs"], r["complete"]))
        self.assertEqual(1, night_report.own_attempt(job("x", attempt=1), STARTS))
        self.assertEqual(2, night_report.own_attempt(job("x", attempt=2), STARTS))
        self.assertIsNone(night_report.own_attempt({"name": "x", "started_at": None}, STARTS))

    def test_every_flaky_test_is_told_with_its_recent_nights(self):
        r = tonight([job("macos / shard-01: a (macos)")], {("macos", "shard-01"): res(flaky=["//a:f"])})
        r["run"] = 30
        previous = {"night_runs": list(range(19, 30)), "flaky_seen": {"//a:f": [19, 25, 29], "//a:old": [19]}}
        night_report.compare(r, previous)
        # the window is the last 10 nights, this one included: 19 has left it
        self.assertEqual(list(range(21, 31)), r["night_runs"])
        self.assertEqual({"//a:f": [25, 29, 30]}, r["flaky_seen"])
        self.assertEqual(({"macos": ["//a:f"]}, True), (r["flaky"], r["to_do"]))
        r.update(attempt=1, previous=None)
        self.assertIn("`//a:f` (3)", night_report.summary(r, "u"))

    def test_a_green_night_has_nothing_to_do(self):
        r = tonight([job("linux / shard-01: a (linux)")], {("linux", "shard-01"): res(exit_code=(0, "SUCCESS"))})
        r["run"] = 1
        self.assertFalse(night_report.compare(r, {})["to_do"])

    def test_results_are_read_by_job_and_attempt(self):
        with tempfile.TemporaryDirectory() as d:
            def put(name, payload):
                os.makedirs(os.path.join(d, name))
                with open(os.path.join(d, name, "results.json"), "w") as f:
                    f.write(payload)
            put("results=linux=shard-01=1", json.dumps({"failed": ["//a:t"], "complete": True}))
            put("results=linux=shard-01=2", json.dumps({"failed": [], "complete": True}))
            put("results=macos=shard-02=1", "not json")
            put("failed=linux=shard-01", "{}")
            got = night_report.read_results(d)
        self.assertEqual({("linux", "shard-01"), ("macos", "shard-02")}, set(got))
        self.assertEqual((["//a:t"], []), (got[("linux", "shard-01")][1]["failed"], got[("linux", "shard-01")][2]["failed"]))
        self.assertEqual({1: None}, got[("macos", "shard-02")])

    def test_the_previous_report_is_read_from_its_zip_by_name(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("night-report.json", json.dumps({"failures": {}}))
            z.writestr("../../evil", "x")
        prev = dict(RUNS["schedule_main"], id=5, created_at="2026-12-09T06:41:00Z")
        gh = FakeGitHub({
            "repos/o/r/actions/workflows/nightly.yml/runs?branch=main&event=schedule&status=completed&per_page=30":
                {"workflow_runs": [prev]},
            "repos/o/r/actions/workflows/nightly.yml/runs?branch=main&event=workflow_dispatch&status=completed&per_page=30":
                {"workflow_runs": []},
            "repos/o/r/actions/runs/5/jobs?per_page=50&page=1": {"jobs": [{"name": "linux / a (linux)", "started_at": "t",
                                                                          "conclusion": "success"}]},
            "repos/o/r/actions/runs/5/artifacts?name=night-report": {"artifacts": [{"id": 8, "created_at": "t"}]},
            "repos/o/r/actions/artifacts/8/zip": buf.getvalue()})
        got_run, report, why = night_report.read_previous(gh, REPO_ID, 9, "2026-12-10T06:41:00Z")
        self.assertEqual((5, {"failures": {}}, None), (got_run["id"], report, why))


def issue(number, title="nightly", login="github-actions[bot]", kind="Bot", labels=("nightly",)):
    return {"number": number, "title": title, "user": {"login": login, "type": kind},
            "labels": [{"name": l} for l in labels]}


ISSUES = "repos/o/r/issues?state=open&creator=github-actions[bot]&per_page=100"


class Tell(unittest.TestCase):
    def test_the_issue_is_the_bots_never_anyone_elses(self):
        gh = FakeGitHub({ISSUES: [issue(3, login="someone", kind="User"), issue(4, login="github-actions[bot]", kind="User"),
                                  issue(5, title="something else", labels=())]})
        self.assertIsNone(night_tell.find_issue(gh))
        gh = FakeGitHub({ISSUES: [issue(5, labels=()), issue(7), issue(9, title="nightly: red", labels=())]})
        self.assertEqual(7, night_tell.find_issue(gh))
        gh = FakeGitHub({ISSUES: [issue(9, title="nightly: red", labels=())]})
        self.assertEqual(9, night_tell.find_issue(gh))

    def test_the_bots_issue_is_found_by_its_title_when_its_label_was_dropped(self):
        gh = FakeGitHub({ISSUES: [issue(3, login="someone", kind="User"), issue(8, labels=())]})
        self.assertEqual(8, night_tell.find_issue(gh))

    def test_the_issue_is_kept_when_the_prs_cannot_be_told(self):
        # the review of #176: a 404 from compare (a force push) ended the job before the issue
        gh = FakeGitHub({ISSUES: [issue(7)], ("POST", "repos/o/r/issues/7/comments"): {}})
        now = datetime.datetime(2026, 12, 9, 7, 0, tzinfo=datetime.timezone.utc)
        said, what = night_tell.tell(gh, REPO_ID, dict(self.report(), to_do=True), "s", "u", now)
        self.assertIn("could not be told", said)
        self.assertEqual("issue #7: something to do", what)
        self.assertIn("could not be told", gh.calls[-1][3]["body"])

    def test_the_issue_opens_with_something_to_do_and_closes_with_nothing(self):
        gh = FakeGitHub({ISSUES: [], ("POST", "repos/o/r/issues"): {"number": 11}})
        self.assertEqual("issue #11 opened", night_tell.keep_issue(gh, {"to_do": True}, "s")[0])
        self.assertEqual(["nightly"], gh.calls[-1][3]["labels"])
        gh = FakeGitHub({ISSUES: [issue(7)], ("POST", "repos/o/r/issues/7/comments"): {}, ("PATCH", "repos/o/r/issues/7"): {}})
        night_tell.keep_issue(gh, {"to_do": False}, "s")
        self.assertEqual({"state": "closed"}, gh.calls[-1][3])

    def merged(self):
        m = data("merged.json")
        answers = {"repos/o/r/compare/%s...%s" % (m["compare"]["base"], m["compare"]["head"]):
                   dict(m["compare"], status="ahead")}
        for sha, pulls in m["pulls"].items():
            answers["repos/o/r/commits/%s/pulls" % sha] = pulls
        return m, answers

    def test_the_prs_merged_between_two_nights(self):
        m, answers = self.merged()
        prs, why = night_tell.merged_prs(FakeGitHub(answers), REPO_ID, m["compare"]["base"], m["compare"]["head"])
        self.assertEqual(([172, 173], None), (prs, why))

    def test_a_pr_merged_elsewhere_or_outside_the_range_is_not_told(self):
        m, answers = self.merged()
        for sha in m["pulls"]:
            answers["repos/o/r/commits/%s/pulls" % sha] = [
                dict(p, base={"ref": "main", "repo": {"id": 1}}) for p in m["pulls"][sha]]
        self.assertEqual([], night_tell.merged_prs(FakeGitHub(answers), REPO_ID, m["compare"]["base"], m["compare"]["head"])[0])
        cmp_key = "repos/o/r/compare/%s...%s" % (m["compare"]["base"], m["compare"]["head"])
        answers[cmp_key] = dict(m["compare"], status="diverged")
        self.assertIsNone(night_tell.merged_prs(FakeGitHub(answers), REPO_ID, m["compare"]["base"], m["compare"]["head"])[0])

    def report(self, created="2026-12-09T06:41:00Z"):
        m = data("merged.json")
        return {"run": 42, "sha": m["compare"]["head"], "new": {"macos": ["//core:a_test"]},
                "previous": {"run": 41, "sha": m["compare"]["base"], "created_at": created}}

    def test_each_pr_is_told_once_with_labels_and_a_link_only(self):
        _, answers = self.merged()
        for pr in (172, 173):
            answers["repos/o/r/issues/%d/comments?per_page=100&page=1" % pr] = []
            answers[("POST", "repos/o/r/issues/%d/comments" % pr)] = {}
        answers["repos/o/r/issues/173/comments?per_page=100&page=1"] = [
            {"user": {"login": "github-actions[bot]", "type": "Bot"}, "body": "<!-- nightly-run:42 --> said"}]
        gh = FakeGitHub(answers)
        now = datetime.datetime(2026, 12, 10, 7, 0, tzinfo=datetime.timezone.utc)
        said, told = night_tell.tell_prs(gh, REPO_ID, self.report(), "https://run", now)
        self.assertEqual([172], told)
        body = [c[3]["body"] for c in gh.calls if c[0] == "POST"][0]
        self.assertIn("`//core:a_test`", body)
        self.assertIn("<!-- nightly-run:42 -->", body)

    def test_no_pr_is_told_when_the_previous_night_is_old_or_unknown(self):
        now = datetime.datetime(2026, 12, 20, tzinfo=datetime.timezone.utc)
        self.assertEqual([], night_tell.tell_prs(FakeGitHub({}), REPO_ID, self.report(), "u", now)[1])
        self.assertEqual([], night_tell.tell_prs(FakeGitHub({}), REPO_ID, dict(self.report(), previous=None), "u", now)[1])


class Rerun(unittest.TestCase):
    """The re-run rule from facts alone (CI where Bazel judges, PR 2): real jobs of real runs, as GitHub's API gave them
    (testdata/rerun_jobs.json, trimmed to the fields read; `run` and `id` say whose), with Bazel's own event logs
    (testdata/bep/) or a job's own results.json. A case that never happened is the nearest real record changed in the
    fields the test names."""

    RUN = dict(RUNS["schedule_main"], run_attempt=1, conclusion="failure")
    DATA = data("rerun_jobs.json")
    # the PR shard whose Bazel step failed a test (run 48619222675), and its own results.json
    SHARD16 = DATA["results"]["results=linux=shard-16=1"]
    # THE WAREHOUSE JOB'S TWO STEPS AFTER ITS TESTS (gates-run.yml; CI where Bazel judges, PR 6's audit, 2026-12-11, its
    # S1): steps of their own, named `bazel ...`, so each is judged by its recorded exit (test_the_steps_it_names_are_
    # gates_runs holds them to the workflow)
    LAUNCH_STEP = "bazel run //warehouse:serve, the launch check"
    WHEEL_STEP = "bazel build //python:wheel, the wheel the job keeps"

    def job(self, case, **change):
        return dict(self.DATA["jobs"][case], **change)

    def warehouse(self, failed):
        """The macOS warehouse job of run 48541363056 (whose images step was cut at 70 minutes) as gates-run.yml runs it
        since PR 6's audit: its images step and its test step green, then its launch check and its wheel build, `failed`
        the step that failed, the test step itself or one after it (none ever did: the record changed in those steps).
        A step after the one that failed is skipped."""
        job = self.job("step_timeout")
        order = [rerun.IMAGES_STEP, "bazel test warehouse", self.LAUNCH_STEP, self.WHEEL_STEP]
        times = ["2026-12-10T12:02:32Z", "2026-12-10T12:10:00Z", "2026-12-10T12:20:00Z", "2026-12-10T12:20:30Z",
                 "2026-12-10T12:21:00Z"]
        state = {}
        for name in order:
            ran = "failure" not in state.values()
            state[name] = ("failure" if name == failed else "success") if ran else "skipped"
        steps = []
        for s in job["steps"]:
            if s["name"] in state:
                i = order.index(s["name"])
                s = dict(s, conclusion=state[s["name"]], started_at=times[i], completed_at=times[i + 1])
            # the two new steps after the test step (number 20)
            steps.append(dict(s, number=s["number"] + 2) if s["number"] > 20 else s)
        for i, name in enumerate((self.LAUNCH_STEP, self.WHEEL_STEP)):
            steps.append({"name": name, "number": 21 + i, "status": "completed", "conclusion": state[name],
                          "started_at": times[2 + i], "completed_at": times[3 + i]})
        return dict(job, steps=steps)

    def log(self, name):
        return bep.read(os.path.join(HERE, "testdata", "bep", name))

    def verdict(self, case, results=None, **change):
        return rerun.judge(self.job(case, **change), results)[0]

    def cut(self, name):
        """bep.py's results of Bazel's event log `name`, cut before its last event, as a killed Bazel leaves it."""
        with open(os.path.join(HERE, "testdata", "bep", name), encoding="utf-8") as f:
            text = f.read()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "log.json")
            with open(path, "w", encoding="utf-8") as f:
                f.write(text[: text.index('{"id":{"buildFinished"')])
            return bep.read(path)

    def hung(self, case, **change):
        """The job with its first failed step's start moved back 70 minutes: no test step was ever cut by its timeout."""
        job = self.job(case, **change)
        step = [s for s in job["steps"] if s["conclusion"] == "failure"][0]
        start = datetime.datetime.strptime(step["completed_at"], "%Y-%m-%dT%H:%M:%SZ") - datetime.timedelta(minutes=70)
        job["steps"] = [dict(s, started_at=start.strftime("%Y-%m-%dT%H:%M:%SZ")) if s is step else s for s in job["steps"]]
        return job

    def test_a_failed_test_is_never_rerun(self):
        self.assertEqual(("other", "a test failed: //datacube:desk_model_test"),
                         rerun.judge(self.job("test_failed"), self.SHARD16))
        for name in ("pass_fail_flaky.json", "timeout.json"):  # FAILED; TIMEOUT
            self.assertEqual("other", self.verdict("test_failed", self.log(name)), name)
        # whatever else the job shows: a lost runner (the trial night's macOS image build), a step cut by its timeout
        self.assertEqual("other", self.verdict("runner_lost", self.SHARD16))
        self.assertEqual("other", rerun.judge(self.hung("test_failed"), self.cut("pass_fail_flaky.json"))[0])

    def test_bazels_own_infrastructure_exit_is_rerun_and_no_other(self):
        # the shard's step results, with each event log Bazel wrote: an unreachable cache at the start, exit 34
        self.assertEqual(("infrastructure", "Bazel exited 34 REMOTE_ERROR"),
                         rerun.judge(self.job("test_failed"), self.log("dead_cache.json")))
        # no test to run (4); every test passed and the step failed after it (0: the warehouse's launch check and wheel
        # build, in the test step until PR 6's audit, 2026-12-11, steps of their own since, below)
        for name in ("no_tests.json", "all_pass.json"):
            self.assertEqual("other", self.verdict("test_failed", self.log(name)), name)

    def test_a_test_step_without_bazels_verdict_is_never_rerun_but_cut_by_its_timeout(self):
        # no results.json at all (the reader or its upload failed); an event log with no end, 46 s in
        self.assertEqual(("other", "'bazel test shard-16' failed and left no results.json"),
                         rerun.judge(self.job("test_failed"), None))
        self.assertEqual("other", self.verdict("test_failed", self.cut("all_pass.json")))
        # the same log, the step having run its whole 70 minutes: a hung step, but a cloud job's
        self.assertEqual("infrastructure", rerun.judge(self.hung("test_failed"), self.cut("all_pass.json"))[0])
        cloud = self.hung("test_failed", name="cloud / cloud_snowflake (linux)")
        self.assertEqual(("other", "a cloud job cut by its timeout ('bazel test shard-16')"),
                         rerun.judge(cloud, self.cut("all_pass.json")))
        # Bazel's own verdict, reached in time, stands
        self.assertEqual("other", rerun.judge(self.hung("test_failed"), self.log("no_tests.json"))[0])

    def test_a_job_cut_by_its_timeout_is_never_a_cloud_jobs_rerun(self):
        # GitHub's own `timed_out`, read before a step left unfinished: the trial night's lost macOS runner, its
        # conclusion changed (no job ever timed out), and the same as a cloud job (its name changed too)
        self.assertEqual(("infrastructure", "cut by its timeout"),
                         rerun.judge(self.job("runner_lost", conclusion="timed_out"), None))
        self.assertEqual(("other", "a cloud job cut by its timeout"),
                         rerun.judge(self.job("runner_lost", conclusion="timed_out", name="cloud / cloud_bigquery (linux)"),
                                     None))

    def test_no_runner_or_a_lost_one_is_infrastructure(self):
        # a macOS job no runner took (run 46980652726: cancelled, no step); the trial night's macOS image build, its
        # runner lost 45 minutes in (run 48151257590: a step left in progress)
        self.assertEqual(("infrastructure", "no runner took it"), rerun.judge(self.job("no_runner"), None))
        self.assertEqual(("infrastructure", "the runner was lost during 'bazel build image_engine'"),
                         rerun.judge(self.job("runner_lost"), None))
        # a runner lost before GitHub recorded any step (run 44934091022: a runner, no step, `failure`)
        self.assertEqual(("infrastructure", "the runner was lost before its first step"),
                         rerun.judge(self.job("runner_lost_first"), None))
        # no runner, no step, and not cancelled: a workflow that could not start (its conclusion changed)
        self.assertEqual("other", self.verdict("no_runner", conclusion="failure"))

    def test_a_bazel_step_cut_by_its_timeout_is_infrastructure(self):
        # the macOS warehouse's image build, its step `failure` after its whole 70 minutes (run 48541363056): GitHub's
        # step results say nothing more; its test step never ran, so its results.json says only that
        self.assertEqual(("infrastructure",
                          "'the warehouse lane's three native images, built before its tests' was cut by its timeout"),
                         rerun.judge(self.job("step_timeout"), self.log("no-such-file.json")))

    def test_a_build_step_is_judged_by_its_recorded_exit(self):
        # a night's build of the PCT generators (run 48341949481), which its log says exited 34 (BuildBuddy unreachable
        # at the start, which .bazelrc's fallback now prevents): with that exit recorded, as lane-flags.sh's bazel_exit
        # now does, it is infrastructure; any other exit is the code's; with none, nothing says why
        self.assertEqual(("infrastructure", "Bazel exited 34 in 'bazel build generators_pct_edge_more'"),
                         rerun.judge(self.job("build_failed"), None, 34))
        self.assertEqual("other", rerun.judge(self.job("build_failed"), None, 1)[0])
        self.assertEqual(("other", "'bazel build generators_pct_edge_more' failed and recorded no Bazel exit"),
                         rerun.judge(self.job("build_failed"), None))
        # the warehouse's image build cut at 70 minutes records none; one that recorded Bazel's own exit was not cut
        self.assertEqual("other", rerun.judge(self.job("step_timeout"), self.log("no-such-file.json"), 1)[0])
        # nor one that recorded INTERRUPTED (8), Bazel stopped from outside, as the test step's rule reads it: cut, and
        # judged before its exit
        self.assertEqual(("infrastructure",
                          "'the warehouse lane's three native images, built before its tests' was cut by its timeout"),
                         rerun.judge(self.job("step_timeout"), self.log("no-such-file.json"), 8))

    def test_the_warehouses_steps_after_its_tests_are_judged_by_their_recorded_exits(self):
        # PR 6's audit (2026-12-11, S1): where no images step runs, the launch check's `bazel run` downloads the
        # server's image and the wheel build the 78 MB wheel, after green tests. Each a step of its own, Bazel's own
        # infrastructure exit (39: the cache evicted what it was to send), recorded, reruns the job; any other exit (the
        # server not refusing, a wheel that does not build), or none, is a person's
        green = self.log("all_pass.json")
        for name in (self.LAUNCH_STEP, self.WHEEL_STEP):
            job = self.warehouse(name)
            self.assertEqual(("infrastructure", "Bazel exited 39 in '%s'" % name), rerun.judge(job, green, 39))
            self.assertEqual(("other", "Bazel exited 1 in '%s'" % name), rerun.judge(job, green, 1))
            self.assertEqual(("other", "'%s' failed and recorded no Bazel exit" % name), rerun.judge(job, green))
            # the whole road: the job's `exit=` artifact read with its results, and the run rerun
            judged = rerun.judge_run([job, self.job("aggregator")], {("macos", "warehouse"): {1: green}}, 1,
                                     {("macos", "warehouse"): {1: 39}})
            self.assertEqual((True, "every failure is infrastructure (1 job(s))"),
                             rerun.decide(self.RUN, REPO_ID, {n: v for n, (v, _) in judged.items()}))
        # inside the test step, as until then, the same exit after green tests was never rerun (the test step judged by
        # its results.json alone, which says Bazel exited 0)
        self.assertEqual(("other", "Bazel exited 0 SUCCESS"), rerun.judge(self.warehouse("bazel test warehouse"), green, 39))
        # a failed test still is never rerun: the steps after it are skipped, and the tests decide before any exit
        failed = self.warehouse("bazel test warehouse")
        self.assertEqual(["skipped", "skipped"],
                         [s["conclusion"] for s in failed["steps"] if s["name"] in (self.LAUNCH_STEP, self.WHEEL_STEP)])
        for exit_code in (None, 39):
            self.assertEqual("other", rerun.judge(failed, self.log("pass_fail_flaky.json"), exit_code)[0])

    def test_the_late_shards_analysis_records_its_exit_as_a_build_does(self):
        # the PR shard of run 48619222675, its analysis failed (its conclusion changed: none ever did), with the exit
        # its step now records (`|| bazel_exit $?`)
        job = self.job("test_failed")
        job["steps"] = [dict(s, conclusion="failure") if s["name"] == rerun.ANALYSIS_STEP else s for s in job["steps"]]
        self.assertEqual(("infrastructure", "Bazel exited 34 in '%s'" % rerun.ANALYSIS_STEP), rerun.judge(job, None, 34))
        self.assertEqual("other", rerun.judge(job, None, 1)[0])
        self.assertEqual("other", rerun.judge(job, None)[0])

    def test_the_wait_for_the_build_stage_is_infrastructure_only_beside_a_failed_stage_job(self):
        # the PR shard of run 48619222675, its wait for the build stage failed (its conclusion changed: none ever did)
        job = self.job("test_failed")
        job["steps"] = [dict(s, conclusion="failure") if s["name"] == rerun.WAIT_STEP else s for s in job["steps"]]
        # no job of its stage failed: the shard's own trouble (stage_wait.py's stale map, the stage unread)
        self.assertEqual(("other", "'wait for the build stage' failed, and no job of its stage did"),
                         rerun.judge(job, None, None, [job, self.job("aggregator")]))
        # every job of its stage succeeded (the night's generators build, its conclusion changed): the shard's own, too
        self.assertEqual("other", rerun.judge(job, None, None, [job, self.job("build_failed", conclusion="success")])[0])
        # a job of its stage (`linux-build / ...`, the night's generators build) failed too: that job's verdict decides
        self.assertEqual("infrastructure", rerun.judge(job, None, None, [job, self.job("build_failed")])[0])
        # the wait ran out its own 60 minutes (its start moved back 60m10s: none ever did) beside a stage job that
        # succeeded: a stage that built for longer, cut
        wait = [s for s in job["steps"] if s["name"] == rerun.WAIT_STEP][0]
        end = datetime.datetime.strptime(wait["completed_at"], "%Y-%m-%dT%H:%M:%SZ")
        start = (end - datetime.timedelta(minutes=60, seconds=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
        job["steps"] = [dict(s, started_at=start) if s is wait else s for s in job["steps"]]
        self.assertEqual(("infrastructure", "'wait for the build stage' was cut by its timeout"),
                         rerun.judge(job, None, None, [job, self.job("build_failed", conclusion="success")]))
        judged = rerun.judge_run([job, self.job("build_failed")], {}, 1)
        self.assertEqual(["infrastructure", "other"], sorted(v for v, _ in judged.values()))

    def test_a_step_outside_bazel_is_infrastructure_and_another_jobs_own_step_is_not(self):
        # a cloud group's credentials (run 48180468834); the test logs' upload after a green Bazel step, the artifact
        # service timing out (run 43685513764); the shrink-only check's own step (run 48613691879)
        self.assertEqual("infrastructure", self.verdict("setup_failed"))
        self.assertEqual("infrastructure", self.verdict("upload_failed"))
        self.assertEqual(("other", "'Run set -euo pipefail' failed"), rerun.judge(self.job("own_step_failed"), None))

    def test_every_failure_infrastructure_reruns_once(self):
        jobs = [self.job(c) for c in ("upload_failed", "runner_lost", "no_runner", "aggregator")]
        judged = rerun.judge_run(jobs, {}, 1)
        # the aggregator is not judged
        self.assertEqual(["macos / sdlc (macos)", "macos / warehouse (macos)", "macos-build / image_engine (macos)"],
                         sorted(judged))
        verdicts = {n: v for n, (v, _) in judged.items()}
        self.assertEqual((True, "every failure is infrastructure (3 job(s))"), rerun.decide(self.RUN, REPO_ID, verdicts))
        self.assertFalse(rerun.decide(dict(self.RUN, run_attempt=2), REPO_ID, verdicts)[0])
        judged = rerun.judge_run(jobs + [self.job("test_failed")], {("linux", "shard-16"): {1: self.SHARD16}}, 1)
        self.assertEqual((False, "1 failure(s) are not infrastructure"),
                         rerun.decide(self.RUN, REPO_ID, {n: v for n, (v, _) in judged.items()}))

    def test_a_forks_run_is_never_rerun(self):
        fork = dict(RUNS["fork_as_night"], run_attempt=1, conclusion="failure")
        self.assertFalse(rerun.decide(fork, REPO_ID, {"a": "infrastructure"})[0])

    def test_the_run_is_read_with_its_results_and_rerun(self):
        def run(results, jobs=("test_failed", "aggregator"), exit_text=None):
            with tempfile.TemporaryDirectory() as d:
                os.makedirs(os.path.join(d, "results=linux=shard-16=1"))
                with open(os.path.join(d, "results=linux=shard-16=1", "results.json"), "w", encoding="utf-8") as f:
                    json.dump(results, f)
                if exit_text is not None:
                    # the night's generators build's own `exit=` artifact, as auto-rerun.yml downloads it
                    os.makedirs(os.path.join(d, "exit=linux=generators_pct_edge_more=1"))
                    with open(os.path.join(d, "exit=linux=generators_pct_edge_more=1", rerun.EXIT_FILE), "w") as f:
                        f.write(exit_text)
                gh = FakeGitHub({"repos/o/r/actions/runs/7": dict(self.RUN, id=7),
                                 "repos/o/r/actions/runs/7/attempts/1/jobs?per_page=50&page=1":
                                     {"jobs": [self.job(c) for c in jobs]},
                                 ("POST", "repos/o/r/actions/runs/7/rerun-failed-jobs"): {}})
                with mock.patch.object(github.GitHub, "from_env", return_value=gh), \
                        mock.patch.dict(os.environ, {"GITHUB_REPOSITORY_ID": str(REPO_ID)}), \
                        contextlib.redirect_stdout(io.StringIO()) as out:
                    rerun.main(7, d, False)
            return [c[1] for c in gh.calls if c[0] == "POST"], out.getvalue()
        self.assertEqual(["repos/o/r/actions/runs/7/rerun-failed-jobs"], run(self.log("dead_cache.json"))[0])
        posts, said = run(self.SHARD16)
        self.assertEqual([], posts)
        self.assertIn("other: 'linux / shard-16: datacube 12, ui 6, checks 3 (linux)' (a test failed", said)
        # a build job, read with its recorded exit: 34 reruns the run; with none, a person
        builds = ("build_failed", "aggregator")
        self.assertEqual(["repos/o/r/actions/runs/7/rerun-failed-jobs"], run(self.SHARD16, builds, "34\n")[0])
        posts, said = run(self.SHARD16, builds)
        self.assertEqual([], posts)
        self.assertIn("recorded no Bazel exit", said)

    def test_a_build_steps_exit_is_read_from_its_artifact(self):
        with tempfile.TemporaryDirectory() as d:
            for name, text in (("exit=linux=generators_pct_edge_more=1", "34\n"), ("exit=linux=image_engine=1", "x"),
                               ("exit=linux=image_engine=2", "39"), ("results=linux=shard-16=1", "1")):
                os.makedirs(os.path.join(d, name))
                with open(os.path.join(d, name, rerun.EXIT_FILE), "w", encoding="utf-8") as f:
                    f.write(text)
            exits = rerun.read_exits(d)
        # a file that is not a whole number is no recorded exit; a results= folder is not an exit
        self.assertEqual({("linux", "generators_pct_edge_more"): {1: 34}, ("linux", "image_engine"): {2: 39}}, exits)
        self.assertEqual({"linux-build / generators_pct_edge_more (linux)":
                          ("infrastructure", "Bazel exited 34 in 'bazel build generators_pct_edge_more'")},
                         rerun.judge_run([self.job("build_failed")], {}, 1, exits))

    def test_the_steps_it_names_are_gates_runs(self):
        # GitHub's step results carry a step's name, never what it runs or its timeout: every step of gates-run.yml that
        # runs Bazel is one the rule knows, with its timeout-minutes (the caller's step-timeout: its default, the least)
        with open(os.path.join(HERE, "..", "..", ".github", "workflows", "gates-run.yml"), encoding="utf-8") as f:
            wf = yaml.safe_load(f)
        steps = wf["jobs"]["lanes"]["steps"]
        default = wf[True]["workflow_call"]["inputs"]["step-timeout"]["default"]
        named = {rerun.ANALYSIS_STEP, rerun.IMAGES_STEP, rerun.WAIT_STEP, night_report.RESULTS_STEP}
        self.assertTrue(named <= {s.get("name") for s in steps})
        bazel = [s for s in steps if re.search(r"(^|[\s(])bazel (build|test|run|query) ", s.get("run", ""), re.M)]
        # 4 until the warehouse's launch check and wheel build left its test step for steps of their own (CI where Bazel
        # judges, PR 6's audit, 2026-12-11, its S1: an infrastructure exit from them after green tests was never rerun)
        self.assertEqual(6, len(bazel))
        # THE TEST STEP RUNS NO BAZEL COMMAND AFTER ITS TESTS: it is judged by its results.json alone, which a command
        # after `bazel test` would not change; the warehouse's two such commands are the steps after it, in order
        test = [s for s in steps if s.get("name", "").startswith(rerun.BAZEL_STEP + "${{ matrix.lane.cmd }}")]
        self.assertEqual(1, len(test))
        lines = [l.strip() for l in test[0]["run"].splitlines() if l.strip() and not l.strip().startswith("#")]
        after = lines[[i for i, l in enumerate(lines) if l.startswith("bazel test ")][-1] + 1:]
        self.assertEqual([], [l for l in after if re.search(r"(^|[\s(])bazel ", l)])
        names = [s.get("name") for s in steps]
        at = names.index(test[0]["name"])
        self.assertEqual([self.LAUNCH_STEP, self.WHEEL_STEP], names[at + 1:at + 3])
        for name in (self.LAUNCH_STEP, self.WHEEL_STEP):
            self.assertTrue(name.startswith(rerun.BAZEL_STEP) and not name.startswith(rerun.TEST_STEP), name)
        for s in bazel:
            self.assertTrue(rerun.is_bazel_step(s["name"]), s["name"])
            minutes = s["timeout-minutes"]
            self.assertEqual(default if isinstance(minutes, str) else minutes, rerun.minutes(s["name"]), s["name"])
        # every `bazel build` records its exit when it fails (lane-flags.sh's bazel_exit), but the night's build before
        # its tests, whose exit is shown, not judged (after `set +e`)
        builds = 0
        for s in bazel:
            lines = [l.strip() for l in s["run"].splitlines() if l.strip() and not l.strip().startswith("#")]
            for i, line in enumerate(lines):
                if line.startswith("bazel build"):
                    command = line
                    for more in lines[i + 1:]:
                        if not command.endswith("\\"):
                            break
                        command += " " + more
                    if lines[i - 1] != "set +e":
                        builds += 1
                        self.assertTrue(command.endswith("|| bazel_exit $?"), command)
        # 9 since the late shards' analysis became a `bazel build --nobuild` (CI where Bazel judges, PR 3, 2026-12-10); 10
        # since the warehouse job builds its wheel alone where its images step no longer runs (PR 6, 2026-12-11)
        self.assertEqual(10, builds)
        # and the late shards' analysis among them: one `bazel build --nobuild`, its exit recorded as every build's
        analysis = [s for s in steps if s.get("name") == rerun.ANALYSIS_STEP][0]
        commands = [l.strip() for l in analysis["run"].splitlines() if l.strip().startswith("bazel ")]
        self.assertEqual(1, len(commands), commands)
        self.assertTrue(commands[0].startswith("bazel build ") and " --nobuild " in commands[0], commands[0])
        self.assertTrue(commands[0].endswith("|| bazel_exit $?"), commands[0])
        # the wait for the build stage's own timeout, which the rule reads too
        wait = [s for s in steps if s.get("name") == rerun.WAIT_STEP][0]
        self.assertEqual(wait["timeout-minutes"], rerun.minutes(rerun.WAIT_STEP))


@unittest.skipIf(os.name == "nt", "a bash script, tested where bash is")
class BazelExit(unittest.TestCase):
    """lane-flags.sh's bazel_exit, as a step calls it under `set -euo pipefail`."""

    def step(self, temp, script):
        env = dict(os.environ, RUNNER_TEMP=temp, LOW_MEMORY="false")
        return subprocess.run(["bash", "-c", "set -euo pipefail; . \"$1\"; " + script, "step",
                               os.path.join(HERE, "lane-flags.sh")], env=env, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL).returncode

    def test_the_exit_is_recorded_and_returned_unchanged(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(34, self.step(d, "false || bazel_exit 34; echo went on"))
            with open(os.path.join(d, "bazel-exit", "exit")) as f:
                self.assertEqual("34", f.read().strip())
            self.assertEqual(37, self.step(d, 'code=37; bazel_exit "$code"; echo went on'))

    def test_a_file_that_cannot_be_written_never_changes_the_exit(self):
        with tempfile.TemporaryDirectory() as d:
            # the file's path is a folder: the write fails, the step still ends with Bazel's code
            os.makedirs(os.path.join(d, "bazel-exit", "exit"))
            self.assertEqual(36, self.step(d, "bazel_exit 36"))
            self.assertEqual(36, self.step(d, "false || bazel_exit 36"))


class PrPlan(unittest.TestCase):
    def test_a_pr_runs_linux_alone_unless_a_label_asks(self):
        got = pr_plan.plan("pull_request", [], "", False)
        self.assertEqual({"tests"}, {k for k, v in got.items() if v})
        got = pr_plan.plan("pull_request", ["run-platforms", "run-heavy", "run-cloud"], "", False)
        self.assertTrue(all(got.values()))

    def test_a_forks_pr_never_runs_the_cloud(self):
        self.assertFalse(pr_plan.plan("pull_request", ["run-cloud"], "", True)["cloud"])

    def test_a_dispatch_runs_the_platforms_it_names(self):
        self.assertEqual({"macos": True, "windows": False, "linux-arm": False, "heavy": False, "cloud": False,
                          "tests": True},
                         pr_plan.plan("workflow_dispatch", [], "macos", False))
        self.assertTrue(all(pr_plan.plan("workflow_dispatch", [], "all", False)[p] for p in pr_plan.WHOLE))


class PrPlanTests(unittest.TestCase):
    """`tests`: what no test reads runs no test job; a commit the queue tested runs none on main (the merge flow)."""

    def test_a_change_of_markdown_alone_tests_nothing(self):
        m = lambda *ps: [(p, "modified") for p in ps]
        self.assertFalse(pr_plan.tests_needed("pull_request", m("AGENTS.md", "docs/x/y.md", "progress-a.txt"), False))
        self.assertFalse(pr_plan.tests_needed("merge_group", [("README.md", "added")], False))

    def test_anything_else_tests(self):
        m = lambda *ps: [(p, "modified") for p in ps]
        self.assertTrue(pr_plan.tests_needed("pull_request", m("AGENTS.md", "docs/BUILD.bazel"), False))
        self.assertTrue(pr_plan.tests_needed("pull_request", m("docs/progress-a.txt"), False))  # only at the root
        self.assertTrue(pr_plan.tests_needed("pull_request", m(*pr_plan.READ_BY_TESTS), False))
        self.assertTrue(pr_plan.tests_needed("pull_request", None, False))  # unknown: test
        self.assertTrue(pr_plan.tests_needed("pull_request", [], False))
        self.assertTrue(pr_plan.tests_needed("workflow_dispatch", m("a.md"), False))

    def test_a_deleted_or_renamed_markdown_file_is_tested(self):
        # a BUILD rule may name it (//python:wheel_test reads //:THIRD_PARTY_NOTICES.md: the audit of #205, S3)
        self.assertTrue(pr_plan.tests_needed("pull_request", [("THIRD_PARTY_NOTICES.md", "removed")], False))
        self.assertTrue(pr_plan.tests_needed("merge_group", [("a.md", "renamed"), ("b.md", "renamed")], False))

    def test_main_skips_only_a_commit_the_queue_tested(self):
        self.assertFalse(pr_plan.tests_needed("push", None, True))
        self.assertTrue(pr_plan.tests_needed("push", None, False))

    def test_no_tests_means_no_platform_heavy_or_cloud(self):
        got = pr_plan.plan("pull_request", ["run-platforms", "run-heavy", "run-cloud"], "", False, tests=False)
        self.assertFalse(any(got.values()))

    def fake(self, routes):
        def transport(method, url, headers, body):
            path = url.split("api.github.com/", 1)[1]
            if path not in routes:
                return 404, {}, b"{}"
            got = routes[path]
            return (got, {}, b"") if isinstance(got, int) else (200, {}, json.dumps(got).encode())
        return github.GitHub("o/r", "t", transport=transport, sleep=lambda s: None)

    def test_a_prs_files_are_read_with_both_names_of_a_rename(self):
        api = self.fake({"repos/o/r/pulls/7/files?per_page=100&page=1": [
            {"filename": "a.md"}, {"filename": "b.md", "previous_filename": "core/B.java"}]})
        self.assertEqual([("a.md", ""), ("b.md", ""), ("core/B.java", "")],
                         pr_plan.changed_paths(api, "pull_request", {"PR": "7"}))
        self.assertTrue(pr_plan.decide_tests(api, "pull_request", {"PR": "7"}))

    def test_a_queue_entry_of_300_files_is_tested(self):
        api = self.fake({"repos/o/r/compare/b...h": {"files": [{"filename": "x%d.md" % i} for i in range(300)]}})
        self.assertIsNone(pr_plan.changed_paths(api, "merge_group", {"MG_BASE": "b", "MG_HEAD": "h"}))

    def test_a_push_the_queue_tested_green_skips_and_only_by_the_gate_of_this_repository(self):
        runs = "repos/o/r/actions/runs?head_sha=s&event=merge_group&status=success&per_page=100"
        ours = {"path": ".github/workflows/gate.yml", "head_repository": {"id": 1}}
        self.assertFalse(pr_plan.decide_tests(self.fake({runs: {"workflow_runs": [ours]}}), "push",
                                              {"SHA": "s", "REPO_ID": "1"}))
        other = [dict(ours, path=".github/workflows/x.yml"), dict(ours, head_repository={"id": 2})]
        self.assertTrue(pr_plan.decide_tests(self.fake({runs: {"workflow_runs": other}}), "push",
                                             {"SHA": "s", "REPO_ID": "1"}))

    def test_a_read_that_fails_tests_everything(self):
        self.assertTrue(pr_plan.decide_tests(self.fake({}), "pull_request", {"PR": "7"}))


class Caps(unittest.TestCase):
    def test_the_maps_give_every_caller_its_jobs(self):
        size = night_caps.sizes(HERE)
        self.assertEqual({"linux-extra", "linux-extra-early"} | {p + s for p in night_caps.PLATFORMS for s in ("", "-build", "-early")},
                         set(size))
        self.assertTrue(all(v >= 1 for v in size.values()))

    def test_enough_slots_is_every_job_at_once(self):
        size = night_caps.sizes(HERE)
        self.assertEqual(size, night_caps.caps(sum(size.values()), size))

    def test_fewer_slots_stay_within_them(self):
        size = night_caps.sizes(HERE)
        got = night_caps.caps(75, size)
        self.assertLessEqual(sum(got.values()), 75)
        self.assertTrue(all(1 <= got[k] <= size[k] for k in size))


if __name__ == "__main__":
    unittest.main()
