"""The simple nightly's decisions, each on the case that matters (docs/records/ci-clean-sheet-2026-12-07/
NIGHTLY-SIMPLE.md): the GitHub client, which runs are nights, each job's verdict, the night's report, telling people,
the re-run rule, Bazel's retry, and the night's share of the runners. The runs and jobs in testdata/ are real ones,
trimmed to the fields read (and a fork's name and title replaced)."""

import datetime
import io
import json
import os
import subprocess
import tempfile
import unittest
import zipfile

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
    RUN = dict(RUNS["schedule_main"], run_attempt=1, conclusion="failure")

    def test_every_failure_infrastructure_reruns_once(self):
        self.assertTrue(rerun.decide(self.RUN, REPO_ID, {"a": "infrastructure", "b": "consequence"})[0])
        self.assertFalse(rerun.decide(self.RUN, REPO_ID, {"a": "infrastructure", "b": "other"})[0])
        self.assertFalse(rerun.decide(dict(self.RUN, run_attempt=2), REPO_ID, {"a": "infrastructure"})[0])

    def test_a_forks_run_is_never_rerun(self):
        fork = dict(RUNS["fork_as_night"], run_attempt=1, conclusion="failure")
        self.assertFalse(rerun.decide(fork, REPO_ID, {"a": "infrastructure"})[0])

    def test_the_logs_signatures(self):
        self.assertEqual("infrastructure", rerun.judge("linux / x", "##[error]The runner has received a shutdown signal."))
        self.assertEqual("infrastructure", rerun.judge("linux / x", "Process completed with exit code 34."))
        self.assertEqual("other", rerun.judge("linux / x", "//core:a_test  FAILED in 3s"))
        self.assertEqual("other", rerun.judge("cloud / x", "The action 'bazel' has timed out after 100 minutes."))
        self.assertEqual("other", rerun.judge("linux / x", None))


@unittest.skipIf(os.name == "nt", "a bash script, tested where bash is")
class BazelRetry(unittest.TestCase):
    def run_with(self, codes):
        with tempfile.TemporaryDirectory() as d:
            fake = os.path.join(d, "bazel")
            with open(fake, "w") as f:
                f.write("#!/bin/sh\nn=$(cat %s/n 2>/dev/null || echo 0); echo $((n+1)) > %s/n\n" % (d, d))
                f.write("case $n in 0) exit %d ;; *) exit %d ;; esac\n" % codes)
            os.chmod(fake, 0o755)
            env = dict(os.environ, PATH=d + os.pathsep + os.environ["PATH"], BAZEL_OUT=os.path.join(d, "out"))
            rc = subprocess.run(["bash", os.path.join(HERE, "bazel-retry.sh"), "test", "//x"], env=env,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
            with open(os.path.join(d, "n")) as f:
                return rc, int(f.read())

    def test_an_infrastructure_exit_is_tried_once_more(self):
        self.assertEqual((0, 2), self.run_with((34, 0)))
        self.assertEqual((39, 2), self.run_with((39, 39)))

    def test_a_tests_failure_is_never_tried_again(self):
        self.assertEqual((3, 1), self.run_with((3, 0)))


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
