"""The simple nightly's decisions, each on the case that matters (docs/records/ci-clean-sheet-2026-12-07/
NIGHTLY-SIMPLE.md): the GitHub client, which runs are nights, each job's verdict, the night's report, telling people,
the re-run rule, Bazel's retry, and the night's share of the runners. The runs and jobs in testdata/ are real ones,
trimmed to the fields read (and a fork's name and title replaced)."""

import datetime
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import zipfile

import gh as github
import night_caps
import night_report
import night_tell
import nightly_verdict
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


class Verdict(unittest.TestCase):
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
            written = None
            if os.path.exists(failed):
                with open(failed) as f:
                    written = f.read().split()
            return rc, written

    def test_an_unlisted_failure_is_written(self):
        self.assertEqual((1, ["//core:a_test"]), self.run_it(3, "//core:a_test   FAILED in 2.0s\n"))

    def test_a_listed_failure_writes_nothing(self):
        self.assertEqual((0, None), self.run_it(3, "//core:a_test   FAILED in 2.0s\n", "//core:a_test\n"))

    def test_a_build_error_writes_build(self):
        self.assertEqual((1, ["BUILD"]), self.run_it(1, "ERROR: something\n"))

    def test_an_infrastructure_exit_writes_nothing_even_after_a_named_failure(self):
        # part-way: a listed test named, the rest NO STATUS; until 2026-12-09 such a job read GREEN
        self.assertEqual((34, None), self.run_it(34, "//core:a_test   FAILED in 2.0s\n", "//core:a_test\n"))


def job(name, conclusion="success"):
    return {"name": name, "conclusion": conclusion}


class Report(unittest.TestCase):
    def test_every_job_of_a_real_night_parses_to_a_family(self):
        for j in data("night_jobs.json"):
            parsed = night_report.parse_job(j["name"])
            if parsed is not None:
                self.assertIn(night_report.family_of(parsed[0], parsed[2]), night_report.FAMILIES, j["name"])

    def test_failed_tests_go_under_their_family_and_the_cloud_apart(self):
        r = night_report.tonight(
            [job("macos-early / shard-03: core 2 (macos)", "failure"), job("cloud / cloud_bigquery (linux)", "failure")],
            {("macos", "shard-03"): {"failed": ["//core:a_test"], "known": {}},
             ("linux", "cloud_bigquery"): {"failed": ["//pct:pct_bigquery"], "known": {}}})
        self.assertEqual({"macos": ["//core:a_test"], "cloud": ["//pct:pct_bigquery"]}, r["failures"])
        self.assertTrue(r["complete"])

    def test_a_job_with_no_result_fails_closed(self):
        r = night_report.compare(night_report.tonight(
            [job("linux-arm / shard-14: x (linux-arm)", "failure"), job("linux / shard-01: y (linux)")],
            {("linux", "shard-01"): {"failed": None, "known": {"//a:known": "passed"}}}), {})
        self.assertEqual("no result", r["jobs"][0]["why"])
        self.assertFalse(r["complete"])
        self.assertEqual([], r["ready"])
        self.assertTrue(r["to_do"])

    def test_a_caller_that_failed_before_its_matrix_is_a_job_with_no_result(self):
        # the review of #176: a bare `macos` failing left the night "complete", and an entry ready to come off
        r = night_report.compare(night_report.tonight(
            [job("macos", "failure"), job("nightly green", "failure"), job("linux / shard-01: a (linux)")],
            {("linux", "shard-01"): {"failed": None, "known": {"//a:x": "passed"}}}), {})
        self.assertEqual([("macos", "macos", "no result")], [(j["name"], j["family"], j["why"]) for j in r["jobs"]])
        self.assertEqual((False, []), (r["complete"], r["ready"]))

    def test_a_failure_naming_no_test_is_said_so_and_nothing_else_reaches_the_text(self):
        r = night_report.tonight([job("windows / shard-02: z (windows)", "failure")],
                                 {("windows", "shard-02"): {"failed": ["BUILD", "@everyone <b>"], "known": {}}})
        self.assertEqual(("no test named", {}), (r["jobs"][0]["why"], r["failures"]))
        night_report.compare(r, {})
        r.update(run=1, attempt=1, previous=None)
        self.assertNotIn("@everyone", night_report.summary(r, "u"))

    def test_new_and_still_red_against_the_previous_night(self):
        r = {"failures": {"macos": ["//a:new", "//a:old"]}, "jobs": [], "known": {}, "complete": True}
        night_report.compare(r, {"failures": {"macos": ["//a:old"], "windows": ["//a:gone"]}})
        self.assertEqual(({"macos": ["//a:new"]}, {"macos": ["//a:old"]}), (r["new"], r["still"]))
        r2 = night_report.compare(dict(r), None)
        self.assertIsNone(r2["new"])

    def test_a_known_red_entry_that_passed_is_ready_to_come_off_and_failed_wins(self):
        jobs = [job("linux / shard-01: a (linux)"), job("macos / shard-01: a (macos)")]
        res = {("linux", "shard-01"): {"failed": None, "known": {"//a:x": "passed", "//a:y": "passed"}},
               ("macos", "shard-01"): {"failed": None, "known": {"//a:y": "failed"}}}
        r = night_report.compare(night_report.tonight(jobs, res), {})
        self.assertEqual((["//a:x"], {"//a:x": "passed", "//a:y": "failed"}), (r["ready"], r["known"]))
        self.assertTrue(r["to_do"])

    def test_a_green_night_has_nothing_to_do(self):
        r = night_report.compare(night_report.tonight([job("linux / shard-01: a (linux)")], {}), {})
        self.assertFalse(r["to_do"])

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

    def test_the_verdicts_own_message_is_a_signature(self):
        # nightly_verdict.py's words, as a job's log shows them
        with tempfile.TemporaryDirectory() as d:
            out, lst = os.path.join(d, "o"), os.path.join(d, "l")
            open(out, "w").close()
            open(lst, "w").close()
            buf = io.StringIO()
            real, sys.stdout = sys.stdout, buf
            try:
                nightly_verdict.main(34, out, lst)
            finally:
                sys.stdout = real
        line = buf.getvalue().replace("::error ::", "##[error]")
        self.assertEqual("infrastructure", rerun.judge("linux / x", line))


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
        self.assertFalse(any(pr_plan.plan("pull_request", [], "", False).values()))
        got = pr_plan.plan("pull_request", ["run-platforms", "run-heavy", "run-cloud"], "", False)
        self.assertTrue(all(got.values()))

    def test_a_forks_pr_never_runs_the_cloud(self):
        self.assertFalse(pr_plan.plan("pull_request", ["run-cloud"], "", True)["cloud"])

    def test_a_dispatch_runs_the_platforms_it_names(self):
        self.assertEqual({"macos": True, "windows": False, "linux-arm": False, "heavy": False, "cloud": False},
                         pr_plan.plan("workflow_dispatch", [], "macos", False))
        self.assertTrue(all(pr_plan.plan("workflow_dispatch", [], "all", False)[p] for p in pr_plan.WHOLE))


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
