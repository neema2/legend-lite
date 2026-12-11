"""THE ONE RE-RUN RULE, FOR EVERY RUN, FROM FACTS ALONE (CI where Bazel judges, 2026-12-10, its PR 2:
docs/records/ci-bazel-judges-2026-12-10/PLAN.md section 6.4; the rule since the CI clean sheet, 2026-12-07, phase 2).

    python3 rerun.py <run id> <results dir> [--dry-run]

When a gates or nightly run of this repository fails on its FIRST attempt and EVERY failed job is infrastructure, its
failed jobs run once more. Anything else is left red for a person. The re-run is the run's second attempt, so it never
loops; a flaky test's second try is Bazel's own (--flaky_test_attempts=2), reported FLAKY.

What it reads, and nothing else -- never a log's text, no pattern over any text:
- each test job's results.json, tools/ci/bep.py's reading of Bazel's event log: gates-run.yml uploads it as the artifact
  `results=<platform>=<key>=<attempt>`;
- the exit of the Bazel command that ended a build step (a build writes no event log, PLAN.md 6.3: the user, 2026-12-10,
  "Isn't the build the thing most likely to hit infra issue?"): tools/ci/lane-flags.sh's `bazel_exit` writes it, and
  gates-run.yml uploads it as the artifact `exit=<platform>=<key>=<attempt>`;
- GitHub's own results of each job and of each of its steps: conclusion, status, start and end.
auto-rerun.yml downloads the run's two kinds of artifact into <results dir>.

A failed job is judged, in this order:
1. its results.json names a test that FAILED (or TIMEOUT): OTHER. A re-run never crosses a failed test;
2. GitHub's own conclusion is `timed_out`: cut by its timeout, as in 5;
3. it never ran a step: INFRASTRUCTURE when a runner took it (and was lost before its first step was recorded), or when
   GitHub cancelled it with none (no runner took it: "not acquired"); else OTHER (a workflow that could not start);
4. a step of it never finished (the runner was lost): INFRASTRUCTURE;
5. its first failed step:
   - the Bazel test step: INFRASTRUCTURE when its results.json is whole and Bazel exited with one of its own
     infrastructure codes; OTHER with any other exit, or with no results.json (the reader or its upload failed: nothing
     proves no test failed);
   - any other Bazel step (the product's or a piece's build, the warehouse's images, the late shards' analysis, the
     warehouse's launch check and wheel after its tests, each recording its exit when it fails):
     INFRASTRUCTURE when its recorded exit is one of Bazel's infrastructure codes; OTHER with any other recorded exit, or
     with none (a step that failed outside its Bazel command, or one that records no exit);
   - either, cut by its timeout (judged before its exit): it ran its whole timeout-minutes (GitHub's step results never
     say "timed out": the macOS warehouse's image build, run 48541363056, a step `failure` after 70 minutes), and Bazel
     gave no verdict of its own (no end to the test step's event log, no recorded exit, or INTERRUPTED: Bazel stopped
     from outside). INFRASTRUCTURE, but a cloud job's: OTHER, a second billed hour for the same answer (the nightly
     redesign, 2026-12-08);
   - the wait for the build stage: INFRASTRUCTURE when it ran its whole 60 minutes (a stage that built for longer), or
     when a job of that stage failed in the same run, which is judged too and decides; OTHER when none did and it ended
     sooner (the shard's own trouble: a stale map, the stage unread);
   - any other step of a gates-run.yml job (its setup, the uploads after Bazel), or a step of GitHub's own or an
     action's in any job: INFRASTRUCTURE;
   - another job's own step (the plan, the shrink-only check, the security linter): OTHER;
6. any shape not above: OTHER (fail closed).
The aggregators fail BECAUSE another job did: they are not judged.

Only this repository's own runs, of gate.yml or nightly.yml (the security review of 2026-12-09, change 2): auto-rerun.yml
checks it in the job's condition before any token is made, and this checks it again.
Environment: GH_TOKEN, GITHUB_REPOSITORY, GITHUB_REPOSITORY_ID.
"""

import datetime
import os
import sys

import gh as github
import night_report

WORKFLOWS = (".github/workflows/gate.yml", ".github/workflows/nightly.yml")
AGGREGATORS = ("gates green", "nightly green", "nightly report", "nightly tell")
# Bazel's own infrastructure exits, its `createInfrastructureFailure` list (ExitCode): 32 REMOTE_ENVIRONMENTAL_ERROR,
# 33 OOM_ERROR, 34 REMOTE_ERROR, 36 LOCAL_ENVIRONMENTAL_ERROR, 37 BLAZE_INTERNAL_ERROR, 38 PUBLISH_ERROR, 39
# REMOTE_CACHE_EVICTED
INFRA_EXITS = (32, 33, 34, 36, 37, 38, 39)
INTERRUPTED = 8

# GATES-RUN.YML'S STEPS, by the names GitHub's step results carry (//tools/ci:night_test holds them to the workflow):
# its Bazel step, `bazel <cmd> <key>` (a test job's is `bazel test <key>`, the one with an event log), and the other
# steps that run Bazel
BAZEL_STEP = "bazel "
TEST_STEP = "bazel test "
ANALYSIS_STEP = "the shard's analysis, while the build stage builds"
IMAGES_STEP = "the warehouse lane's three native images, built before its tests"
WAIT_STEP = "wait for the build stage"
# each Bazel step's timeout-minutes: the step's own, or its caller's step-timeout (70 unless the caller gives longer: the
# cloud, heavy and known-red jobs' test steps, judged by their results.json first); and the wait for the build stage's
BAZEL_MINUTES = 70
STEP_MINUTES = {ANALYSIS_STEP: 30, WAIT_STEP: 60}
# a step of GitHub's own, or an action's (`uses:`), in any job
GITHUB_STEPS = ("Set up job", "Complete job")
ACTION_STEPS = ("Run actions/", "Post ")
# the file a build step's recorded exit is in, inside its `exit=` artifact (tools/ci/lane-flags.sh's bazel_exit)
EXIT_FILE = "exit"


def owned(run, repo_id):
    head = (run.get("head_repository") or {}).get("id")
    return head is not None and head == (run.get("repository") or {}).get("id") == repo_id and run.get("path") in WORKFLOWS


def is_bazel_step(name):
    return name.startswith(BAZEL_STEP) or name in (ANALYSIS_STEP, IMAGES_STEP)


def minutes(name):
    """The step's timeout-minutes, as gates-run.yml gives it (the least its caller may give)."""
    return STEP_MINUTES.get(name, BAZEL_MINUTES)


def _time(text):
    return datetime.datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ") if text else None


def ran_its_timeout(step):
    start, end = _time(step.get("started_at")), _time(step.get("completed_at"))
    return start is not None and end is not None and (end - start).total_seconds() >= 60 * minutes(step.get("name", ""))


def stage_failed(job, jobs):
    """Whether a job of the build stage a late shard waits for failed in the same run: `<caller>-build / ...`."""
    parsed = night_report.parse_job(job.get("name", ""))
    stage = parsed[0] + "-build" if parsed else None
    return any((night_report.parse_job(j.get("name", "")) or (None,))[0] == stage
               and j.get("conclusion") in night_report.RED for j in jobs)


def cut(cloud, what):
    """A step cut by its timeout: infrastructure, but a cloud job's."""
    if cloud:
        return "other", "a cloud job cut by its timeout ('%s')" % what
    return "infrastructure", "'%s' was cut by its timeout" % what


def judge(job, results, exit_code=None, jobs=()):
    """(verdict, why) for one failed job: 'infrastructure' or 'other'. `results`: its results.json (this attempt's), or
    None when it has none; `exit_code`: the recorded exit of the Bazel command that ended a build step, or None;
    `jobs`: the run's jobs (a late shard's build stage is among them)."""
    name = job.get("name", "")
    parsed = night_report.parse_job(name)
    lane = parsed is not None and parsed[1] != "lane matrix"
    cloud = parsed is not None and night_report.family_of(parsed[0], parsed[2]) == "cloud"
    failed = (results or {}).get("failed")
    if failed:
        return "other", "a test failed: %s" % (failed[0] if isinstance(failed, list) else failed)
    if job.get("conclusion") == "timed_out":
        return ("other", "a cloud job cut by its timeout") if cloud else ("infrastructure", "cut by its timeout")
    steps = sorted(job.get("steps") or [], key=lambda s: s.get("number", 0))
    if not steps:
        if job.get("runner_id"):
            return "infrastructure", "the runner was lost before its first step"
        if job.get("conclusion") == "cancelled":
            return "infrastructure", "no runner took it"
        return "other", "it ran no step (%s)" % job.get("conclusion")
    lost = [s for s in steps if s.get("status") != "completed"]
    if lost:
        return "infrastructure", "the runner was lost during '%s'" % lost[0].get("name")
    bad = [s for s in steps if s.get("conclusion") == "failure"]
    if not bad:
        return "other", "no step failed (%s)" % job.get("conclusion")
    step = bad[0]
    what = step.get("name", "")
    if lane and what.startswith(TEST_STEP):
        ex = (results or {}).get("exit")
        ex = ex if isinstance(ex, dict) else {}
        if results is None:
            return "other", "'%s' failed and left no results.json" % what
        if results.get("complete") and ex.get("code") in INFRA_EXITS:
            return "infrastructure", "Bazel exited %s %s" % (ex.get("code"), ex.get("name", ""))
        if ran_its_timeout(step) and ex.get("code") in (None, INTERRUPTED):
            return cut(cloud, what)
        return "other", "Bazel exited %s %s" % (ex.get("code", "?"), ex.get("name", "(its event log has no end)"))
    if lane and is_bazel_step(what):
        if ran_its_timeout(step) and exit_code in (None, INTERRUPTED):
            return cut(cloud, what)
        if exit_code is not None:
            verdict = "infrastructure" if exit_code in INFRA_EXITS else "other"
            return verdict, "Bazel exited %d in '%s'" % (exit_code, what)
        return "other", "'%s' failed and recorded no Bazel exit" % what
    if lane and what == WAIT_STEP:
        if ran_its_timeout(step):
            return cut(cloud, what)
        if stage_failed(job, jobs):
            return "infrastructure", "'%s' failed with its stage, whose own failure decides" % what
        return "other", "'%s' failed, and no job of its stage did" % what
    if lane or what in GITHUB_STEPS or what.startswith(ACTION_STEPS):
        return "infrastructure", "'%s' failed, outside Bazel" % what
    return "other", "'%s' failed" % what


def read_exits(folder):
    """{(platform, key): {attempt: exit code}} from the downloaded `exit=<platform>=<key>=<attempt>` artifacts, one folder
    each holding EXIT_FILE; a file that does not hold a whole number is no recorded exit."""
    out = {}
    if not os.path.isdir(folder):
        return {}
    for name in sorted(os.listdir(folder)):
        parts = name.split("=")
        if len(parts) != 4 or parts[0] != "exit" or not parts[3].isdigit():
            continue
        try:
            with open(os.path.join(folder, name, EXIT_FILE), encoding="utf-8") as f:
                text = f.read().strip()
        except OSError:
            continue
        if text.isdigit():
            out.setdefault((parts[1], parts[2]), {})[int(parts[3])] = int(text)
    return out


def of_job(job, found, attempt):
    """The job's own entry of this attempt in {(platform, key): {attempt: ...}} (its results.json or its recorded exit),
    or None."""
    parsed = night_report.parse_job(job.get("name", ""))
    if parsed is None:
        return None
    return (found.get((parsed[2], parsed[1])) or {}).get(attempt)


def results_of(job, results, attempt):
    """The job's results.json of this attempt; None when it has none, or one that is not bep.py's object."""
    r = of_job(job, results, attempt)
    return r if isinstance(r, dict) else None


def judge_run(jobs, results, attempt, exits=None):
    """{job name: (verdict, why)} for the failed jobs, the aggregators left out. `exits`: read_exits's."""
    return {j["name"]: judge(j, results_of(j, results, attempt), of_job(j, exits or {}, attempt), jobs) for j in jobs
            if j.get("conclusion") in night_report.RED and j.get("name") not in AGGREGATORS}


def decide(run, repo_id, judged):
    """(re-run or not, why). `judged` is {job name: verdict} for the failed jobs, aggregators left out."""
    if not owned(run, repo_id):
        return False, "not this repository's own gates or nightly run"
    if run.get("run_attempt") != 1:
        return False, "attempt %s: a re-run is never re-run" % run.get("run_attempt")
    if run.get("conclusion") != "failure":
        return False, "the run did not fail (%s)" % run.get("conclusion")
    infra = sum(1 for v in judged.values() if v == "infrastructure")
    other = sum(1 for v in judged.values() if v != "infrastructure")
    if not judged:
        return False, "no failed job but the aggregators"
    if other == 0 and infra > 0:
        return True, "every failure is infrastructure (%d job(s))" % infra
    return False, "%d failure(s) are not infrastructure" % other


def main(run_id, results_dir, dry_run):
    gh = github.GitHub.from_env()
    repo_id = int(os.environ["GITHUB_REPOSITORY_ID"])
    run = gh.get("repos/%s/actions/runs/%d" % (gh.repo, run_id))
    if not owned(run, repo_id):
        print("run %d is not this repository's own gates or nightly run: nothing to do" % run_id)
        return 0
    attempt = run.get("run_attempt")
    judged = judge_run(gh.jobs(run_id, attempt), night_report.read_results(results_dir), attempt,
                       read_exits(results_dir))
    for name, (verdict, why) in sorted(judged.items()):
        # the job's and step's names are this repository's own (its workflows name them), printed quoted all the same,
        # with any `::` broken: nothing here is a command to the runner
        print(("%s: %r (%s)" % (verdict, name, why)).replace("::", ": :"))
    again, why = decide(run, repo_id, {n: v for n, (v, _) in judged.items()})
    print(("re-run: " if again else "not re-run: ") + why)
    if again and not dry_run:
        gh.write("POST", "repos/%s/actions/runs/%d/rerun-failed-jobs" % (gh.repo, run_id), {})
    return 0


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]), sys.argv[2], "--dry-run" in sys.argv[3:]))
