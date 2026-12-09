"""THE ONE RE-RUN RULE, FOR EVERY RUN (the CI clean sheet, 2026-12-07, phase 2; kept by the simple nightly, 2026-12-09:
docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md).

    python3 rerun.py <run id> [--dry-run]

When a gates or nightly run of this repository fails on its FIRST attempt and EVERY failed job's log shows
infrastructure trouble, its failed jobs run once more. Anything else -- a test's failure, a build error, a job whose log
cannot be read, one job of several unexplained -- is left red for a person. The re-run is the run's second attempt, so
it never loops; a test's own flakiness is not here (Bazel's --flaky_test_attempts=2 on PRs, reported FLAKY).

- A cloud job cut by its timeout is left alone: a second billed hour for the same answer (the nightly redesign,
  2026-12-08).
- A late shard that failed BECAUSE the build stage did says nothing of its own: the stage's failed job is judged, and a
  re-run of the failed jobs runs the shard again with it.
- The aggregators fail BECAUSE another job did: they are not judged.
- Only this repository's own runs, of gate.yml or nightly.yml (the security review of 2026-12-09, change 2): auto-rerun.yml
  checks it in the job's condition before any token is made, and this checks it again.

Until 2026-12-09 the rule never ran: `gh api` refused to print a log holding terminal colour codes, which every job log
does, and every failure read "log not read". This reads logs through tools/ci/gh.py.

Limit, known: the signatures match a log's text, so a failing test that prints one of them (say "ERROR: Failed to
fetch") reads as infrastructure, and its run is re-run once (never twice).
Environment: GH_TOKEN, GITHUB_REPOSITORY, GITHUB_REPOSITORY_ID.
"""

import os
import re
import sys

import gh as github

WORKFLOWS = (".github/workflows/gate.yml", ".github/workflows/nightly.yml")
AGGREGATORS = ("gates green", "nightly green", "nightly report", "nightly tell")
INFRA = re.compile(
    r"The runner has received a shutdown signal|lost communication with the server"
    r"|The job was not acquired by Runner|The hosted runner encountered an error"
    r"|ERROR: .*(Error downloading|Failed to fetch|An error occurred during the fetch of repository)"
    # Bazel's own infrastructure exits (tools/ci/bazel-retry.sh retries them once first): 32 and 34 the remote cache
    # unreachable, 36 local environment, 37 Bazel's internal error, 38 publishing results, 39 a lost cache blob
    r"|exit code 3[246-9]\b|exited with code 3[246-9]\b|##\[error\]bazel exited 3[246-9], an infrastructure failure"
    r"|The action .* has timed out after|has exceeded the maximum execution time"
    r"|##\[error\]the build stage could not be read")
CONSEQUENCE = re.compile(r"##\[error\]the build stage (did not succeed|.s matrix did not succeed)")
TIMEOUT = re.compile(r"The action .* has timed out after|has exceeded the maximum execution time")


def owned(run, repo_id):
    head = (run.get("head_repository") or {}).get("id")
    return head is not None and head == (run.get("repository") or {}).get("id") == repo_id and run.get("path") in WORKFLOWS


def judge(name, log):
    """One failed job: 'infrastructure', 'consequence' (of the build stage) or 'other'."""
    if log is None:
        return "other"
    if CONSEQUENCE.search(log):
        return "consequence"
    if name.startswith("cloud") and TIMEOUT.search(log):
        return "other"
    return "infrastructure" if INFRA.search(log) else "other"


def decide(run, repo_id, judged):
    """(re-run or not, why). `judged` is {job name: verdict} for the failed jobs, aggregators left out."""
    if not owned(run, repo_id):
        return False, "not this repository's own gates or nightly run"
    if run.get("run_attempt") != 1:
        return False, "attempt %s: a re-run is never re-run" % run.get("run_attempt")
    if run.get("conclusion") != "failure":
        return False, "the run did not fail (%s)" % run.get("conclusion")
    infra = sum(1 for v in judged.values() if v == "infrastructure")
    other = sum(1 for v in judged.values() if v == "other")
    if not judged:
        return False, "no failed job but the aggregators"
    if other == 0 and infra > 0:
        return True, "every failure is infrastructure (%d job(s))" % infra
    return False, "%d failure(s) are not infrastructure" % other


def main(run_id, dry_run):
    gh = github.GitHub.from_env()
    repo_id = int(os.environ["GITHUB_REPOSITORY_ID"])
    run = gh.get("repos/%s/actions/runs/%d" % (gh.repo, run_id))
    if not owned(run, repo_id):
        print("run %d is not this repository's own gates or nightly run: nothing to do" % run_id)
        return 0
    judged = {}
    for j in gh.jobs(run_id, run.get("run_attempt")):
        if j.get("conclusion") not in ("failure", "timed_out") or j.get("name") in AGGREGATORS:
            continue
        try:
            log = gh.text("repos/%s/actions/jobs/%d/logs" % (gh.repo, j["id"]))
        except github.ApiError as e:
            print("log not read (left for a person): %s" % e)
            log = None
        judged[j["name"]] = judge(j["name"], log)
    for name, verdict in sorted(judged.items()):
        # the job's name is this repository's own (its workflows name them), printed quoted all the same
        print("%s: %r" % (verdict, name.replace("::", ": :")))
    again, why = decide(run, repo_id, judged)
    print(("re-run: " if again else "not re-run: ") + why)
    if again and not dry_run:
        gh.write("POST", "repos/%s/actions/runs/%d/rerun-failed-jobs" % (gh.repo, run_id), {})
    return 0


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]), "--dry-run" in sys.argv[2:]))
