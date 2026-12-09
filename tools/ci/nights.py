"""WHICH RUNS ARE NIGHTS (the simple nightly, 2026-12-09; docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md, the
security review's change 1). The one place the nightly decides whether a workflow run is one of its own nights.

A fork's PR can run a workflow of the same name, from a branch named `main`, with any title, and GitHub lists it under
this repository's own workflow (checked by API, 2026-12-09); a dispatch from another branch is listed too. So a run is
a night only when every field below holds, re-checked on each run (a listing's query filters narrow, they prove
nothing). Only then is its title read: it comes from main's own nightly.yml (`run-name`), `nightly: night` for a night
and `nightly: trial (...)` for a trial.
"""

WORKFLOW = ".github/workflows/nightly.yml"
NIGHT_TITLE = "nightly: night"
# the nightly's own jobs: they run in a run that skipped itself, so they prove nothing ran
OWN_JOBS = ("when", "nightly report", "nightly tell", "nightly green")


def is_ours(run, repo_id):
    """A run of this repository's own nightly.yml on main, started by its schedule or a dispatch."""
    head = (run.get("head_repository") or {}).get("id")
    return (run.get("event") in ("schedule", "workflow_dispatch")
            and head is not None
            and head == (run.get("repository") or {}).get("id") == repo_id
            and run.get("path") == WORKFLOW
            and run.get("head_branch") == "main")


def is_night(run, repo_id):
    return is_ours(run, repo_id) and run.get("display_title") == NIGHT_TITLE


def ran(jobs):
    """Whether any job besides the nightly's own started (a run that skipped itself ran none)."""
    return any(j.get("name") not in OWN_JOBS and j.get("started_at") and j.get("conclusion") != "skipped"
               for j in jobs)


def listing(gh, query):
    """The nightly's runs on main started by its schedule or a dispatch, newest first, 30 of each: a listing by event, so
    a stranger's runs (a fork's PR runs as `pull_request`) can never crowd a night out of it (the review of PR #176).
    The filters narrow; every run is still checked by is_ours."""
    runs = []
    for event in ("schedule", "workflow_dispatch"):
        runs += gh.get("repos/%s/actions/workflows/nightly.yml/runs?branch=main&event=%s%s&per_page=30"
                       % (gh.repo, event, query))["workflow_runs"]
    return sorted(runs, key=lambda r: r.get("created_at", ""), reverse=True)


def night_ran_today(gh, repo_id, today, this_run):
    """Whether another night started jobs today (UTC): the backup schedule's skip. A read that fails raises."""
    for run in listing(gh, "&created=>=%s" % today):
        if run["id"] != this_run and is_night(run, repo_id) and run.get("conclusion") != "cancelled":
            if ran(gh.jobs(run["id"])):
                return run["id"]
    return None


def previous_night(gh, repo_id, this_run, before):
    """The newest finished night before `before` (an ISO time) that ran: its run, or None when there is none among the
    last 30 of each event. A read that fails raises: "unknown" is the caller's to handle, never "none"."""
    for run in listing(gh, "&status=completed"):
        if (run["id"] != this_run and is_night(run, repo_id) and run.get("conclusion") != "cancelled"
                and run.get("created_at", "") < before and ran(gh.jobs(run["id"]))):
            return run
    return None


def main():
    """nightly.yml's `when` job: writes `run=true|false` to $GITHUB_OUTPUT. A trial always runs; a night skips itself
    when another night already ran jobs today. A read that fails runs the night: a second night costs runners, a missing
    one costs a night. Environment: GH_TOKEN, GITHUB_REPOSITORY, GITHUB_REPOSITORY_ID, GITHUB_RUN_ID, NIGHT, GITHUB_OUTPUT.
    """
    import datetime
    import os

    import gh as github

    run = True
    if os.environ.get("NIGHT") == "true":
        gh = github.GitHub.from_env()
        today = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        try:
            other = night_ran_today(gh, int(os.environ["GITHUB_REPOSITORY_ID"]), today, int(os.environ["GITHUB_RUN_ID"]))
        except Exception as e:  # anything at all: a night that cannot tell runs (the review of PR #176)
            print("the day's nights could not be read (%s): this night runs" % type(e).__name__)
            other = None
        if other is not None:
            print("night run %d already ran today: this one skips" % other)
            run = False
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
        f.write("run=%s\n" % ("true" if run else "false"))
    print("runs: %s" % run)
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())
