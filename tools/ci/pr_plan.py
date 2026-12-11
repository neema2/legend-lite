"""WHAT A PR (OR A PUSH TO MAIN) RUNS BEYOND LINUX x86 (the simple nightly, 2026-12-09:
docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md). gate.yml's plan job.

    python3 pr_plan.py   (environment: EVENT, LABELS, PLATFORMS, FORK; for `tests`, GITHUB_REPOSITORY, GH_TOKEN, PR,
                          MG_BASE, MG_HEAD, SHA, REPO_ID; writes to $GITHUB_OUTPUT)

PRs never read the night: the night and the PRs share only the cache. What joins is asked for:
- `macos`, `windows`, `linux-arm`: the whole platform, by the label `run-platforms`, or a dispatch's `platforms`;
- `heavy`: the nightly's extra lanes (//gates:nightly_extra: the measurements and the scale tests, since CI where Bazel
  judges' PR 5, 2026-12-10, moved the heavy correctness tests -- the server databases, PCT's other lanes, the corpora --
  into the lanes every PR runs), by the label `run-heavy`;
- `cloud`: the cloud databases, by the label `run-cloud`, never on a fork's PR (it gets no secrets: its jobs could only
  fail).
- `tests`: whether the run tests anything at all (the merge flow, 2026-12-10: docs/decisions/merge-flow-2026-12-10.md,
  section 6). Not for a PR or a merge-queue entry that only adds or edits what no test reads (Markdown, which
  //tools/guards:markdown_inputs_test holds no test reads, and a root progress*.txt: the paths gate.yml once ignored;
  a deleted or renamed one is tested, since a BUILD rule may name it: //python:wheel_test reads
  //:THIRD_PARTY_NOTICES.md),
  so `gates green` reports on a documentation PR in a minute; not for a push to main of a commit the merge queue
  already tested green, so the queue's run replaces main's instead of adding one. When it is false every other value is
  false too. A read that fails, or a change too large to list, tests.
Every value written is `true` or `false`.
"""

import fnmatch
import json
import os
import sys

import gh
import tiers

WHOLE = ("macos", "windows", "linux-arm")
GATE = ".github/workflows/gate.yml"


# Markdown whose text a test reads: an edit to one is tested. The list is tools/ci/tiers.py's (a hand list: a second
# such file is tested only once it is named there; markdown_inputs_test's blind spot is its own follow-up)
READ_BY_TESTS = tiers.READ_BY_TESTS
# a file the change adds or edits; a deleted or renamed one may be named by a BUILD rule (the audit of #205, S3)
EDITS = ("added", "modified", "changed")


def inert(path, status="modified"):
    """A change no test reads: an added or edited path gate.yml's paths-ignore once listed, but the Markdown a test
    reads."""
    if path in READ_BY_TESTS or status not in EDITS:
        return False
    return path.endswith(".md") or ("/" not in path and fnmatch.fnmatchcase(path, "progress*.txt"))


def tests_needed(event, changed, queue_tested):
    """`changed` is the change's (path, status) pairs, or None when unknown; `queue_tested`, whether a push's commit
    passed the queue."""
    if event == "push" and queue_tested:
        return False
    if event in ("pull_request", "merge_group") and changed and all(inert(p, s) for p, s in changed):
        return False
    return True


def plan(event, labels, platforms, fork, tests=True):
    if event == "workflow_dispatch":
        out = {p: platforms in ("all", p) for p in WHOLE}
        out.update(heavy=False, cloud=False, tests=True)
        return out
    out = {p: tests and "run-platforms" in labels for p in WHOLE}
    out.update(heavy=tests and "run-heavy" in labels, cloud=tests and "run-cloud" in labels and not fork, tests=tests)
    return out


def _pairs(files):
    return [(x, f.get("status", "")) for f in files for x in (f["filename"], f.get("previous_filename")) if x]


def changed_paths(api, event, env):
    """The change's (path, status) pairs (both names of a rename), or None when they cannot be listed."""
    if event == "pull_request":
        paths = []
        for page in range(1, 31):
            got = api.get("repos/%s/pulls/%s/files?per_page=100&page=%d" % (api.repo, env["PR"], page))
            paths += _pairs(got)
            if len(got) < 100:
                return paths
        return None
    if event == "merge_group":
        files = api.get("repos/%s/compare/%s...%s" % (api.repo, env["MG_BASE"], env["MG_HEAD"])).get("files") or []
        # the compare lists at most 300 files: a longer change is tested
        return None if len(files) >= 300 else _pairs(files)
    return None


def queue_tested(api, sha, repo_id):
    runs = api.get("repos/%s/actions/runs?head_sha=%s&event=merge_group&status=success&per_page=100"
                   % (api.repo, sha))["workflow_runs"]
    return any(r.get("path") == GATE and (r.get("head_repository") or {}).get("id") == repo_id for r in runs)


def decide_tests(api, event, env):
    try:
        if event == "push":
            return tests_needed(event, None, queue_tested(api, env["SHA"], int(env["REPO_ID"])))
        return tests_needed(event, changed_paths(api, event, env), False)
    except (gh.ApiError, KeyError, ValueError) as e:
        print("::warning ::could not tell what the change touches (%s): testing everything" % e)
        return True


def main():
    env = os.environ
    try:
        labels = [l for l in json.loads(env.get("LABELS") or "[]") or [] if isinstance(l, str)]
    except ValueError:
        labels = []
    event = env.get("EVENT", "")
    tests = True
    if event in ("pull_request", "merge_group", "push"):
        tests = decide_tests(gh.GitHub.from_env(), event, env)
    out = plan(event, labels, env.get("PLATFORMS", ""), env.get("FORK") == "true", tests)
    with open(env["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
        for k, v in out.items():
            f.write("%s=%s\n" % (k, "true" if v else "false"))
    for k, v in out.items():
        print("%s: %s" % (k, v))
    return 0


if __name__ == "__main__":
    sys.exit(main())
