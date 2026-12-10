"""TELLING PEOPLE WHAT THE NIGHT FOUND (the simple nightly, 2026-12-09; docs/records/ci-clean-sheet-2026-12-07/
NIGHTLY-SIMPLE.md, and the security review's changes 3 to 5).

    python3 night_tell.py <night-report.json> <summary.md>

Run by nightly.yml's tell job for a night (never a trial), after the report:

1. THE ISSUE. One issue is open exactly while a person has something to do (the report's `to_do`): a night with
   something to do comments there (opening it if none is open), and the first night with nothing to do closes it. It is
   found by its author and its label, never by its title, which anyone can give an issue: opened by
   `github-actions[bot]`, labelled `nightly` (or, once, the bot's older issue titled "nightly: red").
2. THE PULL REQUESTS MERGED SINCE THE LAST NIGHT, when tonight has new failures: each gets one comment naming them. The
   commits between the previous night and tonight (`compare`, which must say "ahead"); their PRs, kept only when merged
   into this repository's main with their merge commit in that range; none when there are more than MAX_PRS, or the
   previous night is unknown or older than MAX_AGE_H (the issue says so instead). A comment holds only test labels
   (checked by the report), family names from a fixed list, and the run's link, never a title, a branch or a name: the
   bot cannot be made to mention or link anything. A hidden marker keeps it to one comment per PR per night (a re-run
   of the night runs this job again).

No issue's or PR's text is read as data, but for the bot's own marker on its own comments.
Environment: GH_TOKEN, GITHUB_REPOSITORY, GITHUB_REPOSITORY_ID, RUN_URL.
"""

import datetime
import json
import os
import sys

import gh as github

BOT = "github-actions[bot]"
LABEL = "nightly"
TITLE = "nightly"
LEGACY_TITLE = "nightly: red"
FAMILIES = ("linux", "linux-arm", "macos", "windows", "cloud")
MAX_PRS = 10
MAX_COMMITS = 100
MAX_AGE_H = 72
MAX_TESTS = 30


def by_bot(item):
    user = item.get("user") or {}
    return user.get("login") == BOT and user.get("type") == "Bot"


def find_issue(gh):
    """The night's open issue: the bot's, labelled `nightly`, or the bot's by its title (the label may be dropped where it
    does not exist yet), or the bot's older one by its old title; or None. Never anyone else's."""
    issues = gh.get("repos/%s/issues?state=open&creator=%s&per_page=100" % (gh.repo, BOT))
    mine = [i for i in issues if "pull_request" not in i and by_bot(i)]
    labelled = [i for i in mine if LABEL in [l.get("name") for l in i.get("labels") or []]]
    titled = [i for i in mine if i.get("title") in (TITLE, LEGACY_TITLE)]
    found = sorted(labelled, key=lambda i: i["number"]) or sorted(titled, key=lambda i: i["number"])
    return found[0]["number"] if found else None


def keep_issue(gh, report, summary):
    issue = find_issue(gh)
    if report["to_do"]:
        if issue is None:
            made = gh.write("POST", "repos/%s/issues" % gh.repo, {"title": TITLE, "body": summary, "labels": [LABEL]})
            return "issue #%d opened" % made["number"], made["number"]
        gh.write("POST", "repos/%s/issues/%d/comments" % (gh.repo, issue), {"body": summary})
        return "issue #%d: something to do" % issue, issue
    if issue is None:
        return "nothing to do, no issue open", None
    gh.write("POST", "repos/%s/issues/%d/comments" % (gh.repo, issue), {"body": summary})
    gh.write("PATCH", "repos/%s/issues/%d" % (gh.repo, issue), {"state": "closed"})
    return "issue #%d closed: nothing to do" % issue, issue


def merged_prs(gh, repo_id, base_sha, head_sha):
    """The PRs merged into main between two nights: (numbers, None), or (None, why not)."""
    cmp_ = gh.get("repos/%s/compare/%s...%s" % (gh.repo, base_sha, head_sha))
    if cmp_.get("status") != "ahead":
        return None, "main is not simply ahead of the previous night (%s)" % cmp_.get("status")
    commits = cmp_.get("commits") or []
    if cmp_.get("total_commits", 0) > MAX_COMMITS or len(commits) != cmp_.get("total_commits", 0):
        return None, "%s commits since the previous night" % cmp_.get("total_commits")
    shas = {c["sha"] for c in commits}
    prs = set()
    for sha in sorted(shas):
        for p in gh.get("repos/%s/commits/%s/pulls" % (gh.repo, sha)):
            base = p.get("base") or {}
            if (p.get("merged_at") and (base.get("repo") or {}).get("id") == repo_id and base.get("ref") == "main"
                    and p.get("merge_commit_sha") in shas):
                prs.add(int(p["number"]))
    if len(prs) > MAX_PRS:
        return None, "%d pull requests merged since the previous night" % len(prs)
    return sorted(prs), None


def comment_text(report, run_url, marker):
    lines = [marker, "The nightly after this pull request merged found new failures (not on the known-red list):"]
    for family in FAMILIES:
        tests = (report.get("new") or {}).get(family) or []
        if tests:
            shown = ", ".join("`%s`" % t for t in tests[:MAX_TESTS])
            lines.append("- %s: %s%s" % (family, shown, " and %d more" % (len(tests) - MAX_TESTS)
                                         if len(tests) > MAX_TESTS else ""))
    lines.append("\nIt may not be this change: the night's issue lists everything. %s" % run_url)
    return "\n".join(lines)


def already_said(gh, pr, marker):
    for page in range(1, 6):
        got = gh.get("repos/%s/issues/%d/comments?per_page=100&page=%d" % (gh.repo, pr, page))
        if any(by_bot(c) and marker in (c.get("body") or "") for c in got):
            return True
        if len(got) < 100:
            return False
    return False


def tell_prs(gh, repo_id, report, run_url, now):
    """The PRs commented on, or why none were."""
    if not report.get("new"):
        return "no new failure tonight: no pull request told", []
    prev = report.get("previous")
    if not prev:
        return "the previous night is unknown: no pull request told", []
    age = now - datetime.datetime.fromisoformat(prev["created_at"].replace("Z", "+00:00"))
    if age > datetime.timedelta(hours=MAX_AGE_H):
        return "the previous night is %d hours old: no pull request told" % (age.total_seconds() // 3600), []
    prs, why = merged_prs(gh, repo_id, prev["sha"], report["sha"])
    if prs is None:
        return why + ": no pull request told", []
    marker = "<!-- nightly-run:%d -->" % report["run"]
    told = []
    for pr in prs:
        if not already_said(gh, pr, marker):
            gh.write("POST", "repos/%s/issues/%d/comments" % (gh.repo, pr), {"body": comment_text(report, run_url, marker)})
            told.append(pr)
    return "told %d pull request(s)" % len(told), told


def tell(gh, repo_id, report, summary, run_url, now):
    """The PRs, then the issue, which is kept whatever the PRs' comments did (the review of PR #176: a failed compare or
    comment ended the job before the issue, on exactly the nights with new failures)."""
    try:
        said, told = tell_prs(gh, repo_id, report, run_url, now)
    except github.ApiError as e:
        said, told = "the pull requests could not be told (%s)" % e, []
    if told:
        summary += "\nTold the pull requests merged since the previous night: %s.\n" % ", ".join("#%d" % n for n in told)
    elif report.get("new"):
        summary += "\nNo pull request told: %s.\n" % said
    what, _ = keep_issue(gh, report, summary)
    return said, what


def main(report_path, summary_path):
    with open(report_path, encoding="utf-8") as f:
        report = json.load(f)
    with open(summary_path, encoding="utf-8") as f:
        summary = f.read()
    gh = github.GitHub.from_env()
    said, what = tell(gh, int(os.environ["GITHUB_REPOSITORY_ID"]), report, summary, os.environ["RUN_URL"],
                      datetime.datetime.now(datetime.timezone.utc))
    print(said)
    print(what)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
