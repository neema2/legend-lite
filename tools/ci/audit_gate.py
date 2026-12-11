"""THE COMMIT STATUS `independent audit` (the merge flow, 2026-12-10: docs/decisions/merge-flow-2026-12-10.md, section
6). .github/workflows/audit.yml runs it on a push to a PR, a review of one, a comment on one, and a merge-queue entry.

    python3 audit_gate.py   (environment: EVENT, GITHUB_EVENT_PATH, GITHUB_REPOSITORY, GH_TOKEN, RUN_URL)

On a PR's head it is success only when one of these holds, and, on a PR not authored by the user's account (USER),
the user's last deciding review also approves that head (the merge flow, section 3: someone else's PR needs the same
and the user's approving review):
- a comment by an owner or member of the repository (a collaborator cannot audit their own PR) starts with the
  record line `independent-audit sha=<head> tier=<n> effort=<e> verdict=pass design=<design>` (the last record for
  the head decides), where the tier is at least the paths' (tools/ci/tiers.py, with the AGENTS.md and shrink_only.py
  the PR would land, and the text of each Java test it changes, at its head and its base), the effort at least that
  tier's, and the design either `none:` with a known kind, or a file in docs/designs/ or docs/decisions/ at the PR's
  head holding a sign-off line (`**Signed off:** the user, <date>` and the user's quoted words); the comments are the
  PR's as listed, and on a comment's event that comment as the event has it (or without it, when deleted);
- the PR is a revert PR: its commits name one commit on its base branch ("This reverts commit <sha>.", as `git revert`
  writes), and it undoes exactly that commit, by content (exact_revert, over history fetched without file contents).
Otherwise it is pending (no record for the head yet) or failure (a record that does not hold, said in the status).

On a merge-queue entry it is success when the PR the entry names has it on its head. A fork's PR gets a read-only token
on a push, so its status is set by the comment that carries its record (a comment's run is this repository's).
"""

import json
import os
import re
import subprocess
import sys

import gh
import tiers

CONTEXT = "independent audit"
MEMBERS = ("OWNER", "MEMBER")
# the user's own account, which agents act as on GitHub (the merge flow, section 6's limits)
USER = "neema2"
KINDS = ("fix", "test", "refactor", "revert", "bump", "docs")
RECORD = re.compile(r"^independent-audit sha=([0-9a-f]{40}) tier=([0-9]) effort=(\w+) verdict=(pass|fail) design=(\S+)\s*$")
SIGNED = re.compile(r"^\*\*Signed off:\*\* the user, \d{4}-\d{2}-\d{2}\b(?:(?!\n\s*\n).)*?\"[^\"]+\"", re.M | re.S)
DESIGN = re.compile(r"^docs/(?:designs|decisions)/[^/\s]+\.md$")
REVERTS = re.compile(r"This reverts commit ([0-9a-f]{40})")


def with_woken(comments, action, comment):
    """The PR's listed comments with the one whose event woke the gate, as the event has it: GitHub's list lags the
    event by seconds, so a gate reading the list alone missed the very record that woke it (2026-12-11: run
    48745167186 on #211, for comment 7614625302 made three seconds before; run 48676553480 on #210). The event's
    comment takes the place of a listed one of its id (an edit's new body); a deleted one is dropped."""
    out = [c for c in comments if c.get("id") != comment["id"]]
    return out if action == "deleted" else out + [comment]


def records(comments, head):
    """The record lines of members' comments for this head, oldest first."""
    out = []
    for c in sorted(comments, key=lambda c: c.get("created_at") or ""):
        if c.get("author_association") not in MEMBERS:
            continue
        first = (c.get("body") or "").lstrip().split("\n", 1)[0].strip()
        m = RECORD.match(first)
        if m and m.group(1) == head:
            out.append({"tier": int(m.group(2)), "effort": m.group(3), "verdict": m.group(4), "design": m.group(5)})
    return out


def signed_off(text):
    return bool(text and SIGNED.search(text))


def judge_record(rec, paths_tier, read_file):
    """None when the record holds, else why not. read_file(path) is the file at the PR's head, or None."""
    if rec["verdict"] != "pass":
        return "the audit's verdict is fail"
    if rec["tier"] < paths_tier:
        return "tier %d is below the paths' tier %d" % (rec["tier"], paths_tier)
    if rec["tier"] not in tiers.EFFORT:
        return "no tier %d" % rec["tier"]
    if not tiers.effort_at_least(rec["effort"], tiers.EFFORT[rec["tier"]]):
        return "effort %s is below tier %d's %s" % (rec["effort"], rec["tier"], tiers.EFFORT[rec["tier"]])
    design = rec["design"]
    if design.startswith("none:"):
        return None if design[5:] in KINDS else "no design kind %r" % design[5:]
    if not DESIGN.match(design):
        return "design %s is not a file in docs/designs/ or docs/decisions/" % design
    if not signed_off(read_file(design)):
        return "design %s holds no sign-off line" % design
    return None


def judge(head, comments, paths_tier, read_file):
    """(state, description) for a PR's head that is not a revert PR."""
    recs = records(comments, head)
    if not recs:
        return "pending", "no audit record for %s yet (tier %d)" % (head[:10], paths_tier)
    why = judge_record(recs[-1], paths_tier, read_file)
    if why:
        return "failure", why
    return "success", "audited at tier %d, %s" % (recs[-1]["tier"], recs[-1]["effort"])


class Git:
    """The git the revert check reads, in the checked-out repository (cwd), never a working tree's files."""

    def __init__(self, cwd=None):
        self.cwd = cwd

    def __call__(self, *args):
        return subprocess.run(["git", "--literal-pathspecs", *args], cwd=self.cwd, check=True, capture_output=True,
                              text=True).stdout

    def fetch(self, n, base):
        """The base branch's and the PR's history without file contents; git's merge fetches the few it needs."""
        shallow = self("rev-parse", "--is-shallow-repository").strip() == "true"
        self("fetch", "-q", "--filter=blob:none", *(["--unshallow"] if shallow else []), "origin",
             "+refs/heads/%s:refs/remotes/origin/%s" % (base, base), "+refs/pull/%d/head:refs/remotes/pr/%d" % (n, n))
        return "refs/remotes/pr/%d" % n, "refs/remotes/origin/%s" % base


def exact_revert(git, head, base, commit):
    """Whether the PR's head is exactly what `git revert <commit>` onto its merge-base `base` makes: the tree of git's
    own three-way merge for a revert (merge-base `commit`, ours `base`, theirs `commit`'s first parent), compared with
    the head's tree. So a revert of an older commit that later changes left intact is exact, as git makes it; one with
    a conflict, or with any other change, is not, and is audited. (The audit of #205: comparing diff text failed about
    7% of real reverts, git grouping a reverse diff's lines differently; comparing blobs failed every revert of a file
    changed since.) Modes, renames, binary and empty files are what git's merge makes of them."""
    parent = git("rev-parse", commit + "^1").strip()
    try:
        tree = git("merge-tree", "--write-tree", "--merge-base=" + commit, base, parent).split("\n", 1)[0].strip()
    except subprocess.CalledProcessError as e:  # a conflict (exit 1), or git failed: not shown to be git's own revert
        print("git merge-tree exited %d: %s" % (e.returncode, (e.stderr or "").strip()[:300]))
        return False
    return tree == git("rev-parse", head + "^{tree}").strip()


class Repo:
    """The reads the gate makes, through tools/ci/gh.py."""

    def __init__(self, api):
        self.api, self.repo = api, api.repo

    def pr(self, n):
        return self.api.get("repos/%s/pulls/%d" % (self.repo, n))

    def _pages(self, path, cap=30):
        out = []
        for page in range(1, cap + 1):
            got = self.api.get("%s%sper_page=100&page=%d" % (path, "&" if "?" in path else "?", page))
            out += got
            if len(got) < 100:
                return out
        raise gh.ApiError("%s: more than %d items" % (path, cap * 100))

    def files(self, n):
        paths = []
        for f in self._pages("repos/%s/pulls/%d/files" % (self.repo, n)):
            paths.append(f["filename"])
            if f.get("previous_filename"):
                paths.append(f["previous_filename"])
        return paths

    def comments(self, n):
        return self._pages("repos/%s/issues/%d/comments" % (self.repo, n))

    def commits(self, n):
        return self._pages("repos/%s/pulls/%d/commits" % (self.repo, n), cap=3)

    def file_at(self, path, ref):
        try:
            return self.api.raw("repos/%s/contents/%s?ref=%s" % (self.repo, path, ref))
        except gh.ApiError as e:
            if e.status == 404:
                return None
            raise

    def reviews(self, n):
        return self._pages("repos/%s/pulls/%d/reviews" % (self.repo, n), cap=3)

    def status_of(self, sha):
        for s in self.api.get("repos/%s/commits/%s/statuses?per_page=100" % (self.repo, sha)):
            if s.get("context") == CONTEXT:
                return s.get("state")  # newest first
        return None

    def set_status(self, sha, state, description, url):
        self.api.write("POST", "repos/%s/statuses/%s" % (self.repo, sha),
                       {"state": state, "context": CONTEXT, "description": description[:140], "target_url": url})


def revert_of(repo, n, pr, git):
    """The commit on the base branch this PR exactly reverts, or None. Only a PR whose commits name one reverted commit
    ("This reverts commit <sha>.") is fetched and compared. A read that fails is None, never an error: the record then
    decides (the audit of #205, M2)."""
    try:
        named = {m for c in repo.commits(n) for m in REVERTS.findall((c.get("commit") or {}).get("message") or "")}
        if len(named) != 1:
            return None
        sha, base = named.pop(), pr["base"]["ref"]
        head_ref, base_ref = git.fetch(n, base)
        head = pr["head"]["sha"]
        if git("rev-parse", head_ref).strip() != head:
            return None  # the PR moved since this event: the next event judges the new head
        git("merge-base", "--is-ancestor", sha, base_ref)  # on the base branch, or CalledProcessError
        base_at = git("merge-base", head, base_ref).strip()
        return sha if exact_revert(git, head, base_at, sha) else None
    except (gh.ApiError, subprocess.CalledProcessError, OSError, ValueError) as e:
        print("not read as a revert PR: %s" % e)
        return None


def approved(reviews, head):
    """The user's last deciding review approves this head."""
    mine = [r for r in reviews if (r.get("user") or {}).get("login") == USER
            and r.get("state") in ("APPROVED", "CHANGES_REQUESTED", "DISMISSED")]
    return bool(mine) and mine[-1]["state"] == "APPROVED" and mine[-1].get("commit_id") == head


# the most Java tests whose text the gate reads for ArchUnit; past it, every such test counts as a guard (tier 2)
ARCHUNIT_READS = 100


def classes(paths, read, read_base):
    """tiers.pr_tier's classes from the files the PR would land: what AGENTS.md names, what shrink_only.py watches,
    and which of the PR's Java tests import ArchUnit at its head or at its base (a guard deleted, or rewritten without
    ArchUnit, is still a guard's change: the audit of #205's second round). The texts are read only when they could
    raise the PR's tier: not when its other paths already make it tier 2."""
    named = tiers.agents_docs(read("AGENTS.md") or "")
    watch = tiers.watched(read("tools/guards/shrink_only.py") or "")
    if tiers.pr_tier(paths, named, watch) == 2:
        return named, watch, frozenset()
    maybe = [p for p in paths if tiers.may_be_archunit(p)]
    if len(maybe) > ARCHUNIT_READS:
        return named, watch, frozenset(maybe)
    return named, watch, frozenset(p for p in maybe
                                   if tiers.ARCHUNIT in (read(p) or "") or tiers.ARCHUNIT in (read_base(p) or ""))


def gate_pr(repo, n, git, woken=None):
    """(head, state, description) for PR n. `woken` is the comment event that woke the gate, (action, comment), or
    None."""
    pr = repo.pr(n)
    head = pr["head"]["sha"]
    if (pr.get("user") or {}).get("login") != USER and not approved(repo.reviews(n), head):
        return head, "pending", "someone else's PR: waiting for the user's approving review of %s" % head[:10]
    sha = revert_of(repo, n, pr, git)
    if sha:
        return head, "success", "a revert PR: the exact git revert of %s" % sha[:10]
    read = lambda path: repo.file_at(path, head)
    read_base = lambda path: repo.file_at(path, pr["base"]["sha"])
    paths = repo.files(n)
    paths_tier = tiers.pr_tier(paths, *classes(paths, read, read_base))
    comments = repo.comments(n)
    if woken:
        comments = with_woken(comments, *woken)
    state, why = judge(head, comments, paths_tier, read)
    return head, state, why


def queue_pr(head_ref):
    m = re.search(r"/pr-(\d+)-[0-9a-f]+$", head_ref or "")
    return int(m.group(1)) if m else None


def run(event, payload, repo, url, git=None):
    if event == "merge_group":
        mg = payload["merge_group"]
        n = queue_pr(mg.get("head_ref"))
        if n is None:
            repo.set_status(mg["head_sha"], "failure", "no PR named in %s" % mg.get("head_ref"), url)
            return 1
        ok = repo.status_of(repo.pr(n)["head"]["sha"]) == "success"
        repo.set_status(mg["head_sha"], "success" if ok else "failure",
                        "PR #%d %s an audit on its head" % (n, "has" if ok else "lacks"), url)
        return 0
    woken = None
    if event in ("pull_request", "pull_request_review"):
        n = payload["pull_request"]["number"]
    elif event == "issue_comment":
        if "pull_request" not in payload["issue"]:
            print("a comment on an issue, not a PR: nothing to do")
            return 0
        n = payload["issue"]["number"]
        woken = (payload["action"], payload["comment"])
    else:
        raise SystemExit("audit_gate: no event %r" % event)
    head, state, why = gate_pr(repo, n, git, woken)
    print("PR #%d at %s: %s (%s)" % (n, head[:10], state, why))
    repo.set_status(head, state, why, url)
    return 0


def main():
    env = os.environ
    with open(env["GITHUB_EVENT_PATH"], encoding="utf-8") as f:
        payload = json.load(f)
    return run(env["EVENT"], payload, Repo(gh.GitHub.from_env()), env.get("RUN_URL", ""), Git())


if __name__ == "__main__":
    sys.exit(main())
