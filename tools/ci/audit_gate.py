"""THE COMMIT STATUS `independent audit` (the merge flow, 2026-12-10: docs/decisions/merge-flow-2026-12-10.md, section
4). .github/workflows/audit.yml runs it on a push to a PR, a comment on one, and a merge-queue entry.

    python3 audit_gate.py   (environment: EVENT, GITHUB_EVENT_PATH, GITHUB_REPOSITORY, GH_TOKEN, RUN_URL)

On a PR not authored by the user's account (USER), it is success only with the user's approving review of its head,
whatever else holds (the merge flow, section 3: someone else's PR lands on the user's approving review). Otherwise,
on a PR's head it is success only when one of these holds:
- a comment by an owner or member of the repository (a collaborator cannot audit their own PR) starts with the record line
  `independent-audit sha=<head> tier=<n> effort=<e> verdict=pass design=<docs/designs/....md|docs/decisions/....md|none:<kind>>`
  (the last record for the head decides), where the tier is at least the paths' (tools/ci/tiers.py, with the AGENTS.md
  the PR would land), the effort at least that tier's, and the design either `none:` with a known kind, or a file at the
  PR's head holding a sign-off line (`**Signed off:** the user, <date>` and the user's quoted words);
- the PR is a revert PR: its diff is exactly one commit on `main`, inverted, which its commits name ("This reverts
  commit <sha>.", as `git revert` writes).
Otherwise it is pending (no record for the head yet) or failure (a record that does not hold, said in the status).

On a merge-queue entry it is success when the PR the entry names has it on its head. A fork's PR gets a read-only token
on a push, so its status is set by the comment that carries its record (a comment's run is this repository's).
"""

import json
import os
import re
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


def _signature(diff, invert=False):
    """A diff's changes, file by file, without line numbers or context, as `git patch-id` compares them: each block of
    changed lines is (the lines removed, the lines added), and inverting a diff swaps the two."""
    files, blocks, minus, plus = {}, None, [], []

    def close():
        if blocks is not None and (minus or plus):
            blocks.append((tuple(plus), tuple(minus)) if invert else (tuple(minus), tuple(plus)))
        minus.clear()
        plus.clear()

    for line in diff.splitlines():
        if line.startswith("diff --git "):
            close()
            blocks = files.setdefault(line.split(" b/", 1)[-1], [])
        elif blocks is None or line.startswith(("+++ ", "--- ", "index ", "new file", "deleted file", "similarity",
                                                "rename ", "old mode", "new mode", "\\ No newline")):
            continue
        elif line.startswith("Binary files"):
            close()
            blocks.append(("binary",))  # a binary change is never matched: such a revert is audited
        elif line.startswith("-"):
            if plus:
                close()
            minus.append(line[1:].rstrip())
        elif line.startswith("+"):
            plus.append(line[1:].rstrip())
        else:  # a hunk header or a context line ends a block
            close()
    close()
    return {f: b for f, b in files.items() if b}


def exact_revert(pr_diff, commit_diff):
    sig = _signature(pr_diff)
    return bool(sig) and sig == _signature(commit_diff, invert=True) and not any(
        blk == ("binary",) for blks in sig.values() for blk in blks)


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

    def pr_diff(self, n):
        return self.api.raw("repos/%s/pulls/%d" % (self.repo, n), accept="application/vnd.github.diff")

    def commit_diff(self, sha):
        parent = self.api.get("repos/%s/commits/%s" % (self.repo, sha))["parents"][0]["sha"]
        return self.api.raw("repos/%s/compare/%s...%s" % (self.repo, parent, sha), accept="application/vnd.github.diff")

    def on_branch(self, sha, branch):
        status = self.api.get("repos/%s/compare/%s...%s" % (self.repo, sha, branch))["status"]
        return status in ("ahead", "identical")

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


def revert_of(repo, n, pr):
    """The commit on the base branch this PR exactly reverts, or None."""
    named = {m for c in repo.commits(n) for m in REVERTS.findall((c.get("commit") or {}).get("message") or "")}
    if len(named) != 1:
        return None
    sha = named.pop()
    if not repo.on_branch(sha, pr["base"]["ref"]):
        return None
    return sha if exact_revert(repo.pr_diff(n), repo.commit_diff(sha)) else None


def approved(reviews, head):
    """The user's last deciding review approves this head."""
    mine = [r for r in reviews if (r.get("user") or {}).get("login") == USER
            and r.get("state") in ("APPROVED", "CHANGES_REQUESTED", "DISMISSED")]
    return bool(mine) and mine[-1]["state"] == "APPROVED" and mine[-1].get("commit_id") == head


def gate_pr(repo, n):
    """(head, state, description) for PR n."""
    pr = repo.pr(n)
    head = pr["head"]["sha"]
    if (pr.get("user") or {}).get("login") != USER and not approved(repo.reviews(n), head):
        return head, "pending", "someone else's PR: waiting for the user's approving review of %s" % head[:10]
    sha = revert_of(repo, n, pr)
    if sha:
        return head, "success", "a revert PR: the exact git revert of %s" % sha[:10]
    read = lambda path: repo.file_at(path, head)
    named = tiers.agents_docs(read("AGENTS.md") or "")
    paths_tier = tiers.pr_tier(repo.files(n), named)
    state, why = judge(head, repo.comments(n), paths_tier, read)
    return head, state, why


def queue_pr(head_ref):
    m = re.search(r"/pr-(\d+)-[0-9a-f]+$", head_ref or "")
    return int(m.group(1)) if m else None


def run(event, payload, repo, url):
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
    if event in ("pull_request", "pull_request_review"):
        n = payload["pull_request"]["number"]
    elif event == "issue_comment":
        if "pull_request" not in payload["issue"]:
            print("a comment on an issue, not a PR: nothing to do")
            return 0
        n = payload["issue"]["number"]
    else:
        raise SystemExit("audit_gate: no event %r" % event)
    head, state, why = gate_pr(repo, n)
    print("PR #%d at %s: %s (%s)" % (n, head[:10], state, why))
    repo.set_status(head, state, why, url)
    return 0


def main():
    env = os.environ
    with open(env["GITHUB_EVENT_PATH"], encoding="utf-8") as f:
        payload = json.load(f)
    return run(env["EVENT"], payload, Repo(gh.GitHub.from_env()), env.get("RUN_URL", ""))


if __name__ == "__main__":
    sys.exit(main())
