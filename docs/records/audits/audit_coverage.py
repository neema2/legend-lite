#!/usr/bin/env python3
"""Proof of audit for a pull request: is every commit that changes main code covered by an independent audit?

Usage: audit_coverage.py <repo> <base-ref> <head-sha> <audited-sha>...

An audited sha means an independent audit read the PR's code up to and including that commit. A commit is
covered when it is an ancestor of (or equal to) some audited sha. Only commits the PR brings (not in base) are
checked:
  - a non-merge commit is checked if it changes any file under */src/main/*;
  - a merge commit is checked if its own resolution (git show --remerge-diff) changes any */src/main/* file.
Exit 0 when every checked commit is covered, 1 otherwise.
"""
import subprocess
import sys


def git(repo, *args, check=True):
    return subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True, check=check).stdout


def main_files(repo, args):
    out = git(repo, *args, "--name-only", "--format=")
    return [f for f in out.split("\n") if f and "/src/main/" in f]


def main():
    repo, base, head, *audited = sys.argv[1:]
    if not audited:
        sys.exit("give at least one audited sha")
    commits = git(repo, "rev-list", "--reverse", f"{base}..{head}").split()
    rows, uncovered = [], 0
    for c in commits:
        parents = git(repo, "rev-list", "--parents", "-n1", c).split()[1:]
        if len(parents) > 1:
            touched = main_files(repo, ["show", "--remerge-diff", c])
            kind = "merge"
        else:
            touched = main_files(repo, ["diff", f"{c}^", c])
            kind = "commit"
        if not touched:
            continue
        cover = next((a for a in audited
                      if subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", c, a]).returncode == 0),
                     None)
        subject = git(repo, "log", "-1", "--format=%s", c).strip()[:90]
        rows.append((c[:10], kind, len(touched), cover[:10] if cover else "NOT COVERED", subject))
        uncovered += cover is None
    print(f"proof of audit: {head[:10]} against {base}; audited at {', '.join(a[:10] for a in audited)}")
    print(f"{'commit':10}  {'kind':6}  {'main files':>10}  {'covered by':11}  subject")
    for r in rows:
        print(f"{r[0]:10}  {r[1]:6}  {r[2]:>10}  {r[3]:11}  {r[4]}")
    print(f"{len(rows)} commits change main code; {uncovered} not covered")
    sys.exit(1 if uncovered else 0)


if __name__ == "__main__":
    main()
