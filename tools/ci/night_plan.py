"""WHAT A PR RUNS BEYOND LINUX x86, from the last night (the nightly redesign, 2026-12-08; the one rule of 2026-12-09:
docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-AND-PRS.md, the design of record). gate.yml's plan job calls it once it
has read the night.

    python3 night_plan.py --verdict <night-verdict.json> | --no-night | --unread <why>
                          [--label-all] [--dispatch <all|linux|macos|windows|linux-arm>]

Writes `key=value` lines for $GITHUB_OUTPUT:
- `macos`, `windows`, `linux-arm`: the whole platform joins -- by the label run-platforms or a dispatch, and nothing
  else (2026-12-09: a night never sends a whole platform; a night that cannot be read sends nothing, "way too heavy for
  PR", and the PR's run says so in a warning);
- `<p>-reds` and `<p>-groups` for each platform (linux, linux-arm, macos, windows): the night's red tests -- each test
  that failed or did not get tested -- as a JSON list of jobs, one for each night shard that held any:
  `[{"key", "targets", "tz"}]`, run afresh on that platform (gates-run.yml's mode targets). The night's measurements,
  cloud tests and checks went to the issue alone (night_report.py) and are not in the verdict's groups.

A verdict from before the one rule (version 1: `whole`, `tests`, `builds`) is read by its tests alone, as one job.

A verdict whose job keys are not plain names, or whose tests are not plain labels, is read as a night that cannot be
read (the landing audit of 2026-12-09): this repository's report writes nothing else, and a test that is not a label
would reach Bazel's command line as a flag.
"""

import argparse
import json
import re
import sys

WHOLE = ("macos", "windows", "linux-arm")
PLATFORMS = ("linux",) + WHOLE
# a shard's key (tools/ci/shards*.json) and a test's label as the shard maps write them
KEY = re.compile(r"^[A-Za-z0-9_-]+$")
LABEL = re.compile(r"^//[A-Za-z0-9_./+-]*:[A-Za-z0-9_./+=,@~-]+$")


def groups_of(f):
    """A family's jobs of red tests: the verdict's groups, or a version-1 verdict's tests as one."""
    if "groups" in f:
        return [{"key": g["key"], "targets": " ".join(g["tests"]), "tz": bool(g.get("tz"))} for g in f["groups"] if g["tests"]]
    tests = f.get("tests") or []
    return [{"key": "night", "targets": " ".join(tests), "tz": False}] if tests else []


def checked(groups):
    """The groups as they are, or a ValueError when a key is not a plain name or a test not a plain label."""
    for g in groups:
        if not KEY.match(str(g["key"])) or not all(LABEL.match(t) for t in g["targets"].split()):
            raise ValueError("job %r names something that is not a plain test label" % g["key"])
    return groups


def plan(verdict=None, unread=None, label_all=False, dispatch=None):
    out = {p: False for p in WHOLE}
    groups = {p: [] for p in PLATFORMS}
    notes = []
    if dispatch is not None:
        for p in WHOLE:
            out[p] = dispatch in ("all", p)
        return out, groups, ["a dispatch: %s" % dispatch]
    if label_all:
        notes.append("the label run-platforms: macOS, Windows and Linux ARM join")
        for p in WHOLE:
            out[p] = True
    if unread:
        # FAIL OPEN (the user, 2026-12-09: a whole platform on every PR was "way too heavy for PR"; until then every
        # platform joined): the PR runs as normal, and gate.yml's plan job says so in a warning
        notes.append("%s: the last night's red tests do not run here" % unread)
    elif verdict is not None:
        fams = verdict.get("families", {})
        try:
            read = {p: checked(groups_of(fams.get(p) or {})) for p in PLATFORMS}
        except ValueError as e:
            # read as unread: fail open, as above, and say so
            print("::warning ::the last night's verdict is not one this repository's report wrote (%s): its red tests "
                  "do not run here" % e, file=sys.stderr)
            return out, groups, notes + ["the last night's verdict could not be read: its red tests do not run here"]
        for p in PLATFORMS:
            f = fams.get(p) or {}
            groups[p] = read[p]
            if groups[p]:
                n = sum(len(g["targets"].split()) for g in groups[p])
                notes.append("the last night is red on %s: %d test(s) join, afresh, in %d job(s)" % (p, n, len(groups[p])))
            elif f.get("red"):
                notes.append("the last night is red on %s with no test to run: the issue alone" % p)
        if (fams.get("cloud") or {}).get("red"):
            notes.append("the last night is red on the cloud databases: the issue alone")
    return out, groups, notes


def lines(out, groups):
    res = ["%s=%s" % (p, "true" if out[p] else "false") for p in WHOLE]
    for p in PLATFORMS:
        res.append("%s-reds=%s" % (p, "true" if groups[p] else "false"))
        res.append("%s-groups=%s" % (p, json.dumps(groups[p], separators=(",", ":"), sort_keys=True)))
    return res


def main(argv):
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--verdict")
    g.add_argument("--no-night", action="store_true")
    g.add_argument("--unread")
    ap.add_argument("--label-all", action="store_true")
    ap.add_argument("--dispatch")
    a = ap.parse_args(argv)
    verdict = None
    if a.verdict:
        with open(a.verdict, encoding="utf-8") as f:
            verdict = json.load(f)
    out, groups, notes = plan(verdict, a.unread, a.label_all, a.dispatch)
    for n in notes:
        print(n, file=sys.stderr)
    print("\n".join(lines(out, groups)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
