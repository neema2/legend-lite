"""WHAT A PR RUNS BEYOND LINUX x86, from the last night (the nightly redesign, 2026-12-08;
docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-DESIGN.md §4.1; the user: "Only the failed targets", and "Yes, failed
targets on PRs" for the heavy and Linux x86 reds). gate.yml's plan job calls it once it has read the night.

    python3 night_plan.py --verdict <night-verdict.json> | --no-night | --unread <why> | --fallback <families>
                          [--label-all] [--dispatch <all|linux|macos|windows|linux-arm>]

Writes `key=value` lines for $GITHUB_OUTPUT:
- `macos`, `windows`, `linux-arm`: the whole platform joins (the label, a dispatch, a night that failed to build there,
  a night that could not be read: fail closed, or a night with no verdict, read by its jobs' names: --fallback);
- `<p>-reds` and `<p>-tests`, `<p>-builds`: one job of a red platform's failed targets, when it does not join whole;
- `linux-reds`, `linux-tests`, `linux-builds`: one Linux x86 job, uncached, of the night's red Linux x86 targets, its
  extra lanes' included (NIGHTLY-DESIGN.md §9.5). The cloud's red, and a Linux red with no target named, go to the issue
  only.
"""

import argparse
import json
import sys

WHOLE = ("macos", "windows", "linux-arm")


def plan(verdict=None, unread=None, fallback=(), label_all=False, dispatch=None):
    out = {p: False for p in WHOLE}
    reds = {p: ([], []) for p in WHOLE + ("linux",)}
    notes = []
    if dispatch is not None:
        for p in WHOLE:
            out[p] = dispatch in ("all", p)
        return out, reds, ["a dispatch: %s" % dispatch]
    if label_all:
        notes.append("the label run-platforms: macOS, Windows and Linux ARM join")
        for p in WHOLE:
            out[p] = True
    if unread:
        notes.append("%s: every platform joins (fail closed)" % unread)
        for p in WHOLE:
            out[p] = True
    elif fallback:
        for p in fallback:
            if p in WHOLE:
                out[p] = True
                notes.append("the last night is red on %s and carries no verdict: the whole platform joins" % p)
    elif verdict is not None:
        fams = verdict.get("families", {})
        for p in WHOLE:
            f = fams.get(p) or {}
            if not f.get("red"):
                continue
            if f.get("whole") or not (f.get("tests") or f.get("builds")):
                out[p] = True
                notes.append("the last night failed to build on %s: the whole platform joins" % p)
            else:
                reds[p] = (list(f.get("tests", [])), list(f.get("builds", [])))
                notes.append("the last night is red on %s: its %d failed target(s) join" % (p, len(f.get("tests", [])) + len(f.get("builds", []))))
        tests, builds = [], []
        for fam in ("linux",):
            f = fams.get(fam) or {}
            if f.get("red") and not f.get("whole"):
                tests += f.get("tests", [])
                builds += f.get("builds", [])
                notes.append("the last night is red on %s: its failed targets join, uncached" % fam)
            elif f.get("red"):
                notes.append("the last night is red on %s with no target named: the issue only" % fam)
        if (fams.get("cloud") or {}).get("red"):
            notes.append("the last night is red on the cloud databases: the issue only")
        reds["linux"] = (sorted(set(tests)), sorted(set(builds)))
    for p in WHOLE:
        if out[p]:
            reds[p] = ([], [])
    return out, reds, notes


def lines(out, reds):
    res = ["%s=%s" % (p, "true" if out[p] else "false") for p in WHOLE]
    for p, (tests, builds) in reds.items():
        res.append("%s-reds=%s" % (p, "true" if (tests or builds) else "false"))
        res.append("%s-tests=%s" % (p, " ".join(tests)))
        res.append("%s-builds=%s" % (p, " ".join(builds)))
    return res


def main(argv):
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--verdict")
    g.add_argument("--no-night", action="store_true")
    g.add_argument("--unread")
    g.add_argument("--fallback")
    ap.add_argument("--label-all", action="store_true")
    ap.add_argument("--dispatch")
    a = ap.parse_args(argv)
    verdict = None
    if a.verdict:
        with open(a.verdict, encoding="utf-8") as f:
            verdict = json.load(f)
    fallback = [p for p in (a.fallback or "").split(",") if p]
    out, reds, notes = plan(verdict, a.unread, fallback, a.label_all, a.dispatch)
    for n in notes:
        print(n, file=sys.stderr)
    print("\n".join(lines(out, reds)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
