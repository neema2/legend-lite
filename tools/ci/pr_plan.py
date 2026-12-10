"""WHAT A PR (OR A PUSH TO MAIN) RUNS BEYOND LINUX x86 (the simple nightly, 2026-12-09:
docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md). gate.yml's plan job.

    python3 pr_plan.py   (environment: EVENT, LABELS, PLATFORMS, FORK; writes to $GITHUB_OUTPUT)

PRs never read the night: the night and the PRs share only the cache. What joins is asked for:
- `macos`, `windows`, `linux-arm`: the whole platform, by the label `run-platforms`, or a dispatch's `platforms`;
- `heavy`: the nightly's extra lanes, by the label `run-heavy`;
- `cloud`: the cloud databases, by the label `run-cloud`, never on a fork's PR (it gets no secrets: its jobs could only
  fail).
Every value written is `true` or `false`.
"""

import json
import os
import sys

WHOLE = ("macos", "windows", "linux-arm")


def plan(event, labels, platforms, fork):
    if event == "workflow_dispatch":
        out = {p: platforms in ("all", p) for p in WHOLE}
        out.update(heavy=False, cloud=False)
        return out
    out = {p: "run-platforms" in labels for p in WHOLE}
    out.update(heavy="run-heavy" in labels, cloud="run-cloud" in labels and not fork)
    return out


def main():
    env = os.environ
    try:
        labels = [l for l in json.loads(env.get("LABELS") or "[]") or [] if isinstance(l, str)]
    except ValueError:
        labels = []
    out = plan(env.get("EVENT", ""), labels, env.get("PLATFORMS", ""), env.get("FORK") == "true")
    with open(env["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
        for k, v in out.items():
            f.write("%s=%s\n" % (k, "true" if v else "false"))
    for k, v in out.items():
        print("%s: %s" % (k, v))
    return 0


if __name__ == "__main__":
    sys.exit(main())
