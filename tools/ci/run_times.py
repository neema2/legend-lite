"""A CI RUN'S TEST TIMES, for tools/ci/repack.sh (the CI clean sheet, 2026-12-08).

    python3 tools/ci/run_times.py <run id> [<run id> ...] > times.tsv

Reads each Linux job's log of the runs (gh api) and writes `target<TAB>seconds`: the wall time Bazel's summary gives
each test (`//pkg:t  PASSED in 12.3s`, a line per test since .bazelrc's `test:ci --test_summary=short`), the most a
target took over the runs. Wall time, not the time inside the JVM: the packing measured a core test 24% short and a
PCT target 2.5 times short by its test.xml (run 47978610275), and a browser test's test.xml carries no time at all.
A sharded target's line is its slowest shard's.
"""

import json
import re
import subprocess
import sys

LINE = re.compile(r"^\S+ (//\S+)\s+(?:\(cached\) )?(?:PASSED|FLAKY|FAILED) in ([0-9.]+)s", re.M)


def gh(path):
    return subprocess.run(["gh", "api", path], capture_output=True, text=True, check=True).stdout


def main(runs):
    times = {}
    for run in runs:
        jobs = json.loads(gh("repos/{owner}/{repo}/actions/runs/%s/jobs?per_page=100" % run))["jobs"]
        for job in jobs:
            if not job["name"].startswith("linux /") or job["conclusion"] in (None, "skipped"):
                continue
            for target, seconds in LINE.findall(gh("repos/{owner}/{repo}/actions/jobs/%s/logs" % job["id"])):
                times[target] = max(times.get(target, 0.0), float(seconds))
    for target, seconds in sorted(times.items()):
        print("%s\t%.1f" % (target, seconds))


if __name__ == "__main__":
    main(sys.argv[1:])
