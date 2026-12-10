"""A CI RUN'S TEST TIMES, for tools/ci/repack.sh (the CI clean sheet, 2026-12-08).

    python3 tools/ci/run_times.py <run id> [<run id> ...] > times.tsv

Reads the log of each x86 Linux shard of the runs (gh api; the late shards, `linux /`, and since 2026-12-08's audit the
early ones, `linux-early /`, which it missed) and writes `target<TAB>seconds`: the wall time Bazel's summary gives
each test (`//pkg:t  PASSED in 12.3s`, a line per test since .bazelrc's `test:ci --test_summary=short`), the most a
target took over the runs. Wall time, not the time inside the JVM: the packing measured a core test 24% short and a
PCT target 2.5 times short by its test.xml (run 47978610275), and a browser test's test.xml carries no time at all.
A sharded target's line is its slowest shard's.
"""

import json
import re
import subprocess
import sys

# every form of the summary's line that carries a time: PASSED, FAILED, TIMEOUT, and the forms of a test run more than
# once (`FLAKY, failed in 1 out of 2 in 12.3s`, `FAILED in 2 out of 2 in 12.3s`), which the first reading missed
LINE = re.compile(r"^\S+ (//\S+)\s+(?:\(cached\) )?(?:PASSED|TIMEOUT|FLAKY, failed in \d+ out of \d+|FAILED(?: in \d+ out of \d+)?)"
                  r" in ([0-9.]+)s", re.M)
SHARDS = ("linux /", "linux-early /")


def gh(path):
    return subprocess.run(["gh", "api", path], capture_output=True, text=True, check=True).stdout


def main(runs):
    # --prefix <job-name prefix>, repeatable (the nightly redesign, 2026-12-08): another platform's shards, e.g.
    # `windows-early /` and `windows /` for tools/ci/shards-windows.json; the Linux x86 PR shards when none
    global SHARDS
    prefixes = []
    while "--prefix" in runs:
        i = runs.index("--prefix")
        prefixes.append(runs[i + 1])
        runs = runs[:i] + runs[i + 2:]
    if prefixes:
        SHARDS = tuple(prefixes)
    times = {}
    for run in runs:
        jobs = []
        for page in (1, 2, 3, 4, 5, 6):
            jobs += json.loads(gh("repos/{owner}/{repo}/actions/runs/%s/jobs?per_page=50&page=%d" % (run, page)))["jobs"]
        for job in jobs:
            if not job["name"].startswith(SHARDS) or job["conclusion"] in (None, "skipped"):
                continue
            for target, seconds in LINE.findall(gh("repos/{owner}/{repo}/actions/jobs/%s/logs" % job["id"])):
                times[target] = max(times.get(target, 0.0), float(seconds))
    for target, seconds in sorted(times.items()):
        print("%s\t%.1f" % (target, seconds))


if __name__ == "__main__":
    main(sys.argv[1:])
