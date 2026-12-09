"""THE NIGHTLY'S VERDICT OVER ITS KNOWN-RED LIST (tools/ci/nightly_known_red.txt; the CI clean sheet, 2026-12-07).

    python3 nightly_verdict.py <bazel exit code> <bazel output> <known-red list>

Reads Bazel's summary lines (`//pkg:target  FAILED in ...`, TIMEOUT, NO STATUS, INCOMPLETE, FAILED TO BUILD).
Exits 1 when a target not on the list failed, or Bazel failed with no target named (a build or analysis error);
exits 0 when every failure is listed. Names the listed targets that passed, so the list can shrink.

With $FAILED_OUT set (the nightly redesign, 2026-12-08; docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-DESIGN.md §2.3),
it also writes there what made the job red: the failed targets not on the list, one a line, or the one line `BUILD`
when Bazel failed with none named -- but nothing when that failure was an infrastructure exit (2026-12-09): the job is
red and judged nothing, which the night's verdict reads as died. tools/ci/night_report.py reads every job's file into the night's verdict, which
gate.yml's plan job reads to put a red night's targets on the PRs.

With $KNOWN_OUT set (2026-12-09, the user: a single pass is not a fix), it writes there how each known-red target this
job ran did, `<target><TAB>passed|failed`, one a line. The night's report gathers them, and with the nights before it
says which have passed three nights in a row (they can leave the list) and which flip (FLAKY).
"""

import os

import re
import sys

BAD = re.compile(r"^(//\S+|@\S+)\s+.*\b(FAILED|TIMEOUT|NO STATUS|INCOMPLETE|FAILED TO BUILD)\b")
# Bazel 9.2.0's infrastructure exits (its ExitCode; tools/ci/bazel-retry.sh retries each once): the remote cache
# unreachable (32, 34), a local environmental issue (36), Bazel's internal error (37), publishing results (38), a remote
# cache blob lost (39)
INFRASTRUCTURE = (32, 34, 36, 37, 38, 39)
PASSED = re.compile(r"^(//\S+|@\S+)\s+.*\bPASSED\b")


def main(code, out_path, list_path):
    with open(list_path, encoding="utf-8") as f:
        # a line is a listed entry, or `<member test><TAB><entry>` (gates-run.yml expands a listed suite so)
        # every entry a test answers for: a test may be a member of two entries, or listed alone and in a suite (the
        # review of 2026-12-09: the last line won, and the other entry never had a result)
        entries_of = {}
        for l in f:
            fields = l.split("#")[0].split()
            if fields:
                entries_of.setdefault(fields[0], set()).add(fields[1] if len(fields) > 1 else fields[0])
        known = set(entries_of)
    failed, passed = set(), set()
    with open(out_path, encoding="utf-8", errors="replace") as f:
        for line in f:
            m = BAD.match(line)
            if m:
                failed.add(m.group(1))
            m = PASSED.match(line)
            if m:
                passed.add(m.group(1))
    for t in sorted(failed & known):
        print("::warning ::known red (tools/ci/nightly_known_red.txt): %s" % t)
    for t in sorted(passed & known):
        print("::notice ::%s passed tonight (it leaves tools/ci/nightly_known_red.txt after three nights in a row)" % t)
    known_out = os.environ.get("KNOWN_OUT")
    if known_out:
        with open(known_out, "w", encoding="utf-8") as f:
            # by the listed entry: failed when any of its members this job ran failed
            outcome = {}
            for t in (failed | passed) & known:
                for e in entries_of[t]:
                    outcome[e] = "failed" if t in failed or outcome.get(e) == "failed" else "passed"
            for e in sorted(outcome):
                f.write("%s\t%s\n" % (e, outcome[e]))
    new = sorted(failed - known)
    for t in new:
        print("::error ::%s failed and is not on the known-red list" % t)
    red = new
    died = False
    if code in INFRASTRUCTURE:
        # AN INFRASTRUCTURE EXIT IS NO VERDICT (2026-12-09, the reviews of the nightly's fixes): Bazel could not reach
        # the remote cache, or broke down itself, after tools/ci/bazel-retry.sh's second try -- before naming any test,
        # or part-way, with the rest NO STATUS (the scenario audit: a job whose named tests were known reds read GREEN).
        # The job did not finish judging: it is red, exits as Bazel did, and writes no list, so the night's verdict
        # counts it as a job that died -- run once more (auto-rerun.yml), its own tests to the PRs if it dies again --
        # whatever it had named. The message is one of auto-rerun.yml's signatures (a gates run's).
        print("::error ::bazel exited %d, an infrastructure failure: the job did not finish, and names no test" % code)
        died = True
        red = []
    elif not new and code not in (0, 3) and not failed:
        print("::error ::bazel exited %d with no failed test named (a build or analysis error)" % code)
        red = ["BUILD"]
    elif not new and code == 3 and not failed:
        print("::error ::bazel reported failed tests that this verdict could not name")
        red = ["BUILD"]
    out = os.environ.get("FAILED_OUT")
    if out and red:
        with open(out, "w", encoding="utf-8") as f:
            f.write("".join(t + "\n" for t in red))
    # a job that died exits as Bazel did (an infrastructure exit: auto-rerun.yml knows it; 2026-12-09)
    return code if died else 1 if red else 0


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]), sys.argv[2], sys.argv[3]))
