"""THE NIGHTLY'S VERDICT OVER ITS KNOWN-RED LIST (tools/ci/nightly_known_red.txt; the CI clean sheet, 2026-12-07).

    python3 nightly_verdict.py <bazel exit code> <bazel output> <known-red list>

Reads Bazel's summary lines (`//pkg:target  FAILED in ...`, TIMEOUT, NO STATUS, INCOMPLETE, FAILED TO BUILD).
Exits 1 when a target not on the list failed, or Bazel failed with no target named (a build or analysis error);
exits 0 when every failure is listed. Names the listed targets that passed, so the list can shrink.
"""

import re
import sys

BAD = re.compile(r"^(//\S+|@\S+)\s+.*\b(FAILED|TIMEOUT|NO STATUS|INCOMPLETE|FAILED TO BUILD)\b")
PASSED = re.compile(r"^(//\S+|@\S+)\s+.*\bPASSED\b")


def main(code, out_path, list_path):
    with open(list_path, encoding="utf-8") as f:
        known = {l.split("#")[0].strip() for l in f if l.split("#")[0].strip()}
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
        print("::notice ::%s passed: it can leave tools/ci/nightly_known_red.txt" % t)
    new = sorted(failed - known)
    for t in new:
        print("::error ::%s failed and is not on the known-red list" % t)
    if new:
        return 1
    if code not in (0, 3) and not failed:
        print("::error ::bazel exited %d with no failed test named (a build or analysis error)" % code)
        return 1
    if code == 3 and not failed:
        print("::error ::bazel reported failed tests that this verdict could not name")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]), sys.argv[2], sys.argv[3]))
