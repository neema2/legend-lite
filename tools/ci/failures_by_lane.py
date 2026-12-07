"""A JOB'S FAILURES BY LANE (the CI clean sheet, 2026-12-07, phase 1c; the user: "sane names for developers").

    python3 failures_by_lane.py <bazel output> <tools/ci/shards.json>

Reads Bazel's summary lines (`//pkg:target  FAILED ...`, TIMEOUT, NO STATUS, INCOMPLETE, FAILED TO BUILD, FLAKY) and
writes them to the job's summary ($GITHUB_STEP_SUMMARY) grouped by the lane each target belongs to
(gates/BUILD.bazel's suites, as tools/ci/shards.json lists them), so a red shard reads "datacube: //datacube:x failed".
Writes nothing when nothing failed. Never changes the job's result.
"""

import json
import os
import re
import sys

LINE = re.compile(r"^(//\S+|@\S+)\s+.*?\b(FAILED TO BUILD|FAILED|TIMEOUT|NO STATUS|INCOMPLETE|FLAKY)\b")


def main(out_path, map_path):
    with open(map_path, encoding="utf-8") as f:
        lanes = json.load(f).get("lanes", {})
    lane_of = {}
    for lane, targets in lanes.items():
        for t in targets:
            lane_of.setdefault(t, []).append(lane)
    found = {}
    with open(out_path, encoding="utf-8", errors="replace") as f:
        for line in f:
            m = LINE.match(line)
            if m:
                found[m.group(1)] = m.group(2)
    if not found:
        return 0
    by_lane = {}
    for t, what in sorted(found.items()):
        for lane in lane_of.get(t, ["(in no PR lane)"]):
            by_lane.setdefault(lane, []).append((t, what))
    text = ["### Failures by lane", ""]
    for lane in sorted(by_lane):
        text.append("**%s**" % lane)
        text += ["- `%s` %s" % (t, what) for t, what in by_lane[lane]]
        text.append("")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("\n".join(text) + "\n")
    print("\n".join(text))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
