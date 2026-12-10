"""WHETHER A LATE SHARD MAY GO (the CI clean sheet, 2026-12-08; the landing audit's SHOULD-FIX 4): read once per poll by
gates-run.yml's "wait for the build stage" step, over the run attempt's jobs as GitHub's API lists them.

    python3 tools/ci/stage_wait.py <jobs.json> <prefix> "<key> <key> ..." <seconds waited>

Prints one line: `go: ...` (every job waited for succeeded), `fail: ...` (the shard fails, closed), or `wait: ...`.
- the stage's jobs are those named `<prefix> <key> (<platform>)`; its matrix job is `<prefix> lane matrix`;
- a matrix job that did not succeed fails the shard (its jobs will never come);
- once the matrix job has ended and the stage's jobs are listed, a key with no job fails the shard (a key renamed without
  a repack: until then the shard waited out its step's 60 minutes);
- no job of the stage after STAGE_ABSENT_S fails the shard;
- a job waited for that completed without success (failure, cancelled, skipped) fails the shard;
- no keys: every job of the stage.
"""

import json
import sys

STAGE_ABSENT_S = 600


def verdict(jobs, prefix, keys, waited_s):
    mine = [j for j in jobs if j.get("name", "").startswith(prefix)]
    matrix = [j for j in mine if "lane matrix" in j["name"]]
    stage = {}
    for j in mine:
        if "lane matrix" in j["name"]:
            continue
        key = j["name"][len(prefix):].strip().split(" ")[0]
        stage[key] = j
    if any(m.get("status") == "completed" and m.get("conclusion") != "success" for m in matrix):
        return "fail: the build stage's matrix did not succeed (%s)" % matrix[0].get("conclusion")
    if not stage:
        if waited_s >= STAGE_ABSENT_S:
            return "fail: no job of the build stage ('%s') after %d s" % (prefix, waited_s)
        return "wait: no job of the build stage yet"
    wanted = keys or sorted(stage)
    missing = [k for k in wanted if k not in stage]
    # the matrix's jobs are made together once the matrix job ends, so a key is missing only after it ended
    if missing and not any(m.get("status") != "completed" for m in matrix):
        return "fail: the build stage has no job %s (tools/ci/shards.json waits for it: repack)" % ", ".join(missing)
    if missing:
        return "wait: the build stage's matrix has not ended"
    bad = [k for k in wanted if stage[k].get("status") == "completed" and stage[k].get("conclusion") != "success"]
    if bad:
        return "fail: the build stage did not succeed: %s" % ", ".join(
            "%s (%s)" % (k, stage[k].get("conclusion")) for k in bad)
    left = [k for k in wanted if stage[k].get("status") != "completed"]
    if left:
        return "wait: %d of %d job(s): %s" % (len(left), len(wanted), " ".join(left))
    return "go: the build stage's %d job(s) succeeded: %s" % (len(wanted), " ".join(wanted))


def main(argv):
    path, prefix, keys, waited = argv
    with open(path, encoding="utf-8") as f:
        jobs = json.load(f).get("jobs", [])
    print(verdict(jobs, prefix, keys.split(), int(waited)))


if __name__ == "__main__":
    main(sys.argv[1:])
