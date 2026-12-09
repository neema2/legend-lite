"""THE NIGHT'S VERDICT (the nightly redesign, 2026-12-08; docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-DESIGN.md §2.3
and §4.1; the user: "Only the failed targets", and the same for the heavy and Linux x86 reds).

    python3 night_report.py <jobs.json> <needs.json> <failed dir> <shards.json> <builds.json> <verdict out> [<run> <sha>]

Reads the night's jobs (the run's jobs as the API lists them: name, conclusion), its callers' results (`needs`), and
each test job's failed-targets file (gates-run.yml's artifact `failed=<platform>=<key>`, written by nightly_verdict.py:
the red targets not on the known-red list, or `BUILD`). Writes the verdict gate.yml's plan job reads, one entry a family:

    {"red": bool, "whole": bool, "tests": [...], "builds": [...], "jobs": [...]}

A family is a platform's callers (linux, linux-arm, macos, windows: `<p>-build`, `<p>-early`, `<p>`; Linux x86's also
`linux-extra-early` and `linux-extra`, the night's extra lanes, NIGHTLY-DESIGN.md §9.5) or the cloud (`cloud`). A red job with a list gives its targets. A red job
that died before judging (no list at all) gives its own targets: a shard's tests, a stage job's builds (2026-12-09; a
Linux extra job's, which a PR does not run, go to the issue alone). A build error (BUILD in a list) or a job of no
known key (the matrix itself) makes a platform family WHOLE (the user's ruling: the whole platform only if the night
failed to build). A red
caller with no red job of its own (cancelled or failed before its matrix) makes its family whole; a skipped one is a
trial's choice of platforms (in a whole night, a skipped caller's family is whole). A family's `builds` are the build
targets a PR's job of that platform builds. The verdict records the night's scope (`all`, or the one part a trial ran),
which gate.yml's plan job reads only when whole, and whether the run was a night (`night`: a scheduled run, or one the
nightly's clock started; 2026-12-09), which the known-red list's history counts alone. Prints the summary table
(markdown) on stdout.
"""

import json
import os
import sys

PLATFORMS = ("linux", "linux-arm", "macos", "windows")
FAMILIES = PLATFORMS + ("cloud",)
BAD = ("failure", "timed_out", "cancelled", "startup_failure", "action_required")
# the jobs of the nightly itself, not of a family
OWN = ("when", "nightly report", "nightly green")


def family_of(caller):
    if caller == "cloud":
        return "cloud"
    for suffix in ("-build", "-early"):
        if caller.endswith(suffix):
            caller = caller[: -len(suffix)]
    if caller == "linux-extra":
        return "linux"
    return caller if caller in PLATFORMS else None


def parse(name):
    """'macos-early / shard-03: core 38, ... (macos)' -> ('macos-early', 'shard-03')."""
    if " / " not in name:
        return None, None
    caller, rest = name.split(" / ", 1)
    if rest.endswith(")") and " (" in rest:
        rest = rest[: rest.rindex(" (")]
    key = rest.split(":", 1)[0].strip()
    return caller.strip(), key


def job_targets(key, shards, builds):
    """What a job runs, by its key: (tests, builds), or None when the key is not a test or build job's. `shards` is the
    job's platform's map (tools/ci/shards-<platform>.json, or the PR map where a platform has none)."""
    for s in shards.get("shards", []) + shards.get("whole_lanes", []):
        if s["key"] == key:
            return list(s["targets"]), []
    for b in builds.get("builds", []):
        if b["key"] == key:
            return [], list(b["targets"])
    if key.startswith("cloud_"):
        return ["//gates:" + key], []
    return None


def verdict(jobs, needs, failed, shards, builds, scope="all"):
    fams = {f: {"red": False, "whole": False, "tests": [], "builds": [], "jobs": []} for f in FAMILIES}
    seen_red = set()
    for job in jobs:
        name, conclusion = job.get("name", ""), job.get("conclusion") or ""
        if name in OWN or conclusion not in BAD:
            continue
        caller, key = parse(name)
        fam = family_of(caller) if caller else None
        if fam is None:
            continue
        f = fams[fam]
        f["red"] = True
        f["jobs"].append(name)
        seen_red.add(caller)
        # the job's platform as gates-run.yml names its artifact: the caller's family, Linux x86 for the cloud
        platform = "linux" if fam == "cloud" else fam
        listed = failed.get((platform, key))
        if listed and "BUILD" not in listed:
            f["tests"] += listed
            continue
        own = job_targets(key, shards.get(platform, shards.get("linux", {})) if "linux" in shards else shards, builds)
        # A JOB THAT DIED (no list at all: a runner shut down, a step's timeout, an infrastructure exit after its retry,
        # which tools/ci/nightly_verdict.py and gates-run.yml's stage and image steps leave unlisted) judged nothing:
        # what it holds is untested, not red, so its own targets join -- a shard's tests, a stage job's builds -- and not
        # its platform (2026-12-09: one arm runner shut down mid-shard, and the night sent all of Linux arm to every PR).
        # A build error is never unlisted: a test job's, a stage job's and the warehouse images' write BUILD (the review
        # of 2026-12-09), so it reaches the rule below. A stage job's late shards run all the same since that day
        # (nightly.yml), and build what it did not.
        if listed is None and own is not None and not caller.startswith("linux-extra"):
            f["tests"] += own[0]
            f["builds"] += own[1]
            continue
        # a build that failed (BUILD in a list), a job of no known key (the matrix itself): a platform joins whole (the
        # user's ruling: the whole platform only if the night failed to build). Linux x86's: the issue alone -- as an
        # extra job that died: an extra shard holds known-red members and hour-long measures, which a PR's job would
        # run with no known-red list (the audit of 2026-12-08, MUST-FIX 2)
        f["whole"] = True
        if own is not None:
            f["tests"] += own[0]
            f["builds"] += own[1]
    for caller, result in needs.items():
        fam = family_of(caller)
        # a skipped caller is a trial's choice (nightly.yml's `platforms`); in a whole night it follows a red stage, and
        # its family is unknown, so whole (the audit of 2026-12-08: a red Linux stage skipped the heavy groups, read green)
        ok = ("success", "skipped") if scope != "all" else ("success",)
        if fam and result.get("result") not in ok and caller not in seen_red:
            fams[fam]["red"] = True
            fams[fam]["whole"] = True
            fams[fam]["jobs"].append(caller + " (" + str(result.get("result")) + ")")
    for f in fams.values():
        f["tests"] = sorted(set(f["tests"]))
        f["builds"] = sorted(set(f["builds"]))
    return fams


def read_failed(root):
    """The failed-targets files, by (platform, key): each artifact `failed=<platform>=<key>` is a folder of its own."""
    out = {}
    if not os.path.isdir(root):
        return out
    for entry in sorted(os.listdir(root)):
        parts = entry.split("=")
        if len(parts) != 3 or parts[0] != "failed":
            continue
        lines = []
        folder = os.path.join(root, entry)
        for fname in sorted(os.listdir(folder)):
            with open(os.path.join(folder, fname), encoding="utf-8") as f:
                lines += [l.strip() for l in f if l.strip()]
        out[(parts[1], parts[2])] = lines
    return out


def read_known(root):
    """Tonight's known-red results (gates-run.yml's `known=<platform>=<key>` artifacts, `<entry><TAB>passed|failed`):
    each entry failed if it failed anywhere tonight."""
    out = {}
    if not os.path.isdir(root):
        return out
    for entry in sorted(os.listdir(root)):
        if not entry.startswith("known="):
            continue
        folder = os.path.join(root, entry)
        for fname in sorted(os.listdir(folder)):
            with open(os.path.join(folder, fname), encoding="utf-8") as f:
                for line in f:
                    if "\t" in line:
                        target, status = line.rstrip("\n").split("\t", 1)
                        out[target] = "failed" if status == "failed" or out.get(target) == "failed" else "passed"
    return out


NIGHTS = 3  # a known red leaves its list after this many passing nights in a row (the user, 2026-12-09)


def judge_known(tonight, earlier):
    """`tonight`: entry -> passed|failed; `earlier`: the nights before, newest first, each the same map. Returns
    (leave, flaky): the entries that passed tonight and the NIGHTS - 1 nights before, each night having run them; and
    the entries that both passed and failed across those nights (a pass is no fix)."""
    nights = [tonight] + list(earlier[: NIGHTS - 1])
    leave, flaky = [], []
    for e in sorted(tonight):
        seen = [n[e] for n in nights if e in n]
        if len(seen) == NIGHTS and all(s == "passed" for s in seen):
            leave.append(e)
        elif "passed" in seen and "failed" in seen:
            flaky.append(e)
    return leave, flaky


def read_history(root):
    """The nights before (their night-verdict.json, one folder a night, named so that a sort puts the newest first):
    each night's `known` map -- a whole night's only, and only a night every caller of which ran (`complete`; the
    review of 2026-12-09: a night with a platform cancelled had counted as a passing night), and only a NIGHT (`night`:
    a scheduled run or one the nightly's clock started, never a run by hand: the review of 2026-12-09; a verdict from
    before the field is no night)."""
    out = []
    if not os.path.isdir(root):
        return out
    for entry in sorted(os.listdir(root), reverse=True):
        path = os.path.join(root, entry, "night-verdict.json")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                v = json.load(f)
            if v.get("night") is True and v.get("scope", "all") == "all" and v.get("complete") and "known" in v:
                out.append(v["known"])
    return out


def summary(fams, run=None, known=None, leave=(), flaky=()):
    rows = ["### The night" + (" (run %s)" % run if run else ""), "",
            "| Family | Verdict | On PRs until a green night | Red jobs |", "|---|---|---|---|"]
    for name in FAMILIES:
        f = fams[name]
        if not f["red"]:
            rows.append("| %s | green | nothing | |" % name)
            continue
        if name == "cloud":
            pr = "nothing (the issue only: a PR's run would spend cloud money)"
        elif f["whole"] and name in ("macos", "windows", "linux-arm"):
            pr = "the whole platform (a job failed with no target named)"
        elif f["whole"]:
            pr = "nothing (no target named: the issue only)"
        else:
            pr = "%d test target(s), %d build target(s)" % (len(f["tests"]), len(f["builds"]))
        rows.append("| %s | **red** | %s | %s |" % (name, pr, "<br>".join(f["jobs"][:12])))
    for name in FAMILIES:
        f = fams[name]
        if f["tests"] or f["builds"]:
            rows += ["", "%s: %s" % (name, " ".join(f["tests"] + f["builds"]))]
    if known:
        rows += ["", "#### The known-red list (tools/ci/nightly_known_red.txt)", "",
                 "| Entry | Tonight | |", "|---|---|---|"]
        for e in sorted(known):
            mark = ("**can leave**: passed %d nights in a row" % NIGHTS if e in leave
                    else "**FLAKY**: passed and failed in the last %d nights" % NIGHTS if e in flaky else "")
            rows.append("| %s | %s | %s |" % (e, known[e], mark))
    return "\n".join(rows) + "\n"


def main(argv):
    jobs_path, needs_path, failed_dir, shards_path, builds_path, out = argv[:6]
    run = argv[6] if len(argv) > 6 else None
    sha = argv[7] if len(argv) > 7 else None
    scope = argv[8] if len(argv) > 8 and argv[8] else "all"
    with open(jobs_path, encoding="utf-8") as f:
        jobs = json.load(f)
    jobs = jobs.get("jobs", jobs) if isinstance(jobs, dict) else jobs
    with open(needs_path, encoding="utf-8") as f:
        needs = json.load(f)
    # each platform's map beside the PR map (tools/ci/shards-<platform>.json; the nightly redesign, 2026-12-08)
    shards = {}
    for p in PLATFORMS:
        path = os.path.join(os.path.dirname(shards_path), "shards-%s.json" % p)
        with open(path if os.path.exists(path) else shards_path, encoding="utf-8") as f:
            shards[p] = json.load(f)
    # Linux x86's night also runs the extra lanes' map (keys `extra-NN`, unique beside the PR map's `shard-NN`)
    extra = os.path.join(os.path.dirname(shards_path), "shards-linux-nightly.json")
    if os.path.exists(extra):
        with open(extra, encoding="utf-8") as f:
            m = json.load(f)
        shards["linux"] = dict(shards["linux"], shards=shards["linux"]["shards"] + m["shards"],
                               whole_lanes=shards["linux"]["whole_lanes"] + m["whole_lanes"])
    with open(builds_path, encoding="utf-8") as f:
        builds = json.load(f)
    fams = verdict(jobs, needs, read_failed(failed_dir), shards, builds, scope)
    # the known-red list's results: tonight's (the artifacts beside the failed lists), judged with the nights before
    # ($NIGHT_HISTORY: the earlier verdicts the report job downloaded)
    known = read_known(failed_dir)
    # a night counts toward the three only when every caller ran to its end (succeeded or failed: none cancelled or
    # skipped), so an entry's members all had their chance
    complete = scope == "all" and all(r.get("result") in ("success", "failure") for r in needs.values())
    leave, flaky = judge_known(known, read_history(os.environ.get("NIGHT_HISTORY", "")))
    # a night, not a trial ($NIGHT: nightly.yml sets it for a scheduled run and for one its clock started); only a night
    # may let an entry leave the list
    night = os.environ.get("NIGHT") == "true"
    if not complete or not night:
        leave = []
    with open(out, "w", encoding="utf-8") as f:
        json.dump({"version": 1, "run": run, "sha": sha, "scope": scope, "complete": complete, "night": night,
                   "families": fams, "known": known,
                   "known_leave": leave, "known_flaky": flaky}, f, indent=1, sort_keys=True)
    sys.stdout.write(summary(fams, run, known, leave, flaky))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
