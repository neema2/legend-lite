"""THE NIGHT'S VERDICT (the nightly redesign, 2026-12-08; the one rule of 2026-12-09:
docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-AND-PRS.md, the design of record).

    python3 night_report.py <jobs.json> <needs.json> <failed dir> <shards.json> <builds.json> <verdict out> [<run> <sha>]

Reads the night's jobs (this attempt's, as the API lists them: name, conclusion), its callers' results (`needs`), and
each test job's failed-targets file (gates-run.yml's artifact `failed=<platform>=<key>`, written by nightly_verdict.py:
the red targets not on the known-red list, or `BUILD`). Writes the verdict gate.yml's plan job reads, one entry a family:

    {"red": bool, "groups": [{"key", "tests", "tz"}], "tests": [...], "issue": [...], "jobs": [...], "died": [...]}

THE ONE RULE (the user, 2026-12-09): what goes to the PRs is TESTS -- each test that failed, or did not get tested --
grouped by the night shard that held it (`groups`; `tests` is their union), and nothing else: never a whole platform,
never a build. A red test job with a list gives its tests; one that named none (a BUILD list: Bazel failed before
naming a test) or that died (no list at all: a runner lost, a step's timeout, an infrastructure exit after Bazel's
retry) gives its own tests, the shard map's. A caller whose setup job (`lane matrix`) failed, or that did not succeed
with no red job of its own (cancelled, or failed before its matrix; or skipped in a whole night), gives every test of its
shards. What reaches no PR goes to the issue alone (`issue`): a measurement (the `nightly_reports` and `nightly_scale`
lanes: "we keep the measurement ones off PR"), a cloud test, a build job (its tests, which could not build, are named
FAILED TO BUILD by their own shards), a check that names no test (the product job, product_checks: the analysis, the
lane guard), and a test job's CHECK (its tests passed, a check after them failed: the warehouse's launch). `died` names the jobs that died (red, no
list, the cloud's aside: a test job, or a caller's setup job, `lane matrix`, whose tests then did not get tested), which
auto-rerun.yml runs once more; a build, product or check job is never one (the review of 2026-12-09: a build job's
re-run re-ran its platform's late shards too). A family is a platform's callers (linux, linux-arm,
macos, windows: `<p>-build`, `<p>-early`, `<p>`; Linux x86's also `linux-extra-early` and `linux-extra`, the night's
extra lanes) or the cloud (`cloud`).

A job green in this attempt whose failed-targets file is there failed in an earlier attempt of the night (a green job
writes none, and a re-run that fails again writes over it): its tests are FLAKY (`flaky`), reported, sent to no PR.
The verdict records the night's scope (`all`, `all-but-cloud`, or the one part a trial ran), and whether the run was a
night (`night`: a scheduled run, or one the nightly's clock started), which the known-red list's history counts alone.
Prints the summary table (markdown) on stdout.
"""

import json
import os
import sys

PLATFORMS = ("linux", "linux-arm", "macos", "windows")
FAMILIES = PLATFORMS + ("cloud",)
BAD = ("failure", "timed_out", "cancelled", "startup_failure", "action_required")
# the jobs of the nightly itself, not of a family
OWN = ("when", "nightly report", "nightly green")
# the measurements: their lanes' failures reach the issue, never a PR (the user, 2026-12-09)
MEASUREMENT_LANES = ("nightly_reports", "nightly_scale")
# what a job's failed-targets file holds beside its tests: BUILD (Bazel failed before naming a test), CHECK (its tests
# passed, a check after them failed: the warehouse's launch; gates-run.yml)
MARKERS = ("BUILD", "CHECK")
# a shard holding one of these lanes' tests runs in a zone that is not UTC on Windows (gates-run.yml's `tz`)
TZ_LANES = ("datacube", "ui", "warehouse")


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


def shard_of(key, shards):
    """A test job's entry in its platform's map, by key: a shard or a whole lane, or None. `shards` is the platform's
    map (tools/ci/shards-<platform>.json, or the PR map where a platform has none; Linux x86's with the extra lanes')."""
    for s in shards.get("shards", []):
        if s["key"] == key:
            return {"key": key, "targets": list(s["targets"]), "tz": any(l in TZ_LANES for l in (s.get("lanes") or {}))}
    for w in shards.get("whole_lanes", []):
        if w["key"] == key:
            return {"key": key, "targets": list(w.get("targets") or ["//gates:" + key]), "tz": key in TZ_LANES}
    return None


def lane_of(shards):
    """Each test's lane, from the map's `lanes` (lane -> its tests)."""
    return {t: lane for lane, tests in (shards.get("lanes") or {}).items() for t in tests}


def caller_shards(caller, shards):
    """Every test job a caller runs, from its platform's map: `<p>-early` the early shards, `<p>` the late ones and the
    whole lanes, Linux x86's `linux-extra-early` and `linux-extra` the extra lanes' (keys `extra-NN`); a build stage's
    caller runs no test job."""
    if caller.endswith("-build"):
        return []
    extra = caller.startswith("linux-extra")
    stage = "early" if caller.endswith("-early") else "late"
    out = []
    for s in shards.get("shards", []):
        if s["key"].startswith("extra-") == extra and s.get("stage", "late") == stage:
            out.append(shard_of(s["key"], shards))
    # the whole lanes are the PR map's (the warehouse); the extra lanes' map has none (were it to have one, it would be
    # credited to `linux` here: the review of 2026-12-09)
    if stage == "late" and not extra:
        out += [shard_of(w["key"], shards) for w in shards.get("whole_lanes", [])]
    return out


def verdict(jobs, needs, failed, shards, builds, scope="all"):
    fams = {f: {"red": False, "groups": {}, "tz": {}, "issue": [], "jobs": [], "died": []} for f in FAMILIES}
    build_keys = {b["key"] for b in builds.get("builds", [])}

    def platform_map(fam):
        return shards.get(fam, shards.get("linux", {})) if "linux" in shards else shards

    def add(fam, entry, tests):
        """Tests of one night shard to the PRs, a measurement's to the issue alone."""
        f = fams[fam]
        lanes = lane_of(platform_map(fam))
        for t in tests:
            if lanes.get(t) in MEASUREMENT_LANES:
                f["issue"].append(t + " (a measurement)")
            else:
                f["groups"].setdefault(entry["key"], set()).add(t)
                f["tz"][entry["key"]] = entry["tz"]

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
        if fam == "cloud":
            # the cloud: the issue alone (a PR's run would spend the cloud's money); never run again (auto-rerun.yml)
            if key == "lane matrix":
                f["issue"].append("the cloud's jobs did not run: its setup job failed (cloud)")
                continue
            tests = [t for t in (listed or []) if t not in MARKERS]
            f["issue"] += [t + " (cloud)" for t in (tests or ["//gates:" + key])]
            continue
        entry = shard_of(key, platform_map(fam))
        if key == "lane matrix":
            # THE CALLER'S SETUP JOB (gates-run.yml's matrix): its jobs never ran, so none of its tests got tested (the
            # review of 2026-12-09: until then they reached no PR); it died, and the night runs it once more -- a test
            # caller's alone: a build caller's re-run would re-run its platform's late shards, which ran all the same and
            # built what it did not (the scenario audit of 2026-12-09)
            entries = caller_shards(caller, platform_map(fam))
            if entries:
                f["died"].append(name)
            else:
                f["issue"].append("%s did not run: its setup job failed (no test job of its own)" % caller)
            for e in entries:
                add(fam, e, e["targets"])
        elif entry is not None:
            # A TEST JOB: the tests it named; or, naming none (BUILD: Bazel failed before naming a test) or dying (no
            # list: the night runs it once more, auto-rerun.yml), its own tests, none of which got judged. CHECK: its
            # tests passed and a check after them failed (the warehouse's launch), the issue alone.
            if listed is None:
                f["died"].append(name)
            if listed and "CHECK" in listed:
                f["issue"].append("%s: its tests passed, a check after them failed" % name)
            tests = [t for t in (listed or []) if t not in MARKERS]
            if tests:
                add(fam, entry, tests)
            elif listed is None or "BUILD" in listed:
                add(fam, entry, entry["targets"])
        elif key in build_keys:
            # a build job holds no test, and its platform's late shards build what it did not (nightly.yml): never run
            # again for it (the review of 2026-12-09: it re-ran all of them); a piece that does not build fails the
            # tests that read it, named FAILED TO BUILD by their own shards
            f["issue"].append("the build job %s did not succeed (the tests it broke are named by their own shards)" % key)
        else:
            # the product job, product_checks (the analysis, A25, the lane guard): the issue alone, never run again
            f["issue"].append("%s did not succeed (a check that names no test)" % name)
    for caller, result in needs.items():
        fam = family_of(caller)
        # a skipped caller is a trial's choice (nightly.yml's `platforms`); in a whole night it is one whose tests did
        # not run (the audit of 2026-12-08: a red Linux stage skipped the heavy groups, read green)
        ok = ("success", "skipped") if scope != "all" else ("success",)
        if fam and result.get("result") not in ok and caller not in seen_red:
            f = fams[fam]
            f["red"] = True
            f["jobs"].append(caller + " (" + str(result.get("result")) + ")")
            if fam == "cloud":
                f["issue"].append("the cloud's jobs did not run (cloud)")
                continue
            entries = caller_shards(caller, platform_map(fam))
            if not entries:
                f["issue"].append("%s did not run (no test job of its own)" % caller)
            for entry in entries:
                add(fam, entry, entry["targets"])
    out = {}
    for name, f in fams.items():
        groups = [{"key": k, "tests": sorted(v), "tz": f["tz"].get(k, False)} for k, v in sorted(f["groups"].items())]
        out[name] = {"red": f["red"], "groups": groups, "tests": sorted({t for g in groups for t in g["tests"]}),
                     "issue": sorted(set(f["issue"])), "jobs": f["jobs"], "died": f["died"]}
    return out


def flaky_tests(jobs, failed):
    """The tests of a job green in this attempt that has a failed-targets file: it failed in an earlier attempt of the
    night (a green job writes none), and passed when the night ran it again (2026-12-09)."""
    out = set()
    for job in jobs:
        if (job.get("conclusion") or "") != "success":
            continue
        caller, key = parse(job.get("name", ""))
        fam = family_of(caller) if caller else None
        if fam is None:
            continue
        platform = "linux" if fam == "cloud" else fam
        out.update(t for t in failed.get((platform, key)) or [] if t not in MARKERS)
    return sorted(out)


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


def summary(fams, run=None, known=None, leave=(), flaky=(), rerun_flaky=()):
    rows = ["### The night" + (" (run %s)" % run if run else ""), "",
            "| Family | Verdict | On PRs until a green night | The issue alone | Red jobs |", "|---|---|---|---|---|"]
    for name in FAMILIES:
        f = fams[name]
        if not f["red"]:
            rows.append("| %s | green | nothing | | |" % name)
            continue
        pr = ("%d test(s), in %d job(s)" % (len(f["tests"]), len(f["groups"]))) if f["tests"] else "nothing"
        rows.append("| %s | **red** | %s | %d | %s |" % (name, pr, len(f["issue"]), "<br>".join(f["jobs"][:12])))
    for name in FAMILIES:
        f = fams[name]
        for g in f["groups"]:
            rows += ["", "%s, to PRs (%s): %s" % (name, g["key"], " ".join(g["tests"]))]
        if f["issue"]:
            rows += ["", "%s, the issue alone: %s" % (name, "; ".join(f["issue"]))]
        if f["died"]:
            rows += ["", "%s, died with no result (the night runs its failed jobs once more when one died, unless a "
                     "cloud job is red; auto-rerun.yml): %s" % (name, "; ".join(f["died"]))]
    if rerun_flaky:
        rows += ["", "**FLAKY** (failed, then passed when the night ran its failed jobs again; sent to no PR): "
                 + " ".join(rerun_flaky)]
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
        # and its lanes, which say which tests are measurements (2026-12-09)
        shards["linux"] = dict(shards["linux"], shards=shards["linux"]["shards"] + m["shards"],
                               whole_lanes=shards["linux"]["whole_lanes"] + m["whole_lanes"],
                               lanes=dict(shards["linux"].get("lanes") or {}, **(m.get("lanes") or {})))
    with open(builds_path, encoding="utf-8") as f:
        builds = json.load(f)
    failed = read_failed(failed_dir)
    fams = verdict(jobs, needs, failed, shards, builds, scope)
    rerun_flaky = flaky_tests(jobs, failed)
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
        # version 2 (2026-12-09): the one rule's groups, the issue's items, the dead jobs and the night's flaky tests
        json.dump({"version": 2, "run": run, "sha": sha, "scope": scope, "complete": complete, "night": night,
                   "families": fams, "flaky": rerun_flaky, "known": known,
                   "known_leave": leave, "known_flaky": flaky}, f, indent=1, sort_keys=True)
    sys.stdout.write(summary(fams, run, known, leave, flaky, rerun_flaky))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
