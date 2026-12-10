"""THE NIGHT'S REPORT (the simple nightly, 2026-12-09; docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md).

    python3 night_report.py <results dir> <out dir>

Run by nightly.yml's report job, in the night's own run. Reads:
- the run's jobs (this attempt's, from GitHub's API: their names and results);
- each test job's `results.json`, written by tools/ci/bep.py from Bazel's own event log, in gates-run.yml's artifacts
  `results=<platform>=<key>=<attempt>`, downloaded into <results dir> (CI where Bazel judges, 2026-12-10:
  docs/records/ci-bazel-judges-2026-12-10/PLAN.md); every attempt's, so a failure on an earlier attempt stays told;
- the previous night's report (nights.py says which run is a night), for "new tonight", "still red" and how often each
  flaky test has flaked.

Writes <out dir>/night-report.json (the next night reads it) and <out dir>/summary.md (the run's summary, and the text
the night's issue gets). Nothing here decides what a PR runs: PRs never read the night.

Bazel decides each job's colour (its exit code); this only says what happened. Per family (linux, linux-arm, macos,
windows, and the cloud apart):
- the tests that failed, did not build or did not analyse, each new tonight or still red (not told apart when the
  previous night's report cannot be read);
- the tests that failed on an earlier attempt of a job but not on its last (a rerun never hides one);
- every flaky test (failed, then passed on Bazel's retry), with how many of the last nights it flaked (the user,
  2026-12-10: "always report on flaky tests");
- the red jobs that named no test: "no result" (the job died, was skipped, or wrote no results) or "no test named" (a
  build error, a check after its tests);
- the known reds (the report-only jobs' suites, //gates:known_red and //gates:cloud_bigquery_known_red): failing
  still; flaky (told with the flaky tests, a known red that passed only on a retry or a rerun among them); or passed
  tonight on every attempt and so ready to come off (a person moves the test back); only on a night where every job
  gave its result (fail closed: a known red whose job died, or that Bazel did not judge, has not passed).
`to_do` is whether a person has anything to do: the night's issue stays open while it is true.

Environment: GH_TOKEN, GITHUB_REPOSITORY, GITHUB_REPOSITORY_ID, RUN (this run's id), ATTEMPT, NIGHT (true for a night,
false for a trial), SCOPE (the dispatch's platforms). The run's commit and start are read from the API.
"""

import io
import json
import os
import re
import sys
import zipfile

import gh as github
import nights

VERSION = 4
FAMILIES = ("linux", "linux-arm", "macos", "windows", "cloud")
RED = ("failure", "timed_out", "cancelled", "startup_failure", "action_required")
# a Bazel label as the shard maps and Bazel's summary write them: nothing else reaches the issue or a comment
LABEL = re.compile(r"^//[A-Za-z0-9_./+-]*:[A-Za-z0-9_./+=,@~-]+$")
REPORT = "night-report.json"
MAX_LISTED = 100
# the nights a flaky test's count looks back over
FLAKY_NIGHTS = 10


def parse_job(name):
    """'macos-early / shard-03: core 38, ... (macos)' -> ('macos-early', 'shard-03', 'macos'); None for a job of the
    nightly's own (no caller)."""
    if " / " not in name:
        return None
    caller, rest = (s.strip() for s in name.split(" / ", 1))
    platform = None
    m = re.search(r"\(([a-z-]+)\)$", rest)
    if m:
        platform, rest = m.group(1), rest[: m.start()].strip()
    key = rest.split(":", 1)[0].strip()
    return caller, key, platform


def family_of(caller, platform):
    if caller in ("cloud", "cloud-known-red"):
        return "cloud"
    if platform in FAMILIES:
        return platform
    # a caller's own job (its lane matrix) names no platform: the caller's
    for suffix in ("-build", "-early"):
        if caller.endswith(suffix):
            caller = caller[: -len(suffix)]
    return "linux" if caller in ("linux-extra", "linux-known-red") else caller


def read_results(folder):
    """{(platform, key): {attempt: results or None}} from the downloaded artifacts, one folder each, named
    `results=<platform>=<key>=<attempt>` and holding bep.py's results.json."""
    out = {}
    if not os.path.isdir(folder):
        return {}
    for name in sorted(os.listdir(folder)):
        parts = name.split("=")
        if len(parts) != 4 or parts[0] != "results" or not parts[3].isdigit():
            continue
        path = os.path.join(folder, name, "results.json")
        try:
            with open(path, encoding="utf-8") as f:
                r = json.load(f)
        except (OSError, ValueError):
            r = None
        out.setdefault((parts[1], parts[2]), {})[int(parts[3])] = r
    return out


def own_attempt(job, starts):
    """The attempt that ran a job: the latest attempt that had started when the job did. A re-run lists every job of the
    run again under its own attempt number, a job it did not re-run with its first start (run 48341949481's attempts),
    so the number alone would name the wrong artifact (the audit of PR #188, 2026-12-10, its finding 8: a re-run that
    lost its runner was described by the attempt before it). None: the job never started."""
    began = job.get("started_at")
    ran = [n for n, t in starts.items() if t and began and t <= began]
    return max(ran) if ran else None


def red_tests(r):
    """The tests a job's results name as red: failed, not built, or not analysed. Only labels pass."""
    return [t for key in ("failed", "not_built", "analysis_failed") for t in r.get(key) or [] if LABEL.match(t)]


# the report-only jobs' keys: in `suites` mode a job's key is its suite's name, and only these suites run report-only
# (gates-run.yml marks only these report-only)
KNOWN_RED_KEYS = ("known_red", "cloud_bigquery_known_red")


def is_known_red_job(key):
    return key in KNOWN_RED_KEYS


# gates-run.yml's step that uploads a job's results.json: run on every test job, skipped on a build job
RESULTS_STEP = "upload the job's results"


def owes_results(job):
    """A test job, read from its own steps (a whole build lane runs in a test stage too: `product_checks`)."""
    return any(s.get("name") == RESULTS_STEP and s.get("conclusion") != "skipped" for s in job.get("steps") or [])


def tonight(jobs, results, starts):
    """The night's own findings, before any comparison. `starts`: {attempt: its run_started_at}."""
    failures = {f: set() for f in FAMILIES}
    flaky = {f: set() for f in FAMILIES}
    earlier = {f: set() for f in FAMILIES}
    red_jobs, known = [], {}
    for j in jobs:
        parsed = parse_job(j.get("name", ""))
        if parsed is None:
            # a caller that failed before its matrix existed (a startup failure) is a bare `macos`: no job of it ran, so
            # it is a job with no result (the review of PR #176); the nightly's own jobs are none of the night's tests
            if j.get("conclusion") in RED and j.get("name") not in nights.OWN_JOBS:
                red_jobs.append({"name": j["name"], "family": family_of(j["name"], None), "why": "no result"})
            continue
        caller, key, platform = parsed
        family = family_of(caller, platform)
        by_attempt = results.get((platform, key)) or {}
        own = own_attempt(j, starts)
        r = by_attempt.get(own) if own else None
        before = [x for n, x in sorted(by_attempt.items()) if own and n < own and x]
        if is_known_red_job(key):
            # a report-only job: its failures are expected. A known red that PASSED, on this attempt and every one
            # before, is ready to come off; one that passed only on a retry or a rerun is flaky, told as every flaky
            # test is; one Bazel did not judge (aborted, no status), or a job whose Bazel stopped short of judging
            # (an infrastructure exit: its step's failure never colours this job), is no result (the final audit of
            # PR #188, 2026-12-10)
            failed_before = {t for x in before for t in red_tests(x)}
            for t, info in ((r or {}).get("tests") or {}).items():
                if not LABEL.match(t):
                    continue
                status = info.get("status")
                if status == "PASSED" and t not in failed_before:
                    known[t] = "passed"
                elif status in ("PASSED", "FLAKY"):
                    known[t] = "flaky"
                    if family in flaky:
                        flaky[family].add(t)
                elif status in ("FAILED", "TIMEOUT"):
                    known[t] = "failed"
                else:
                    known[t] = "no result"
            for t in red_tests(r or {}):
                # a known red that did not build or analyse has no summary
                known.setdefault(t, "failed")
            code = ((r or {}).get("exit") or {}).get("code")
            # an empty quarantine, its normal state (the user, 2026-12-10: "a mechanism to quarantine failed jobs in
            # nightly regardless"): Bazel finds no test in the suite and exits 4, NO_TESTS_FOUND
            # (testdata/bep/no_tests.json)
            empty = r is not None and r.get("complete") and code == 4 and not r.get("tests") and not red_tests(r)
            if not empty and (r is None or not r.get("complete") or r.get("no_result") or code not in (0, 1, 3)):
                red_jobs.append({"name": j["name"], "family": family, "why": "no result"})
            continue
        # an earlier attempt's failures, and every attempt's flaky tests (a test flaky on an attempt the job re-ran is
        # flaky still: the audit of PR #188, its findings 6 and 7, the known reds' expected failures left out above)
        if family in earlier:
            for x in before:
                earlier[family].update(red_tests(x))
        if family in flaky:
            for x in before + ([r] if r else []):
                flaky[family].update(t for t in x.get("flaky") or [] if LABEL.match(t))
        if j.get("conclusion") == "skipped":
            # a test job that never ran is no result, never a pass (a caller skipped whole is a bare name, above)
            red_jobs.append({"name": j["name"], "family": family, "why": "no result (skipped)"})
            continue
        whole = r is not None and r.get("complete")
        if j.get("conclusion") not in RED:
            # a green test job that left no whole results.json may hide a flaky test: no result, fail closed (the second
            # audit of PR #188, 2026-12-10, S1: its results step, its upload and the download never colour a job)
            if owes_results(j) and not whole:
                red_jobs.append({"name": j["name"], "family": family, "why": "no result"})
            continue
        named = red_tests(r) if r else []
        if family in failures and named:
            failures[family].update(named)
        if not whole:
            # Bazel never ran (a failed setup, a stage it waited on) or its log was cut: bep.py still writes a
            # results.json, which says so (the same audit, S2)
            red_jobs.append({"name": j["name"], "family": family, "why": "no result"})
        elif not (family in failures and named):
            ex = r.get("exit") or {}
            red_jobs.append({"name": j["name"], "family": family,
                             "why": "no test named (Bazel exited %s %s)" % (ex.get("code", "?"), ex.get("name", ""))})
    return {
        "failures": {f: sorted(t) for f, t in failures.items() if t},
        # a test red on the last attempt is among the failures: an earlier attempt's list names the rest
        "earlier_failed": {f: sorted(t - failures[f]) for f, t in earlier.items() if t - failures[f]},
        "flaky": {f: sorted(t) for f, t in flaky.items() if t},
        "jobs": red_jobs,
        "known": dict(sorted(known.items())),
        "complete": not any(rj["why"].startswith("no result") for rj in red_jobs),
    }


def compare(report, previous):
    """Adds new/still (None when the previous night's report is unknown), each flaky test's recent nights, the known
    reds ready to come off, and to_do."""
    if previous is None:
        report["new"] = report["still"] = None
    else:
        before = {f: set(ts) for f, ts in (previous.get("failures") or {}).items()}
        report["new"] = {f: [t for t in ts if t not in before.get(f, ())] for f, ts in report["failures"].items()}
        report["still"] = {f: [t for t in ts if t in before.get(f, ())] for f, ts in report["failures"].items()}
        report["new"] = {f: ts for f, ts in report["new"].items() if ts}
        report["still"] = {f: ts for f, ts in report["still"].items() if ts}
    # how often each flaky test flaked: the run ids of the last FLAKY_NIGHTS nights, and each test's flaky nights among
    # them (carried from night to night; an unreadable previous report starts the count again)
    runs = ((previous or {}).get("night_runs") or [])[-(FLAKY_NIGHTS - 1):] + [report["run"]]
    seen = {t: [r for r in rs if r in runs] for t, rs in ((previous or {}).get("flaky_seen") or {}).items()}
    for t in {t for ts in report["flaky"].values() for t in ts}:
        seen[t] = seen.get(t, []) + [report["run"]]
    report["night_runs"] = runs
    report["flaky_seen"] = {t: rs for t, rs in sorted(seen.items()) if rs}
    report["ready"] = sorted(e for e, r in report["known"].items() if r == "passed") if report["complete"] else []
    report["to_do"] = bool(report["failures"] or report["earlier_failed"] or report["flaky"] or report["jobs"]
                           or report["ready"])
    return report


def safe(text):
    """A job's name in a code span: our own workflows name the jobs, and still only plain characters pass."""
    return "`%s`" % re.sub(r"[^A-Za-z0-9 _./:,()+=#-]", "?", text)[:200]


def listed(items):
    shown = ", ".join("`%s`" % t for t in items[:MAX_LISTED])
    return shown + (" and %d more" % (len(items) - MAX_LISTED) if len(items) > MAX_LISTED else "")


def summary(report, run_url):
    out = ["## Nightly run %d (attempt %d): %s" % (report["run"], report["attempt"],
                                                   "something to do" if report["to_do"] else "nothing to do")]
    prev = report.get("previous")
    out.append("Compared with %s." % ("night run %d" % prev["run"] if prev else
                                      "no earlier night (%s): new and still red are not told apart"
                                      % (report.get("previous_why") or "unknown")))
    sections = [("Failed tonight", report["failures"])] if report["new"] is None else [
        ("New tonight", report["new"]), ("Still red", report["still"])]
    for title, by_family in sections:
        if by_family:
            out.append("\n**%s**" % title)
            out += ["- %s: %s" % (f, listed(ts)) for f, ts in by_family.items()]
    if report["earlier_failed"]:
        out.append("\n**Failed on an earlier attempt, not on the last** (a rerun is never meant to hide one)")
        out += ["- %s: %s" % (f, listed(ts)) for f, ts in report["earlier_failed"].items()]
    if report["flaky"]:
        nights_kept = len(report.get("night_runs") or [])
        out.append("\n**Flaky: failed, then passed on Bazel's retry** (flaky nights among the last %d)" % nights_kept)
        for f, ts in report["flaky"].items():
            out.append("- %s: %s" % (f, ", ".join("`%s` (%d)" % (t, len(report["flaky_seen"].get(t) or []))
                                                for t in ts[:MAX_LISTED])))
    if report["jobs"]:
        out.append("\n**Jobs that named no failed test**")
        out += ["- %s (%s): %s" % (safe(rj["name"]), rj["family"], rj["why"]) for rj in report["jobs"][:MAX_LISTED]]
    if report["ready"]:
        out.append("\n**Known red, passed tonight: ready to come off its known-red suite** (a person moves it back to its "
                   "group in `gates/BUILD.bazel`)")
        out.append("- " + listed(report["ready"]))
    still_known = sorted(e for e, r in report["known"].items() if r == "failed")
    if still_known:
        out.append("\n**Known red, still failing** (not counted): " + listed(still_known))
    if not report["complete"]:
        out.append("\nA job ended with no result, so no known red is named ready to come off tonight.")
    out.append("\n%s" % run_url)
    return "\n".join(out) + "\n"


def read_previous(gh, repo_id, run, created):
    """(the previous night's run, its report, why not): the report is None when it cannot be read."""
    try:
        prev = nights.previous_night(gh, repo_id, run, created)
        if prev is None:
            return None, None, "none among the last 30 runs of each event"
        arts = gh.get("repos/%s/actions/runs/%d/artifacts?name=night-report" % (gh.repo, prev["id"]))["artifacts"]
        arts = [a for a in arts if not a.get("expired")]
        if not arts:
            return prev, None, "night run %d has no report" % prev["id"]
        art = max(arts, key=lambda a: a["created_at"])
        with zipfile.ZipFile(io.BytesIO(gh.download("repos/%s/actions/artifacts/%d/zip" % (gh.repo, art["id"])))) as z:
            # the one member, by its name: nothing in the zip is written to disk
            return prev, json.loads(z.read(REPORT)), None
    except (github.ApiError, KeyError, ValueError, zipfile.BadZipFile) as e:
        return None, None, "the previous night could not be read: %s" % e


def main(results_dir, out_dir):
    env = os.environ
    gh = github.GitHub.from_env()
    repo_id, run, attempt = int(env["GITHUB_REPOSITORY_ID"]), int(env["RUN"]), int(env["ATTEMPT"])
    this = gh.get("repos/%s/actions/runs/%d" % (gh.repo, run))
    starts = {n: gh.get("repos/%s/actions/runs/%d/attempts/%d" % (gh.repo, run, n))["run_started_at"]
              for n in range(1, attempt + 1)}
    report = tonight(gh.jobs(run, attempt), read_results(results_dir), starts)
    prev_run, previous, why = read_previous(gh, repo_id, run, this["created_at"])
    report.update({"version": VERSION, "run": run, "attempt": attempt, "sha": this["head_sha"],
                   "night": env.get("NIGHT") == "true", "scope": env.get("SCOPE") or "all",
                   "previous": {"run": prev_run["id"], "sha": prev_run["head_sha"],
                                "created_at": prev_run["created_at"]} if previous is not None else None,
                   "previous_why": why})
    compare(report, previous)
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, REPORT), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1, sort_keys=True)
    run_url = "%s/%s/actions/runs/%d" % (env.get("GITHUB_SERVER_URL", "https://github.com"), gh.repo, run)
    with open(os.path.join(out_dir, "summary.md"), "w", encoding="utf-8") as f:
        f.write(summary(report, run_url))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
