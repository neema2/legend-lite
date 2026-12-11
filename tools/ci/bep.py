"""A JOB'S RESULTS, READ FROM BAZEL'S EVENT LOG (CI where Bazel judges, 2026-12-10:
docs/records/ci-bazel-judges-2026-12-10/PLAN.md).

    python3 bep.py <event log> <results.json> [<summary.md>]

Bazel decides: a job's colour is Bazel's exit code, never this file's. This only describes what Bazel's event log
(`--build_event_json_file`, written with `--nobuild_event_json_file_path_conversion`) says, for the job's summary, the
night's report and, from the plan's PR 2, the rerun rule: each test's status, and Bazel's exit code. It never raises on what it does not know:
an unknown event is skipped, and a log cut short (a runner killed mid-write) is read as far as it goes and marked
incomplete.

results.json:
  version    2
  complete   whether Bazel's last event ("build finished") was read
  exit       {"code": int, "name": str} from that event, or null
  tests      {label: {"status": str, "attempts": int, "seconds": float}} for every test with a summary (seconds: the
             run time Bazel's summary gives: its last attempt's, a sharded test's summed over its shards; the packer's
             test times, later)
  failed     the tests that ran and failed: FAILED or TIMEOUT
  flaky      the tests that failed, then passed on a retry: FLAKY
  passed     PASSED
  no_result  the tests whose run Bazel cut or never finished: no status, aborted, INCOMPLETE, REMOTE_FAILURE, ...
  not_built  the tests that did not build
  skipped    the tests skipped as incompatible with the platform (`target_compatible_with`): not run, by design
  analysis_failed  the tests that did not analyse (Bazel's console never lists them)
  runs       {label: [{"shard", "attempt", "start", "seconds", "status", "cached"}]}: each run of a test, a shard's and a
             retry's apart (version 3, the cloud jobs within eight minutes, 2026-12-11: a sharded test's summary sums its
             shards, which hid the #TS island's slowest one); start in seconds after the job's first test's: when Bazel
             scheduled the attempt (BEP's testAttemptStartMillisEpoch), before any wait for the runner's memory, so a
             test held back for memory shows no later start (the audit of #232, round 2)
  cases      {label: [[test case, seconds], ...]}: a test's slowest test cases, at most CASES, a retry's named with its
             attempt ("name (attempt 2)"), read from each run's
             test.xml where the run left it on this runner (a test run here; a cached one's stays in the cache): the
             name and the time JUnit wrote, nothing else of the file (a cloud test's log may hold what its credentials
             see: gates-run.yml uploads no cloud job's logs)
"""

import json
import os
import sys
import xml.etree.ElementTree as ET
from urllib.parse import unquote, urlparse

VERSION = 3
# a test's slowest test cases kept, and the job's in its summary
CASES = 10
FAILED = ("FAILED", "TIMEOUT")
PASSED = ("PASSED",)
FLAKY = ("FLAKY",)


def events(path):
    """Each event Bazel wrote, in order; and whether the file ended cleanly (no half-written line)."""
    out, clean = [], True
    if not os.path.isfile(path):
        # Bazel never started, or stopped before its first event: nothing to read, and nothing complete
        return out, False
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except ValueError:
                clean = False
    return out, clean


def kind(event):
    ids = event.get("id") or {}
    return next(iter(ids), None), ids


def cases_of(xml_path):
    """(test case, seconds) of each test case of a JUnit test.xml: its class's simple name, '#', its name; its time.
    Nothing else of the file is read. A file missing or unreadable (a run cut short) has none."""
    out = []
    try:
        for _, el in ET.iterparse(xml_path):
            if el.tag == "testcase":
                cls = (el.get("classname") or "").rsplit(".", 1)[-1]
                try:
                    seconds = float(el.get("time") or 0)
                except ValueError:
                    seconds = 0.0
                out.append(((cls + "#" if cls else "") + (el.get("name") or ""), seconds))
                el.clear()
    except (OSError, ET.ParseError):
        return []
    return out


def local_file(uri):
    """A file:// output's path on this runner (the event log's paths stay local: gates-run.yml), else None."""
    parsed = urlparse(uri or "")
    return unquote(parsed.path) if parsed.scheme == "file" else None


def read(path):
    evs, clean = events(path)
    tests, not_built, analysis_failed, skipped = {}, set(), set(), set()
    runs, cases = {}, {}
    exit_code, finished = None, False
    for e in evs:
        k, ids = kind(e)
        if k is None:
            continue
        label = (ids.get(k) or {}).get("label") if isinstance(ids.get(k), dict) else None
        if k == "testResult" and label and "testResult" in e:
            t, at = e["testResult"], ids[k]
            info = t.get("executionInfo") or {}
            runs.setdefault(label, []).append({
                "shard": int(at.get("shard", 0)), "attempt": int(at.get("attempt", 0)),
                "start": int(t.get("testAttemptStartMillisEpoch", 0)) / 1000,
                "seconds": int(t.get("testAttemptDurationMillis", 0)) / 1000, "status": t.get("status", "NO_STATUS"),
                "cached": bool(t.get("cachedLocally") or info.get("cachedRemotely"))})
            for out in t.get("testActionOutput") or []:
                xml = local_file(out.get("uri")) if out.get("name") == "test.xml" else None
                if xml:
                    attempt = int(at.get("attempt", 0))
                    cases.setdefault(label, []).extend(
                        (n + (" (attempt %d)" % attempt if attempt > 1 else ""), s) for n, s in cases_of(xml))
        elif k == "testSummary" and label:
            if "testSummary" in e:
                s = e["testSummary"]
                # protobuf's JSON writes an int64 as a string, and leaves a zero out
                tests[label] = {"status": s.get("overallStatus", "NO_STATUS"), "attempts": s.get("attemptCount", 0),
                                "seconds": int(s.get("totalRunDurationMillis", 0)) / 1000}
            elif "aborted" in e:
                tests[label] = {"status": "ABORTED", "attempts": 0, "seconds": 0}
        elif k == "targetConfigured" and label and "aborted" in e:
            if (e["aborted"].get("reason") or "UNKNOWN") in ("ANALYSIS_FAILURE", "LOADING_FAILURE"):
                analysis_failed.add(label)
        elif k == "targetCompleted" and label:
            done = e.get("completed")
            if (e.get("aborted") or {}).get("reason") == "SKIPPED":
                # incompatible with this platform: Bazel skips it and exits 0 (the audit of PR #188, 2026-12-10;
                # testdata/bep/skipped.json)
                skipped.add(label)
            elif (done is not None and not done.get("success")) or "aborted" in e:
                not_built.add(label)
        elif k == "buildFinished" and "finished" in e:
            finished = True
            ec = e["finished"].get("exitCode") or {}
            # protobuf's JSON leaves a zero out: a success has a name and no code
            exit_code = {"code": int(ec.get("code", 0)), "name": ec.get("name", "")}
    # a test that did not build also has a summary (FAILED_TO_BUILD or aborted): it is reported once, as not built
    for label in not_built:
        if label in tests and tests[label]["status"] not in PASSED + FLAKY + FAILED:
            tests.pop(label)
    status = {label: t["status"] for label, t in tests.items()}
    # each run's start after the job's first test's (a cached run has the time it was first run: left out of the origin)
    first = min((r["start"] for rs in runs.values() for r in rs if r["start"] and not r["cached"]), default=0)
    for rs in runs.values():
        for r in rs:
            r["start"] = round(r["start"] - first, 3) if r["start"] and not r["cached"] else None
        rs.sort(key=lambda r: (r["shard"], r["attempt"]))
    # a case of no time says nothing of where the time went: a test of under a second's run, where Bazel writes the
    # test.xml itself (generate-xml.sh: one case, time= the run's whole seconds; 0 under one)
    slowest = {label: [[n, s] for n, s in sorted((c for c in cs if c[1] > 0), key=lambda c: (-c[1], c[0]))[:CASES]]
               for label, cs in cases.items() if any(c[1] > 0 for c in cs)}
    return {
        "version": VERSION,
        "complete": finished and clean,
        "exit": exit_code,
        "tests": dict(sorted(tests.items())),
        "failed": sorted(l for l, s in status.items() if s in FAILED),
        "flaky": sorted(l for l, s in status.items() if s in FLAKY),
        "passed": sorted(l for l, s in status.items() if s in PASSED),
        "no_result": sorted(l for l, s in status.items() if s not in FAILED + FLAKY + PASSED),
        "not_built": sorted(not_built - analysis_failed),
        "analysis_failed": sorted(analysis_failed),
        "skipped": sorted(skipped - set(tests)),
        "runs": dict(sorted(runs.items())),
        "cases": dict(sorted(slowest.items())),
    }


def summary(r):
    """The job's summary: Bazel's verdict, then each kind of trouble, by name."""
    ex = r["exit"]
    head = "Bazel exited %d (%s)" % (ex["code"], ex["name"]) if ex else "Bazel's event log has no end"
    lines = ["### " + head, ""]
    if not r["complete"]:
        lines += ["The event log is incomplete: what follows is what Bazel wrote before it stopped.", ""]
    for key, title in (("failed", "Failed"), ("not_built", "Did not build"), ("analysis_failed", "Did not analyse"),
                       ("no_result", "No result"), ("flaky", "Flaky (passed on a retry)")):
        if r[key]:
            lines.append("**%s (%d):**" % (title, len(r[key])))
            lines += ["- `%s`" % t for t in r[key]]
            lines.append("")
    lines.append("%d passed." % len(r["passed"]) + (" %d skipped as incompatible with this platform." % len(r["skipped"])
                                                    if r["skipped"] else ""))
    # where the time went (version 3): each sharded test's shards, and the job's slowest test cases
    sharded = {l: rs for l, rs in r.get("runs", {}).items() if len({x["shard"] for x in rs}) > 1}
    if sharded:
        lines += ["", "**Sharded tests, each shard's seconds:**"]
        # a retry's run beside its shard's first: its attempt said (the audit of #232, nit 2)
        lines += ["- `%s`: %s" % (l, ", ".join("%d%s: %.0f" % (x["shard"], " (attempt %d)" % x["attempt"] if x["attempt"] > 1
                                                                  else "", x["seconds"]) for x in rs))
                  for l, rs in sharded.items()]
    every = sorted(((s, n, l) for l, cs in r.get("cases", {}).items() for n, s in cs), key=lambda c: (-c[0], c[1], c[2]))
    if every:
        lines += ["", "**The slowest test cases:**"]
        lines += ["- %.1f s `%s` (`%s`)" % c for c in every[:CASES]]
    return "\n".join(lines) + "\n"


def main(argv):
    if len(argv) not in (2, 3):
        print(__doc__.split("\n\n")[1], file=sys.stderr)
        return 2
    r = read(argv[0])
    with open(argv[1], "w", encoding="utf-8") as f:
        json.dump(r, f, indent=1, sort_keys=True)
        f.write("\n")
    text = summary(r)
    if len(argv) == 3:
        with open(argv[2], "a", encoding="utf-8") as f:
            f.write(text)
    print(text, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
