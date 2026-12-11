"""THE CI POLICY, READ FROM THE WORKFLOWS (the CI clean sheet, 2026-12-07, step 0;
docs/records/ci-clean-sheet-2026-12-07/PLAN.md).

Five rules a workflow edit could quietly break, each checked on the real files and bitten on a planted copy:

1. THE AGGREGATOR FAILS CLOSED. A workflow's required check (the job named `green`) needs every other job of its file,
   runs always, and its script reds on any job whose result is not `success` (PLAN.md's 17 false greens: a skipped or
   cancelled lane read as green).
2. NO SCHEDULE ON THE BUSY HALF HOUR. A cron's minute is past :30 (GitHub drops and delays the runs it queues at the top
   of the hour), and a workflow that runs nightly has a second, backup time.
3. NO ACTIONS CACHE OF BAZEL'S DOWNLOADS (CI where Bazel judges, PR 4, 2026-12-10:
   docs/records/ci-bazel-judges-2026-12-10/PLAN.md section 6.7). The downloads come through BuildBuddy's remote
   downloader, which keeps each pinned file by its sha256, in every run that has BuildBuddy's key (a fork's PR and
   engine-verdict.yml fetch them from their sources); the product job's Actions cache of them, about 8 s faster, was
   deleted on the user's word with its restores in pages.yml and engine-verdict.yml. Until then this rule held that
   cache's key to every pinning tools/**/*.bzl, so a new pin made a new entry (the CI clean sheet, 2026-12-07). No
   workflow restores or saves Bazel's repository cache (a path under `bazel-repo`) with actions/cache: one brought back
   is a decision, made with its measurement and its key's rule, never an edit in passing.
4. THE NIGHTLY'S LOGIC STAYS IN TESTED SCRIPTS (the simple nightly, 2026-12-09; the user: no "random bash code that has
   no test"): no inline script of nightly.yml or auto-rerun.yml runs past MAX_INLINE lines; a decision is a function of
   tools/ci, tested by //tools/ci:night_test.
5. ONLY THIS REPOSITORY'S OWN RUNS ARE TRUSTED (the simple nightly's security review, 2026-12-09): auto-rerun.yml's job
   checks the run's head repository and file in its own condition, before any token is made; pages.yml follows the
   gates alone, a push's, by repository and file.
"""

import glob
import os
import re
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WORKFLOWS = os.path.join(ROOT, ".github", "workflows")

# the result filter the aggregator's script must hold: any job not `success` is red
FAIL_CLOSED = 'select(.value.result != "success")'
# the longest inline script the nightly's own workflows may hold (rule 4)
MAX_INLINE = 15
THIN = ("nightly.yml", "auto-rerun.yml")
OWNED = ("github.event.workflow_run.head_repository.id == github.event.repository.id",
         "github.event.workflow_run.path == '.github/workflows/gate.yml'")


def load(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def triggers(wf):
    # PyYAML reads the bare key `on` as the boolean True
    return wf.get("on", wf.get(True)) or {}


def aggregator_problems(wf):
    jobs = wf.get("jobs") or {}
    if "green" not in jobs:
        return []
    green = jobs["green"]
    problems = []
    needs = green.get("needs") or []
    needs = [needs] if isinstance(needs, str) else list(needs)
    missing = sorted(set(jobs) - {"green"} - set(needs))
    if missing:
        problems.append("green does not need: " + ", ".join(missing))
    if "always()" not in str(green.get("if", "")):
        problems.append("green does not run always()")
    script = "\n".join(str(step.get("run", "")) for step in green.get("steps") or [])
    if FAIL_CLOSED not in script or "exit 1" not in script:
        problems.append("green's script does not red on every result but success")
    if re.search(r'"\((failure\|cancelled|cancelled\|failure)\)"', script):
        problems.append("green's script names the bad results (fail open) instead of the one good one")
    return problems


def schedule_problems(wf):
    on = triggers(wf)
    if not isinstance(on, dict) or "schedule" not in on:
        return []
    crons = [entry["cron"] for entry in on["schedule"] or []]
    problems = []
    for cron in crons:
        minute = cron.split()[0]
        if not minute.isdigit() or int(minute) <= 30:
            problems.append("cron '%s' runs on the busy half hour (its minute must be a number past 30)" % cron)
    if len(crons) < 2:
        problems.append("a scheduled workflow has no backup time (one cron)")
    return problems


def downloads_cache_problems(wf):
    problems = []
    for name, job in (wf.get("jobs") or {}).items():
        for step in job.get("steps") or []:
            if str(step.get("uses", "")).startswith("actions/cache") \
                    and "bazel-repo" in str((step.get("with") or {}).get("path", "")):
                problems.append("job %s: an Actions cache of Bazel's downloads (%s)" % (name, step.get("name")))
    return problems


def inline_problems(wf):
    problems = []
    for name, job in (wf.get("jobs") or {}).items():
        for step in job.get("steps") or []:
            lines = [l for l in str(step.get("run", "")).splitlines() if l.strip() and not l.strip().startswith("#")]
            if len(lines) > MAX_INLINE:
                problems.append("job %s: an inline script of %d lines (at most %d: move it into tools/ci, tested)"
                                % (name, len(lines), MAX_INLINE))
    return problems


def owned_problems(wf, need=OWNED):
    problems = []
    for name, job in (wf.get("jobs") or {}).items():
        cond = " ".join(str(job.get("if", "")).split())
        for clause in need:
            if clause not in cond:
                problems.append("job %s's condition does not check: %s" % (name, clause))
    return problems


class RealWorkflows(unittest.TestCase):
    def workflows(self):
        paths = sorted(glob.glob(os.path.join(WORKFLOWS, "*.yml")))
        self.assertTrue(paths, "no workflow found under " + WORKFLOWS)
        return [(os.path.basename(p), load(p)) for p in paths]

    def test_every_aggregator_fails_closed(self):
        seen = 0
        for name, wf in self.workflows():
            if "green" in (wf.get("jobs") or {}):
                seen += 1
            self.assertEqual([], aggregator_problems(wf), name)
        self.assertGreater(seen, 0, "no workflow has a `green` job: the required check is gone")

    def test_no_schedule_on_the_busy_half_hour_and_a_backup(self):
        for name, wf in self.workflows():
            self.assertEqual([], schedule_problems(wf), name)

    def test_the_nightlys_logic_stays_in_tested_scripts(self):
        for name in THIN:
            self.assertEqual([], inline_problems(load(os.path.join(WORKFLOWS, name))), name)

    def test_only_this_repositorys_own_runs_are_trusted(self):
        self.assertEqual([], owned_problems(load(os.path.join(WORKFLOWS, "auto-rerun.yml"))))
        pages = load(os.path.join(WORKFLOWS, "pages.yml"))
        self.assertEqual(["gates"], triggers(pages)["workflow_run"]["workflows"])
        self.assertEqual([], owned_problems({"jobs": {"build": pages["jobs"]["build"]}},
                                            OWNED + ("github.event.workflow_run.event == 'push'",)))

    def test_no_actions_cache_of_bazels_downloads(self):
        for name, wf in self.workflows():
            self.assertEqual([], downloads_cache_problems(wf), name)


class Bites(unittest.TestCase):
    """Each rule, on a planted copy that breaks it."""

    GREEN = {
        "if": "${{ always() }}",
        "needs": ["a", "b"],
        "steps": [{"run": 'bad=$(jq \'[to_entries[] | %s | .key]\')\n[ -z "$bad" ] || exit 1' % FAIL_CLOSED}],
    }

    def test_the_good_aggregator_passes(self):
        self.assertEqual([], aggregator_problems({"jobs": {"a": {}, "b": {}, "green": dict(self.GREEN)}}))

    def test_a_job_green_does_not_need_bites(self):
        wf = {"jobs": {"a": {}, "b": {}, "c": {}, "green": dict(self.GREEN)}}
        self.assertTrue(aggregator_problems(wf))

    def test_a_fail_open_script_bites(self):
        green = dict(self.GREEN, steps=[{"run": 'echo "$R" | grep -q -E \'"(failure|cancelled)"\' && exit 1'}])
        self.assertTrue(aggregator_problems({"jobs": {"a": {}, "b": {}, "green": green}}))

    def test_green_without_always_bites(self):
        green = dict(self.GREEN, **{"if": "${{ success() }}"})
        self.assertTrue(aggregator_problems({"jobs": {"a": {}, "b": {}, "green": green}}))

    def test_a_cron_on_the_half_hour_bites(self):
        self.assertTrue(schedule_problems({True: {"schedule": [{"cron": "23 6 * * *"}, {"cron": "47 9 * * *"}]}}))

    def test_a_schedule_with_no_backup_bites(self):
        self.assertTrue(schedule_problems({True: {"schedule": [{"cron": "41 6 * * *"}]}}))

    def test_a_long_inline_script_bites(self):
        self.assertTrue(inline_problems({"jobs": {"j": {"steps": [{"run": "\n".join("echo %d" % i for i in range(16))}]}}}))

    def test_a_condition_without_the_ownership_check_bites(self):
        self.assertTrue(owned_problems({"jobs": {"j": {"if": "github.event.workflow_run.conclusion == 'failure'"}}}))

    def test_a_downloads_cache_bites(self):
        # the product job's restore as it stood until PR 4; the Bazel binary's cache beside it is not one
        wf = {"jobs": {"lanes": {"steps": [
            {"name": "the Bazel binary", "uses": "actions/cache@v4", "with": {"path": "~/.cache/bazelisk", "key": "k"}},
            {"name": "Bazel downloads, keyed by the pins", "uses": "actions/cache/restore@v4",
             "with": {"path": "~/.cache/bazel-repo/content_addressable", "key": "${{ steps.pins.outputs.key }}"}},
        ]}}}
        self.assertEqual(["job lanes: an Actions cache of Bazel's downloads (Bazel downloads, keyed by the pins)"],
                         downloads_cache_problems(wf))


if __name__ == "__main__":
    unittest.main()
