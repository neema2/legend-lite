"""THE CI POLICY, READ FROM THE WORKFLOWS (the CI clean sheet, 2026-12-07, step 0;
docs/records/ci-clean-sheet-2026-12-07/PLAN.md).

Three rules a workflow edit could quietly break, each checked on the real files and bitten on a planted copy:

1. THE AGGREGATOR FAILS CLOSED. A workflow's required check (the job named `green`) needs every other job of its file,
   runs always, and its script reds on any job whose result is not `success` (PLAN.md's 17 false greens: a skipped or
   cancelled lane read as green).
2. NO SCHEDULE ON THE BUSY HALF HOUR. A cron's minute is past :30 (GitHub drops and delays the runs it queues at the top
   of the hour), and a workflow that runs nightly has a second, backup time.
3. THE DOWNLOADS CACHE IS KEYED BY EVERY PIN. Every tools/**/*.bzl that pins a download (it names a sha256) is matched
   by the pins' hash in gates-run.yml, and every downloads-cache step uses that one hash.
"""

import fnmatch
import glob
import os
import re
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WORKFLOWS = os.path.join(ROOT, ".github", "workflows")

# the result filter the aggregator's script must hold: any job not `success` is red
FAIL_CLOSED = 'select(.value.result != "success")'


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


def pinned_bzl_files(root):
    found = []
    for path in glob.glob(os.path.join(root, "tools", "**", "*.bzl"), recursive=True):
        with open(path, encoding="utf-8") as f:
            if "sha256" in f.read():
                found.append(os.path.relpath(path, root).replace(os.sep, "/"))
    return sorted(found)


def pins_patterns(wf):
    for job in (wf.get("jobs") or {}).values():
        for step in job.get("steps") or []:
            if step.get("id") == "pins":
                m = re.search(r"hashFiles\((.*?)\)", str(step.get("run", "")))
                return re.findall(r"'([^']+)'", m.group(1)) if m else []
    return None


def cache_key_problems(wf, pinned):
    patterns = pins_patterns(wf)
    if patterns is None:
        return ["no step with id `pins` computes the downloads' key"]
    problems = []
    for f in pinned:
        if not any(fnmatch.fnmatchcase(f, p) for p in patterns):
            problems.append("the pins' hash misses " + f)
    for job in (wf.get("jobs") or {}).values():
        for step in job.get("steps") or []:
            uses = str(step.get("uses", ""))
            if uses.startswith("actions/cache") and "bazel-repo" in str((step.get("with") or {}).get("path", "")):
                key = str((step.get("with") or {}).get("key", ""))
                # the pins' key, or a pool's key built from the pins' one hash (gates-run.yml's test pools, 2026-12-07)
                if key != "${{ steps.pins.outputs.key }}" and not re.fullmatch(
                        r"bazel-repo-\$\{\{ inputs\.platform \}\}-[a-z-]+=\$\{\{ steps\.pins\.outputs\.hash \}\}", key):
                    problems.append("a downloads-cache step (%s) keys by its own list" % step.get("name"))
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

    def test_the_downloads_cache_is_keyed_by_every_pin(self):
        # every workflow that restores or saves the downloads (pages.yml kept the old list until 2026-12-07: the user's
        # catch, "the pages step that publishes the website")
        pinned = pinned_bzl_files(ROOT)
        self.assertIn("tools/mariadb/mariadb.bzl", pinned, "the pin scan found nothing it should")
        seen = 0
        for name, wf in self.workflows():
            if any("bazel-repo" in str((step.get("with") or {}).get("path", ""))
                   for job in (wf.get("jobs") or {}).values() for step in job.get("steps") or []):
                seen += 1
                self.assertEqual([], cache_key_problems(wf, pinned), name)
        self.assertGreaterEqual(seen, 2, "gates-run.yml and pages.yml restore the downloads")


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

    def test_a_pin_the_key_misses_bites(self):
        wf = {"jobs": {"j": {"steps": [{"id": "pins", "run": "echo ${{ hashFiles('MODULE.bazel', 'tools/deps/jars*.bzl') }}"}]}}}
        self.assertTrue(cache_key_problems(wf, ["tools/mariadb/mariadb.bzl"]))

    def test_a_cache_step_with_its_own_key_bites(self):
        wf = {"jobs": {"j": {"steps": [
            {"id": "pins", "run": "echo ${{ hashFiles('tools/*/*.bzl') }}"},
            {"name": "x", "uses": "actions/cache@v4", "with": {"path": "~/.cache/bazel-repo/x", "key": "k-${{ hashFiles('a') }}"}},
        ]}}}
        self.assertTrue(cache_key_problems(wf, []))


if __name__ == "__main__":
    unittest.main()
