# How CI works: a PR, a night, and how they connect

The design of record, agreed with the user on 2026-12-09 ("Yes this is good let's do it"), after the nightly's fixes of
that day (`NIGHTLY-FIXES-2026-12-09.md`, which holds the evidence). A change to how PRs and the nightly work together
changes this page in the same commit.

## The big picture

Two kinds of CI run, and they talk to each other in exactly two ways.

- **PR CI** runs on every push to a pull request, and on every push to `main`. It is fast: Linux only, and every test
  comes from the cache unless the change touches it.
- **The nightly** runs once a day on `main`. It is thorough: every platform, every test, nothing from the cache.
- **The two links:**
  1. **The cache.** The night writes every test result there, so the next day's PRs reuse them.
  2. **The night's verdict.** The list of tests that failed or did not get tested. Every PR re-runs exactly those tests
     until they are fixed.

Neither ever waits for the other.

## A PR, step by step (`.github/workflows/gate.yml`)

1. **It reads last night's verdict.** That is the newest finished full nightly on `main`, whoever started it (the
   clock, GitHub's schedule, or a person), with every platform run (or every platform but the cloud's). It skips a
   cancelled run, a run that skipped itself, a trial of one platform, a run on a branch, and a run with no verdict (its
   report failed). If GitHub's API cannot be read at all, the PR runs as normal and its run says so in a warning: "last
   night could not be read; its red tests were not run here". The next push reads again.
2. **It runs Linux x86:** the build stage, then the test shards. Every test comes from the cache unless the PR changed
   something it reads. A failing test gets one second try, reported FLAKY.
3. **It runs last night's red tests:** every test that failed or did not get tested last night, on its own platform
   (Linux x86, Linux arm, macOS, Windows), heavy correctness tests included. They run afresh, one job for each night
   shard that had any, and are judged with `main`'s known-red list. Nothing else of the night joins: never a whole
   platform, never a build, never a measurement, never a cloud test.
4. **Labels add more, by hand, for one run:** `run-heavy` (every heavy test), `run-cloud` (the cloud databases),
   `run-platforms` (all of macOS and Windows, and Linux arm's lanes: the numerics-sensitive ones and the warehouse).
   They read the cache too. `run-platforms` is the only way a whole platform joins a PR.
5. **`gates green`** passes only when everything above passed. So a test broken on `main` keeps every PR red until it
   is fixed, or put on the known-red list with a dated note.

## A night, step by step (`.github/workflows/nightly.yml`)

1. **It starts once a day.** The clock starts it (a daily dispatch with `night` on, once the user sets it up), with
   GitHub's 06:41 and 09:47 UTC schedules as backups. A night skips itself when another night already ran that day. A
   night is named `nightly: night`; a run by hand without `night` is a trial, `nightly: trial (...)`.
2. **It runs every platform as a PR runs Linux:** the build stage, then the test shards. Plus Linux x86's extra lanes
   (the heavy tests) and the cloud databases.
3. **Every test runs afresh, and every result goes into the cache.** The builds come from the cache. A failing test
   gets no second try, so a flake is seen. A test on the known-red list is reported and does not make the night red.
4. **A failed build job stops no test.** The shards run once the build stage is done, however it ended, and build
   what it did not.
5. **Its report writes the verdict:**
   - the tests that failed or did not get tested, by platform and by the night shard they ran in: these go to PRs. A
     shard that died, or a platform's setup job that failed (its shards never ran), gives all its tests;
   - what goes to the issue alone: a failed measurement (the `nightly_reports` and `nightly_scale` lanes), a failed
     cloud test, a check that names no test (the product job, the analysis, the lane guard), a check that failed after
     its tests passed (the warehouse's launch), and a build job that failed (its tests, which could not build, are
     named by their own shards);
   - the jobs that died (red with no result: a test job, or a platform's setup job, whose runner was lost, whose step
     timed out, or that hit an infrastructure exit after Bazel's retry; a build or check job never counts, since
     running it again would run its platform's late shards again too);
   - each known-red test's result tonight, and the flaky tests (below).

   A night, not a trial, comments on the issue "nightly: red", opening it on a red night and closing it on a green one.
6. **A night where a job died runs its failed jobs once more** (`.github/workflows/auto-rerun.yml`, read from the
   verdict, no log reading). A real test failure is run again with them: one that fails again stays red; one that now
   passes is FLAKY, in the report and the issue, and does not go to PRs. The second attempt's verdict is final. While
   it runs, PRs read the night before. Two exceptions: a night with a red cloud job (cancelled ones too) is not run
   again (a second billed cloud run for the same answer); the issue names its dead jobs for a person. And a night
   whose report failed is run again for its verdict; if it still has none, the issue says so, and PRs read an earlier
   attempt's verdict if one was written, or else the night before it. A re-run runs again each failed job and each
   job that needs one: when a build job failed for real in a night where a test job died too, that platform's late
   shards run again with it (rare, accepted).

## When something fails

| What happens at night | Result |
|---|---|
| A real test failure | night red, issue comment; the test runs afresh on every PR (PRs red) until fixed or known-red listed |
| ... then the fix lands on `main` | PRs pass it at once (a PR's CI tests the PR merged with the current `main`); it stops running on PRs after the next green night |
| A flaky test, nothing died | night red; on PRs it gets its second try and usually passes; gone after the next night |
| A flaky test, the night ran again | FLAKY in the report; not on PRs |
| A runner lost, a step's timeout, BuildBuddy unreachable | the job runs once more; if it dies again, its tests did not get tested and run on PRs |
| A real build error | each test it breaks is named "failed to build" and runs on PRs; never the whole platform |
| A measurement or a cloud test fails | night red, the issue alone |
| The report itself fails | run once more; if there is still no verdict, the issue says so and PRs read an earlier attempt's verdict, or the night before |
| A PR cannot read the nights at all | the PR runs as normal, with a warning; nothing joins |
| The whole night is cancelled | PRs read the night before |
| No night runs at all | PRs keep reading the last one; the cache goes stale; nothing alerts (not covered yet) |

## What a person does

- **Fix a red test**, or put it on the known-red list with a dated note (`tools/ci/nightly_known_red.txt`).
- **Read the issue**, above all for measurements and cloud tests, which reach no PR.
- **Take an entry off the known-red list** once the report says it passed three nights in a row.
- **Optionally, run a nightly by hand on `main` after a fix**, so PRs stop running the fixed test sooner: a full run
  by hand (`night` off, the default) counts for PRs (not for the known-red list's nights, and it keeps no issue).

## Rulings behind this page (the user, 2026-12-09)

- "Yes to all three please - and use run-heavy is good idea", then: "only tests marked as run-heavy that fail should go
  to PR - we keep the measurement ones off PR if they failed": the one rule above, measurements to the issue alone.
- Retiring a red test as soon as a push to `main` passes it was weighed and dropped ("is it worth the complexity?"):
  it saves at most a day of a passing test on PRs (heavy correctness tests run 55 s at the median, 6.2 min at most),
  and it would add reads to every PR's plan, where GitHub's API failed twice that day.
- The whole platform that joined a PR when a night could not be read, or had no verdict, was "way too heavy for PR":
  a night with no verdict is skipped (and the issue says so), a night that cannot be read is a warning on the PR.
  This reverses the 2026-12-08 audit's fail-closed reading of the night, by the user's word.
- A full run by hand on `main` counts for PRs ("I hope yes"). A run of every platform but the cloud's counts too, since
  no cloud result reaches a PR (Claude's addition; the user: "Hand run sure, but nobody is going to be doing that they
  going to run nightly I think?": a person runs the whole nightly, and `all-but-cloud` stays a rare choice).
- The night's differences from a PR's run stand as the redesign left them: a failing test gets no second try, the
  known-red list, the late shards waiting as jobs of their own, the test outputs kept, and the verdict and the issue
  (the user, after "Everything else looks really good" to the whole account above: "We decided on the difference
  right? Based on the redesign?").

## Known limits (not yet seen on a real run; the scenario audit of 2026-12-09)

- **Between a night's first attempt and its re-run,** PRs read the first attempt's verdict, so for those minutes a test
  that will prove FLAKY reaches PRs (where it has its second try).
- **After auto-rerun re-runs a night, GitHub may not start auto-rerun again** when that second attempt ends (a run
  requested with the workflow's own token starts no other workflow). Then a night still without a verdict is not said
  on the issue; the PRs skip it all the same.
- **One run of the nightly at a time:** a run started while another waits to start replaces the waiting one (GitHub's
  concurrency). Start a trial by hand when no night is waiting.
- **The late shards running after a failed build job** (`gates-run.yml`'s stage wait) is traced by the scenario audit
  against a fake API alone; it has no unit test. The first night with a failed build job is its first real run.
- **Auto-rerun of PR and `main` runs** reads job logs since 2026-12-09 (it never had: the runners' `gh` refused a log
  holding terminal colour codes); a dry run read a real red run's log and left it for a person. It has not yet re-run
  a real infrastructure failure by itself.

The first real night that re-runs itself shows which of the first three hold.

## Not covered yet

- **The clock**: the user's decision (a daily scheduled task that dispatches the nightly on `main` with `night` on; its
  first night on 2026-12-10 UTC or later).
- **No alert when no night runs.**
