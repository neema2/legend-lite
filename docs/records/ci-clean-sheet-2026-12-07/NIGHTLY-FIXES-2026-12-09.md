# The nightly's fixes (2026-12-09)

What the user asked for (2026-12-09): "Nightly should ideally test everything from scratch but without going crazy long
time - and fill caches", then, after the night's run by hand: "Need to fix all of the things we found first including
letting night fill caches". This records what was found, what was measured, and what each fix is. **How CI works since,
end to end, is `NIGHTLY-AND-PRS.md`, the design of record**; two of the fixes below were replaced the same day by its
one rule (fix 4: tests alone to the PRs, never a whole platform) and its re-runs read from the verdict (fix 3, for a
night), as the last section says.

## What was found

The night run by hand on `main` after PR #172 (run [48341949481](https://github.com/neems2/legend-lite/actions/runs/48341949481),
started 15:53 UTC, ended red 16:27):

| # | Finding | Evidence |
|---|---|---|
| 1 | **The night fills no cache.** `--nocache_test_results` marks a test spawn no-cache, which blocks the upload as well as the read. | Bazel 9.2.0's `StandaloneTestStrategy.createTestRunnerSpawn` (its own TODO: "We want to reject a previously cached result, but not prevent the result of the current execution from being uploaded"); the spike's step 4, below. |
| 2 | **One infrastructure failure skipped a platform's tests.** A Linux build job's runner could not reach BuildBuddy (`Failed to query remote execution capabilities: ... Connection timed out`, exit 34, not retried); every late Linux job `needs` the stage, so none of the 11 late Linux shards and 4 late extra jobs ran. | the job's log; Bazel 9.2.0's `ExitCode` (read from its server jar): 32 `REMOTE_ENVIRONMENTAL_ERROR`, 34 `REMOTE_ERROR`. |
| 3 | **Auto-rerun had never read a log.** Every auto-rerun run since the landing audit's change (2026-12-08 14:21) says "log not read" for every failed job, and re-ran nothing; the error was thrown away. The same read with a person's token answers (exit 0, 89 KB), and GitHub documents Actions: read as enough. The cause is not known yet. | auto-rerun runs 48141752060 to 48349199390. |
| 4 | **A killed runner read as "the whole platform failed to build".** An arm runner was shut down mid-shard (no failed list), and the verdict sent all of Linux arm to every PR (the PR plan replayed on the verdict file: `linux-arm=true`). | the night's verdict; `tools/ci/night_plan.py` run on it. |
| 5 | **GitHub's schedule did not run.** `nightly.yml` reached `main` on 2026-12-08 17:31 UTC (#166); both of 2026-12-09's times (06:41, 09:47) passed with no run. `gate.yml`'s old schedule ran 1.5 to 20.8 hours late. | the workflow's runs by event: none `schedule`. |
| 6 | **A night run by hand counted as no night**, so the known-red list's three-nights rule and the red-night issue could never act while the schedule does not run. | `nightly.yml`'s report job read `event=schedule` runs alone. |
| 7 | **GitHub's API failed a whole verdict.** The re-run's report died on one `502` (no retry); and for this run, a page of 100 jobs answers `502` every time where a page of 50 answers. A re-run uses the run's own commit's workflow, from before PR #173's 50-a-page fix, so re-running could not fix it; `main`'s PR plan, at 100 a page, read the night as unreadable and failed closed (every platform on every PR) until #173 merged. | attempts 2 and 3 of the run; the job reads probed by page size. |

The night's tests themselves were green but for those (the re-run's attempt 2 ran every skipped and failed job green);
PR #172's three fixes held (`//datacube:live_channel_test` on arm, `//datacube:timeseries_queries_test` on macOS,
`//tools/ci:night_test` on Windows, each run afresh).

## The spike: fresh tests that fill the cache

Real Bazel 9.2.0, the repository's own `.bazelrc`, a local HTTP remote cache that logs every request, one fresh output
base and one empty disk cache a step (a fresh runner each), and a test whose own target and whose dependency each run a
build action:

| Step | What | Result |
|---|---|---|
| 1 | `main`'s run builds (`--config=ci`, uploads) | both build actions run and are uploaded |
| 2a | the night's build (`--config=nightly`, cache read) | both build actions answered by the cache |
| 2b | the night's test (`test:nightly --noremote_accept_cached`), same server | nothing rebuilt (`6 action cache hit`), the test run, its results uploaded |
| 3 | a PR's test on a fresh runner (`--config=ci`, `--remote_download_minimal`, `--flaky_test_attempts=2`) | `(cached) PASSED`: the test's keys are the night's |
| 4 | today's night (`--nocache_test_results`) | the test runs; its result is not uploaded (its spawn has no key at all) |
| 5 | `--noremote_accept_cached` with no build first | every build action runs again on the runner, and the rebuilt output changes the test's key |

Steps 2 and 3 were run twice: with `--remote_download_minimal` on both commands, and in the night's own shape (full
downloads, `--keep_going`, `--skip_incompatible_explicit_targets`); both times the PR's run was answered by the night.
The night's flags (`--flaky_test_attempts=1`, `--build_metadata=NIGHTLY=true`) are in no action's key. The night and the
PRs run on the same runners (`ubuntu-24.04`, `ubuntu-24.04-arm`, `macos-15`, `windows-2022`: the jobs' own labels).

Building from scratch every night was measured and left out: Linux x86 cold is 11.3 min against about 9 warm (the
baseline of 2026-12-08), but macOS's engine image, cold on the 7 GB runner, ran 45 minutes and lost its runner (the trial
night, 48151257590); and every job rebuilding for itself (24.6 min on Linux x86) would upload outputs that change the
tests' keys. A once-a-week build from scratch into a throwaway cache namespace is the user's decision, not made.

## The fixes

1. **The night fills the cache** (`.bazelrc`, `gates-run.yml`): `test:nightly --noremote_accept_cached` in place of
   `--nocache_test_results`, and every nightly test step builds its targets first with the same flags, in the same Bazel
   server. A PR's job of the last night's red Linux targets keeps `--nocache_test_results` (one `bazel test`, no build
   first). The disk cache is empty on a fresh runner, so it answers no test either.
2. **An infrastructure failure costs time, never a test**: `tools/ci/bazel-retry.sh` retries exits 32 and 34; the
   night's late jobs run once the stage is done, however it ended (`!cancelled()`), and build what it did not. A
   macOS late shard that must build the engine image itself does so with all its jobs on the 7 GB runner (the stage
   holds it to two, and so, since the review, does a PR's job of a dead stage job's builds): untested, left as a
   known risk of that rare case.
3. **Auto-rerun** prints the error of a read it could not make, retries each read, reads jobs 50 a page, knows exits
   32 and 34, and can be run by hand on a given run as a dry run (it judges and re-runs nothing) -- how its log reading
   is tested on a real red run once this lands.
4. **The verdict**: a job that died before judging (no list) gives its own targets, a shard's tests or a stage job's
   builds, not its platform; a build error (`BUILD`) or a job of no known key still makes a platform whole (the user's
   ruling: the whole platform only if the night failed to build), and a Linux extra job that died still goes to the
   issue alone (the audit of 2026-12-08, MUST-FIX 2). A build error is never unlisted: a test job's, a stage job's
   and the warehouse images' write `BUILD`; an infrastructure exit after its retry writes nothing and is still red
   (`tools/ci/nightly_verdict.py`). `tools/ci/night_test.py` holds each case.
5. **A night started by the clock is a night**: `nightly.yml` takes a `night` input; a night (a scheduled run, or a
   dispatch with `night` and every platform) is named `nightly: night` -- a name no run before this had, as a dispatch
   was named `nightly` --, keeps the issue, writes `night: true` into its verdict, alone counts toward the known-red
   list's three nights (pages publishes after a scheduled night alone, as before: the landing audit, below). One night
   a day: a night skips itself when another night already ran jobs today (its own `when`, report and `nightly green`
   aside), so the clock and GitHub's two times make one night between them; a read that fails runs the night.
6. **GitHub's API**: every job read is 50 a page (the late shards' wait, auto-rerun, pages), a failed page fails the
   read, and the report's reads are retried three times.
7. **The clock** (not code; the user's decision): a daily dispatch of `nightly.yml` on `main` with `night` on.

## The independent review (2026-12-09)

A fresh agent given the diff and the goals, not the author's conclusions. Its findings, and what became of each:

| # | Finding | Now |
|---|---|---|
| 1 | Nights were named `nightly`, as every dispatch before this was: the landing day's first night would have skipped itself, green | fixed: `nightly: night` |
| 2 | An infrastructure exit in a test job wrote `BUILD`, so the very failure this answers made a platform whole | fixed: no list, still red; auto-rerun knows the message |
| 3 | A stage job never writes a list, so a real build error there read as died, against the ruling | fixed: stage jobs and the warehouse images write `BUILD` |
| 4 | pages published after a scheduled night only, never a clock night | fixed: and after `nightly: night`; taken out by the landing audit (below), a security hole |
| 5 | The one-night-a-day check counted `nightly green`, which runs in any run | fixed: the night's own jobs aside |
| 6 | A dead macOS stage job's image would be built by PRs at full parallelism on the 7 GB runner | fixed: two actions at a time there |
| 7 | A comment said a failed artifact download reads as the whole family | fixed: it reads as died, said so |
| 8 | pages' job read ignored a failed middle page | fixed: a failed page fails the read |
| 9 | A dead shard's targets join PRs without the known-red list's filter | left: as before the change (the whole platform ran them too); the list's entries are suites a report cannot expand without Bazel |
| 10 | A failing build action runs twice (the build step, then the test step); a stage job's re-run re-runs its late shards; a retried log read appends; the history read hid its errors; the record said a full trial is read by no PR | the history read shows its errors, and the record is corrected; the rest are costs, left |

## How it is proven

- The spike, above (the cache); `//tools/ci:night_test` (the verdict and the history; each new case fails on the
  report as it was); `//tools/guards:workflows_test` and `//tools/guards:ci_policy_test` (the workflows).
- Before landing: auto-rerun run by hand as a dry run on real runs (the third audit, below), and #174's own CI, whose
  plan read the last night and ran its 31 red arm tests afresh. The trial night on the branch first planned here was
  dropped (the user: "Do we even need trial or just do the real one"): it would cost a whole night and tell nothing
  the first real night does not.
- After landing: the first night started by hand on `main` with `night` on (it stands in for the clock), its verdict
  read through the PR plan; then a pull request that changes nothing, labelled `run-heavy` and `run-cloud`, whose
  heavy and cloud tests must all be answered from the cache; then the clock's first nights.

## Replaced the same day: the one rule and the re-runs from the verdict

After the review, the user asked how it should work ("what is the sane way this should work?"), and ruled
(`NIGHTLY-AND-PRS.md` holds the whole of it):

- **One rule: the PRs get tests, nothing else.** Each test that failed or did not get tested, by the night shard that
  held it, run afresh on its platform, judged with `main`'s known-red list; never a whole platform, never a build. A
  heavy correctness test goes to every PR; a measurement (the `nightly_reports` and `nightly_scale` lanes), a cloud
  test and a check that names no test go to the issue alone. Fix 4's "whole" is gone: a build error that names no test
  gives the shard's own tests; a build job goes to the issue (its tests, which could not build, are named by their
  shards). This also settles the review's finding 9: a dead shard's known reds are judged by `main`'s list on the PR.
- **A night is re-run from its verdict, not its logs.** The report names the jobs that died; a night where any died
  runs its failed jobs once more (`auto-rerun.yml`), and a test that then passes is FLAKY, sent to no PR. A night with a
  red cloud job is not run again; the issue says so. A night with no verdict is run again for it, then said on the
  issue, and the PRs skip it.
- **A night that cannot be read sends no whole platform** ("way too heavy for PR"): the PR runs as normal, with a
  warning.
- **Retiring a red test as soon as a push to `main` passes it** was weighed and dropped ("is it worth the
  complexity?").

Proven locally: `//tools/ci:night_test` (each rule on planted maps); a replay by hand of the night run by hand,
48341949481, through the new report with the real maps (its killed arm shard sends its 31 tests in one job, not the
platform; not a test); auto-rerun's script run against a fake API through ten cases (a job died, with a red cloud job,
with a cancelled cloud job, and with neither; no verdict on the first and the second attempt; nothing died; an earlier
attempt's verdict only; a trial; an artifact listing that fails). On the PR (#174's CI, run 48375821392), the plan read
the last night with the new code and ran its 31 arm tests afresh in one job, green.

The second independent review (of e8a68cc0), and what became of it: a failed setup job (`lane matrix`) now sends its
caller's tests, not nothing; a build, product or check job never counts as died (a build job's re-run re-ran its late
shards); the warehouse's launch check writes CHECK (the issue alone); an infrastructure exit in a test job exits as
Bazel did; auto-rerun fails on an API error rather than reading "no verdict", starts each download try afresh, counts a
cancelled cloud job, and never opens a second issue on a failed read; a PR's warehouse red tests get the images' step,
and the macOS build of the red tests is shown, not judged; stale comments and claims are fixed. Left: an extra-lane
whole lane would be credited to `linux` (the extra map has none). Confirmed on a real re-run: a later attempt's report
downloads the earlier attempt's artifacts of the jobs it did not run again (run 48341949481's attempt 2: 197 found,
`known=linux-arm=shard-02` among them), which the FLAKY rule needs.

## The third audit: the scenarios traced through the code (of f7b8d7a1)

A fresh agent traced fifteen failure scenarios end to end (`NIGHTLY-AND-PRS.md`'s table and more), running the report,
the plan, auto-rerun's script, gate.yml's plan step and gates-run.yml's steps against fake `gh` and fake `bazel`: twelve
held, two hold on GitHub behaviour not yet seen (now `NIGHTLY-AND-PRS.md`'s "Known limits"), and one did not:

- **An infrastructure exit after Bazel had named a test was no died job**: its unrun tests (NO STATUS) went straight to
  the PRs, and a job whose named tests were all known reds read GREEN. Now any infrastructure exit is a job that died,
  whatever was named (`nightly_verdict.py`).
- A build caller's failed setup job counted as died (its re-run re-runs the platform's late shards, which ran all the
  same): now the issue alone.
- The known-red list was expanded between the tests and the judging (a query that failed hid Bazel's exit): now before.
- The night's issue step read and wrote with no retry: now retried (a new issue is opened once, never retried).
- A failed cloud setup job read as a test named "//gates:lane matrix": now said plainly.

**Auto-rerun's log reading, solved the same hour.** A dry run of the new auto-rerun on a red gates run (48141990593)
printed the error the old one threw away: the runners' `gh` refuses to write a response holding terminal escape
sequences unless told `--allow-escape-sequences`, and every job log holds them. Every "log not read" since the workflow
began was this. Its other dry runs, on the real nights: 48307086237 (an old verdict, nothing died: nothing to do) and
48341949481's third attempt (only the first attempt's verdict: no verdict of its own; not a night: nothing to do).

## The landing audit (of 852fbc7c and the whole PR, 2026-12-09)

A fresh agent at the highest effort found 852fbc7c's six changes sound, with no regression against f7b8d7a1, and:

- **Must fix, a security hole this PR added:** pages' build took a run titled `nightly: night` for a night, whatever
  started it. A fork's PR from a branch named `main` matches the trigger's branch, and its run's title is the PR's own:
  pages would have checked out the fork's code and built it with this repository's BuildBuddy key, then published it.
  **Fixed by taking the condition out** (pages' build condition is `main`'s again): the site publishes after a push to
  `main` and after a scheduled night, not after a clock night, until the follow-up below.
- **Should fix:** the retry helpers (`api()`, three in `nightly.yml` and one in `auto-rerun.yml`) let a failed try's
  output through: `gh` writes an error's JSON body to stdout, so one failure and then a success gave the error body
  ahead of the answer (the night's report could fail on its job pages). **Fixed** as `gate.yml`'s helper does: an
  answer is printed only when the call succeeded. Tested against a fake `gh` that fails once, each helper taken from
  its workflow file: all four gave the error body before the fix, and the answer alone after it.
- **Left for the follow-up PR**, the branch `claude/nightly-own-runs` (written, not yet reviewed): only this
  repository's own scheduled or dispatched runs are nights (for PRs, the one-night-a-day check, the history and
  auto-rerun; a fork's PR from a branch named `main` can run its own copy of `nightly.yml`, which PRs would read as the
  night: on `main` before this PR, and not made worse by it); a verdict naming what is not a test label read as unread;
  the docs site after a clock night, safely; the known-red query retried once; two wordings.

**The bar for landing, after four rounds** (the user: "how do we close this out"; Claude's proposal, taken by the user:
"Take out any code we don't need for must fix fix but fix the should fixes and let's get this done"): a finding blocks a
landing only if it is a security hole, a regression against `main`, or silently wrong on every PR's path; a should-fix
is fixed; the rest goes to a follow-up. A blocker fixed by removing code needs no further round.

