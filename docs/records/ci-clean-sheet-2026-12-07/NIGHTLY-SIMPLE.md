# The nightly, simple and tested: the design of record

Approved by the user on 2026-12-09 ("Approved, go with your recommendations"), after an independent security review of
the design; built the same day. It replaces PR #174 (left a draft, to be closed on the user's word) and the parts of
`NIGHTLY-DESIGN.md` that had PRs read the night. A change to how the nightly or its link to PRs works changes this page
in the same commit.

**Since 2026-12-10, Bazel judges** (`docs/records/ci-bazel-judges-2026-12-10/PLAN.md`, approved by the user: "Yes go"):
every job's result is Bazel's exit code; Bazel's event log, read by `tools/ci/bep.py` into each job's `results.json`,
only describes. One thing still reads Bazel's console, a stated exception: the warehouse's launch check, a `bazel run`
of the server that greps its refusal (the plan's 6.6; the user, 2026-12-10: "Keep the bazel run check"). The plan's PR 3
removed the other two: the exit-4 check that greened a macOS or Windows job holding only Linux-only tests went with its
cause, the tag filter that left such a job no test at all (where a test cannot run is its own constraint,
`target_compatible_with`, PCT channel B at the lite door on every platform; Bazel skips a test incompatible with the
platform, exiting 0 even when it skips every test of a job, probed with Bazel 9.3.3 on 2026-12-10), and the late
shards' analysis is a `bazel build --nobuild`, judged by its
exit. `tools/ci/bazel-retry.sh` is gone (the plan's PR 2): Bazel's own flags prevent what infrastructure trouble they
can (a test command never retries, which would rewrite its event log; a build keeps Bazel's own retry of a lost cache
blob, the user, 2026-12-10: "Yes, builds keep Bazel's retry"), and a job that still fails on it is rerun whole by the one
rule, from facts alone (point 6). The plan's PR 4 deleted the jobs' diagnostics (the runner's received bytes, its CPU,
the downloads folder's `du`: BuildBuddy's page for each invocation shows timings and bytes) and, about 8 s faster, on
the user's word (the plan's 6.7), the product job's Actions cache of Bazel's downloads: every job that has BuildBuddy's
key, a night's or a PR's, fetches them through BuildBuddy's remote downloader (a fork's PR, which has no key, and
`engine-verdict.yml`, which uses no remote cache, fetch them from their sources). `tools/ci/nightly_verdict.py` and the
known-red list (`tools/ci/nightly_known_red.txt`) are gone: the known reds are test suites (`//gates:known_red`,
`//gates:cloud_bigquery_known_red`) in no gating job, run in two report-only jobs; a PR never adds one. Since the plan's
PR 5 (2026-12-10) the heavy correctness tests (the server databases, PCT's other lanes, the corpora and oracles) are PR
lanes (`servers`, `pct_more`, `corpora`), so every PR runs them; the night's extra lanes hold the measurements and the
scale tests alone. And since 2026-12-11 what each platform runs is a suite (the plan's PR 5, "As built"; the user: "Yes
keep heavy to Linux for now", then "What is the right expert bazel way to do this 'run everything on Linux x86, run
subset on everything else'?"): Linux x86-64's night runs every lane (`//gates:lanes`), as a PR does; macOS's, Windows'
and Linux arm64's run `//gates:lanes_every_platform`, every lane but those three and `browser` (the browser harnesses
and the workflows' linter, the same on every platform, which PR 3 had kept on Linux x86-64 by a constraint on each
test); each platform's map holds its suite's lanes (`tools/ci/platform_suites.bzl`). Points 2, 3, 4, 5 and 6 below, "How
it works" and "The known reds" say what is true now.

Why it was rebuilt: #174 put the nightly's decisions in untested bash inside the workflow files, and four review rounds
each found real problems there, the last a security hole (a fork's PR could have had its code built with this
repository's cache key and published). The user: "do this correctly the first time and not commit a bunch of random
bash code that has no test". So the design was made smaller first, and what is left is Python with tests.

## The goal

Every night, on `main`: run each platform's tests fresh (every lane on Linux x86-64; the others all but the heavy and
browser lanes, `tools/ci/platform_suites.bzl`, 2026-12-11), fill the cache so the next day's PRs are fast, and put
each failure in front of the people who can fix it. Infrastructure trouble costs time, never coverage. Nothing a
stranger can create (a fork's run, its title, its branch name, its files) can steer any of it.

## How it works

**PRs** run Linux x86 from the cache, the heavy correctness tests among them (since 2026-12-10), plus what a label asks
for: `run-platforms` (macOS's and Windows' `//gates:lanes_every_platform`, and four lanes on Linux ARM), `run-heavy`
(the nightly's extra lanes: the measurements and the scale tests), `run-cloud` (the cloud databases; never a fork's PR).
Every test but those, the by-hand ones and the known reds is in a lane, which every PR runs (the lane guard and
`//tools/ci:heavy_groups_test`); Bazel would still skip a lane test incompatible with Linux x86, as it skipped
`//tools/guards:classpath_test` everywhere until it ran again (2026-12-11). **PRs never read the night**: the cache is
the only link between the two (`tools/ci/pr_plan.py`).

Until this change a red night made every PR run that platform, from the user's ruling of 2026-12-07 ("Mac and Windows
FAILS and blocks"). The approved design ends that; the heavy correctness tests run on every PR instead (since
2026-12-10, the plan's PR 5), so that what matters blocks before a merge.

**A night** (`.github/workflows/nightly.yml`):

1. **Starts twice a day, 12 hours apart:** GitHub's schedules at 00:41 UTC (done for Asia's morning and well before
   Europe's) and 12:41 UTC (done for the Americas' morning), the cloud included in both (the user, 2026-12-10: "2 is
   good and let's run cloud for both"; the daily clock once planned was dropped, "Yes can drop clock for now"). GitHub
   drops and delays scheduled runs (on 2026-12-09 it missed both of the day's times, then ran them about 15 hours late),
   so each time is the other's backup: a night skips itself when another night started jobs in the last 6 hours
   (`tools/ci/nights.py`), and a late run and an on-time one never both run. A dispatch with `night` on is a night too.
   A run is named `nightly: night` or `nightly: trial (<platforms>)`; a trial (a dispatch without `night`, or of fewer
   platforms) tells nobody.
2. **Runs everything:** every platform's build stage and test shards (Linux x86's every lane, the heavy correctness
   tests among them since 2026-12-10; the other platforms' `//gates:lanes_every_platform`, since 2026-12-11), Linux's
   extra lanes (the measurements and the scale tests), the cloud. Each test step
   builds its targets from the cache, then runs its tests fresh and uploads their results (`.bazelrc`'s
   `test:nightly --noremote_accept_cached`; before this, `--nocache_test_results` blocked the upload too, so the night
   filled nothing). Proven by a spike with real Bazel 9.2.0 against a cache server.
3. **Survives infrastructure:** Bazel's own flags first (`.bazelrc`'s `remote` config, since the plan's PR 2: a cache
   unreachable at the start falls back to building on the runner, where on the night of 2026-12-09 it ended a build job
   with exit 34; a lost input is rebuilt in place; a test command never retries the whole command, which would write its
   event log afresh, while a build keeps Bazel's own retry of a lost cache blob, exit 39: the user, 2026-12-10, "Yes,
   builds keep Bazel's retry"); the late shards run however the build stage ended, and build what it did not
   (`!cancelled()`); a job whose Bazel ended on an infrastructure exit is red, as Bazel's exit code says (since
   2026-12-10: no verdict reads it in between), and is rerun once (point 6; a failed build records its exit, as it
   writes no event log).
4. **Writes its report** (`tools/ci/night_report.py`, from each job's `results.json`, every attempt's): the failed tests
   by platform (the cloud apart), each **new tonight** or **still red** against the previous night's report; the tests
   that failed on an earlier attempt of a job but not on its last; **every flaky test**, with how many of the last 10
   nights it flaked; each red job that named no failed test ("no result", or "no test named", with Bazel's exit); each
   known red: still failing, flaky (with the flaky tests), or passed on every attempt and so **ready to come off**. The
   report is an artifact, `night-report`, which the next night reads.
5. **Tells people, only when there is something to do** (`tools/ci/night_tell.py`). One issue, opened by the bot and
   labelled `nightly`, is open exactly while a person has something to do: a failure, a failure on an earlier attempt, a
   flaky test, a job with no result, or a known red ready to come off. Each night with something to do comments there;
   the first night with nothing to do closes it. **New failures also go to the PRs merged since the previous night**,
   one comment each.
6. **Re-runs infrastructure failures** by the one rule every run has (`tools/ci/rerun.py`, `auto-rerun.yml`): when a
   run's first attempt failed and every failed job is infrastructure, its failed jobs run once more. Since the plan's
   PR 2 the rule reads facts alone, never a log's text: each test job's `results.json` and each failed build's recorded
   exit (Bazel's infrastructure exits: 32, 33, 34, 36 to 39), and GitHub's own job and step results (no runner, a lost
   runner, a step outside Bazel, a Bazel step or a wait for the build stage that ran its whole timeout). A job whose
   event log shows a failed test is never rerun, nor one whose Bazel step failed before its timeout with no
   `results.json` or recorded exit, nor a late shard whose wait failed sooner while no job of its stage did. A cloud
   job cut by its timeout is left alone (a second billed hour for the same answer). Until 2026-12-09 the rule never
   ran: `gh` refused to print a log holding terminal colour codes, and every failure read "log not read".
7. **Does not publish the site.** The playground publishes after every green push to `main` (`pages.yml`).

**The known reds** (since 2026-12-10: test suites in `gates/BUILD.bazel`, replacing `tools/ci/nightly_known_red.txt`)
are in no gating job, so Bazel's exit code judges every job whole; two report-only jobs run them. A job is report-only
by what it runs, never by what it is told: `gates-run.yml` lets the Bazel step fail without failing the job exactly when
the job runs one known-red suite alone. Their tests failing never turns the night red; the job failing otherwise (its
setup, its runner) does, as any job's. A known red that passes (not flaky) is named ready to come off, and a person
moves it back to its group. A PR never adds one (the user, 2026-12-10: "PR can never tag something as known failure");
the user adds one by a direct push to `main`. No special guard holds it: every edit to `gates/BUILD.bazel` is the user's
to review, and the generic guards make each plain (the lane guard; `//tools/ci:heavy_groups_test`, every heavy test in
one group, the known-red suites among them). A standing nightly quarantine, normally empty once the heavy failures are
fixed (`docs/records/heavy-failures-2026-12-10/ORCHESTRATE.md`; the user, 2026-12-10: "a mechanism to quarantine failed
jobs in nightly regardless"): an empty one is a quiet night, and only nightly-only tests ever enter it, so it takes no
test from a PR.

## Trust rules (the security review)

1. **A night is a run of this repository's own `.github/workflows/nightly.yml` on `main`, started by its schedule or a
   dispatch** (`nights.is_ours`): the event is `schedule` or `workflow_dispatch`; the head repository's id equals the
   repository's id (a missing head repository is foreign); the path is the nightly's; the head branch is `main`. Only
   then is the title read, to tell a night from a trial. A query's filters narrow a listing and prove nothing: every run
   is re-checked. (Checked by API: a fork PR's runs are listed under this repository's own workflows, and so are
   dispatches from other branches.) Tested against a real fork PR run, the same run shaped as a night, a real dispatch
   from another branch, and a trial.
2. **The re-run checks ownership before it gets a token.** The job's own condition requires the run's head repository
   to be this one and its file to be `gate.yml` or `nightly.yml` (a fork can add a workflow named `nightly` at another
   path); `rerun.py` checks again. Its token can re-run jobs and do nothing else. Held by `//tools/guards:ci_policy_test`.
3. **The issue is found by its author and label, never its title** (anyone can open an issue called "nightly"). No
   issue's or PR's text is read as data, but the bot's own marker on its own comments.
4. **PR comments are bounded:** the commits between the previous night and tonight (`compare`, required to be "ahead",
   at most 100); their PRs, kept only when merged into this repository's `main` with their merge commit in that range;
   at most 10 PRs; none when the previous night is unknown or over 72 hours old; one comment per PR per night (a hidden
   marker: a re-run runs the job again). A comment holds only test labels (each checked against the label pattern, in
   code spans), family names from a fixed list, and the run's link.
5. **Fail closed:** a job with no result (died, skipped, or wrote no `results.json`) keeps the issue open, and a known
   red is never named ready to come off on a night where any job ended with no result.
6. **GitHub's command channels:** only fixed words go to `GITHUB_OUTPUT`; a job's name is printed with any `::` broken;
   the previous report is read from its zip by name, nothing written to disk from it; matrix values reach scripts
   through the environment, never written into a script.
7. **Already on `main`, fixed here:** the cloud credentials are masked in logs (`tools/cloud-lane-credentials.sh`, in CI),
   and the cloud lanes' test logs are no longer uploaded as artifacts, which anyone can download from a public
   repository. The site's trigger follows the gates alone, checked by the run's repository and file.
8. **The security linter** (zizmor, pinned by hash in `tools/ci/zizmor-requirements.txt`) runs over every workflow in
   `gate.yml`'s `workflow security` job; a finding fails it. Its exceptions, each with its reason, are
   `.github/zizmor.yml`: the two `workflow_run` workflows (held by rule 2) and `audit.yml`, which runs on a comment
   (`dangerous-triggers`); `secrets: inherit` on calls of this repository's own `gates-run.yml` (passing each secret by
   name is a follow-up); `self-repository` for `gate.yml` and `nightly.yml`, whose `./...` calls of `gates-run.yml` are
   the form this repository's actionlint pin reads; and GitHub's own actions pinned by version tag. (The exception for
   an untouched workflow's checkouts went when the plan's PR 4 changed that workflow, `engine-verdict.yml`: its
   checkouts keep no credential.)

Not taken, and why: the dispatch inputs that name runners stay free text (only people with write access dispatch, and
there are no self-hosted runners); same-repository PRs keep the cache's write key (their authors already have write
access; a read-only key would cost each PR its build sharing). For the user to check: that BuildBuddy's organisation
settings refuse anonymous writes to the cache.

## How the code is built

- **Every decision is a Python function with tests** in `tools/ci`, `//tools/ci:night_test` (73 cases): the GitHub
  client (`gh.py`: three tries for a read, one for a write, an error never parsed as an answer, jobs read 50 a page, a
  log's redirect followed without the token), which runs are nights (`nights.py`), each job's results read from Bazel's
  event log (`bep.py`, since 2026-12-10), the report (`night_report.py`), telling people (`night_tell.py`), the re-run
  rule (`rerun.py`, over real jobs and Bazel's own event logs, the step names it reads held to `gates-run.yml`), what a
  PR runs (`pr_plan.py`), the night's share of the runners (`night_caps.py`). The runs and jobs in `tools/ci/testdata/`
  are real ones, trimmed to the fields read.
- **The workflow files only call scripts and Bazel:** no inline script of `nightly.yml` or `auto-rerun.yml` runs past
  15 lines (`//tools/guards:ci_policy_test`). `gates-run.yml`'s shared test step keeps its bash; the night's part of it
  is one `bazel build` before the tests.
- **Deliberately not built:** a whole-night simulation harness (the user: "let's not go crazy overboard on python
  testing"); the three-nights history of the known-red list (one passing night names an entry, a person decides); the
  re-runs decided from the night's report (`main`'s one rule covers every run); PRs reading the night.

## The reviews

- **The design**, before code: an independent security review (2026-12-09). Its eight changes are the trust rules above.
- **The code** (PR #176, 2026-12-09), held to the landing bar (a security hole, a regression against `main`, or something
  silently wrong on every PR's path blocks; a should-fix is fixed): nothing blocked. Its three should-fixes, fixed and
  each tested: a caller job that failed before its matrix was invisible to the report (now a job with no result, so the
  night is not "complete"); a failed PR comment or `compare` ended the tell job before the issue (now the issue is kept
  whatever the comments do); thirty runs of a stranger's PRs could crowd a night out of a listing (now the listings ask
  for the schedule's and the dispatches' runs alone). Its notes taken: the bot's issue found by its title too (the
  label may not exist yet), a connection cut mid-answer retried, any error in the backup check runs the night, the
  Snowflake key masked as written, and the stale lines of `AGENTS.md`, the known-red list's header and two workflow
  comments.

## What no test can show, and the first real night will

- GitHub's own handling of a re-run requested by a workflow, and of two nightly runs queued at once (the concurrency
  group keeps one waiting run; a newer one replaces it).
- The cache fill at full scale: after the first night, an empty PR labelled `run-heavy` and `run-cloud` should answer
  its heavy and cloud tests from the cache.
- The late shards' run after a build job fails, on real runners.

## Next

1. The first real night, started by hand with `night` on (run 48448374297, 2026-12-10), watched; then a PR labelled
   `run-heavy` and `run-cloud` for the cache fill (the change to twice a day, which touches no test's inputs).
2. Step 2, done (2026-12-10, the plan "CI where Bazel judges", PR 5): the heavy correctness tests (the servers', PCT's
   other databases', the corpora's) run on every PR, in six more shards, at about the same wall time on the PR's own
   run (measured on a change to core, 2026-12-11: 10.6 minutes with them against 10.4 without, the same change on
   both: `docs/records/ci-bazel-judges-2026-12-10/PLAN.md` section 6.8, "As built").
