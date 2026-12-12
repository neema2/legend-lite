# CI where Bazel judges: the plan (2026-12-10)

**Status: approved by the user, 2026-12-10 ("Yes go"); being built in section 10's order. PR 1 is #188, PR 1b (Bazel
9.3.3) #199, PR 2 #206 (section 6.4's "As built"), PR 3 #208 (section 6.6's "As built", and what was not built), PR 4
#210 (section 6.7's "As built"), PR 5 #211 (section 6.8's "As built"; the user, 2026-12-10: "For 5, I think all heavy
tests pass now?"), PR 6 (section 6.11; the user, 2026-12-11: "Let's do the PR to bring PR under 10 min"), PR 7 #234
(section 6.12, the pauses; the user, 2026-12-11: "dig into the bazel slowness and pauses holistically"); the cloud
jobs #232 (section 6.13; the user, 2026-12-11: "want to profile the cloud jobs"), and the #TS split #239 (section
6.13's last "As built").**

The user, 2026-12-10:
- "How do you know the verdict is only broken one way ... and can't be wrong the other way";
- "Why do we need to interpret things at all and why wrappers at all, why not just the true bazel output?";
- "How many things in our CI are NOT a pure bazel command? ... see if that's compensating for something or legitimate
  across every single CI job";
- "We can be strict, but ... I really do not want to babysit those";
- "Let's focus now in fixing whole CI now";
- "Update the plan then let's look at the whole plan together end to end holistically before we execute";
- "Why are we hedging with split pr1?", then "Yes go".

## 1. Why

Our CI reads Bazel's console text to decide what passed, and wraps Bazel to retry it. Probed and read on 2026-12-10,
both can turn a real failure green:

| # | The hole | Shown by |
|---|---|---|
| 1 | A known red in a job hides that job's other failures: a build error, Bazel interrupted (8) or a usage error (2), a line the regexes cannot read | the verdict run on built inputs: exit 0 in each case |
| 2 | A test whose analysis fails is not in the console summary at all, only a warning that it "will not be built" | a probe: `Executed 1 out of 1 test`, Bazel exit 1; with a known red failing beside it, the verdict says green |
| 3 | The retry wrapper writes the second attempt's output over the first, so a failure on attempt 1 is lost if attempt 2 passes | `tools/ci/bazel-retry.sh`: `tee` truncates |
| 4 | The rerun rule matches log text, so a test that prints "Failed to fetch" reads as infrastructure, and its job is rerun | `tools/ci/rerun.py`'s own docstring |
| 5 | A test on the known-red list can fail in new ways unseen | the reference lane: two new failures under its 2026-11-26 entry |
| 6 | The night's report counts a skipped job as fine | `tools/ci/night_report.py` |

And one the other way: a test's stale NO STATUS line beats its later PASSED (the Windows night of 2026-12-09).

The count, from the workflows themselves: 6 workflows, 65 steps; 36 steps run shell (331 lines) and call 20 scripts
(about 2,300 lines). Section 7 says what stays and why; section 8 what changes.

## 2. The rulings (the user, 2026-12-10)

1. **A PR can never tag a test as a known failure** ("PR can never tag something as known failure").
2. **The `known-red` tag is a transition:** "The red tag right now is transition tag on nightly only until we fix all
   the heavy jobs - once we fix all the current heavy and move heavy to PR everything should always be green ... if we
   keep some things on nightly those can have red tag only".
3. **Retry flaky tests, and always report them:** "Can do retry but Just always report on flaky tests".
   Amended the same day: **the quarantine stays, normally empty,** for nightly-only tests ("I don't think it's a bad
   idea to have a mechanism to quarantine failed jobs in nightly regardless"). An empty one is a quiet night.
4. **Drop the "everywhere" mode;** the browser tests run on Linux x86 only; the Postgres PCT was the odd one out ("Okay
   drop it but maybe fix all of them only to run Linux x86? Postgres pct seems like odd one out?").
5. **Known reds are a suite, not a tag** (agreed after "teach me why we flipped on how to implement red", then "Yes
   go"): Bazel is simply never asked to run them in a gating job.
6. **PR 1 is one PR**, proven by a nightly trial before it merges ("Why are we hedging with split pr1?").
7. **No new spending on runners beyond $300 a month:** "if we can find a way to use our 500 concurrent github runners or
   fit into larger runners at our 300$/month limit I'm all for it".
8. **Earlier rulings this keeps:**
   - PR CI stays fast on Linux; the two nightlies check the other platforms (2026-12-10);
   - labels are one-shot (2026-12-10);
   - "go on and come off are both human" (2026-12-09), now narrowed by ruling 1: a PR may take a known red off, never
     put one on.

## 3. The end state, end to end

**A PR.**
- Every test it runs is judged by Bazel's exit code.
- Once the heavy failures are fixed, that includes the heavy correctness tests (the server databases' PCT, the rest of
  PCT, the corpora), at about the same wall time, from the cache (section 6.8).
- It is green, or a test it runs failed. No test it runs is ever known red. A failure is fixed in the PR, or the
  change is not merged.
- Its job summary lists any test that went FLAKY.
- An infrastructure failure (no runner, BuildBuddy down, a hung step) is rerun once automatically. A job in which a test
  FAILED is never rerun.

**A night** (twice a day, as today).
- **What runs:** everything, fresh, on every platform:
  - the measurements, the scale tests and the cloud databases, which stay nightly-only;
  - the macOS, Windows and Linux arm64 runs of what PRs run on Linux x86.
- **Judging:** each job by Bazel's exit code. Flaky tests get a second attempt, and every FLAKY is reported.
- **The known reds:** report-only jobs run the known-red suites and say which passed.
- **The issue:** the report reads every job's `results.json`, of every attempt, into the night's issue. It names:
  - the failures;
  - the flaky tests, with how many recent nights each flaked;
  - the known reds ready to come off;
  - any job with no result.
- **A new failure:**
  - in a nightly-only test: a fix, a revert, or the user moves it into the known-red suite;
  - in a test PRs also run (a platform-only failure, say): a fix or a revert, never the known-red suite.

**A flake.** It never turns anything red. It is reported every time, in the PR's job summary and the night's issue, with
how many of the recent nights it flaked; a night with a flaky test keeps the issue open.

**Infrastructure.**
- **Prevented by Bazel's own flags** where it can be (section 5a): BuildBuddy unreachable at the start, an evicted blob,
  a download host down, the event upload failing.
- **Otherwise the job fails and is rerun once, automatically,** when its event log shows no failed test.
- **Nobody babysits it.** What reaches a person is a real failure, or infrastructure that failed twice.

**A known red** (a standing nightly quarantine, normally empty). The 8 still-red heavy tests of 2026-12-10 went into the
known-red suites, and came out the same day: the first night under Bazel's judging passed them all, the heavy failures'
fixes having landed, and each went back to its group (6.2). The suites stay, empty; a test that passes there goes back to
its group, and later into PR lanes. Only nightly-only tests can ever be known red.

## 4. The principle

1. **Bazel decides.** A test step's result is Bazel's exit code: 0 green, anything else red. Nothing between Bazel and
   the job's colour.
2. **Our code only describes.** Reports, PR summaries, the night's issue and "ready to come off" are read from Bazel's
   event log (`--build_event_json_file`), its documented machine interface, never from console text. A bug there can
   word a report wrongly; it cannot change a colour.
3. **A rerun never crosses a failed test.** Infrastructure is healed automatically. A job whose event log shows a test
   that FAILED is never rerun, so a rerun can never turn a real failure green.
4. **A test lives in Bazel.** No test is written in YAML or shell around Bazel. One stated exception: the warehouse's
   `bazel run` launch check, which no Bazel test can run (6.6; the user, 2026-12-10: "Keep the bazel run check").
5. **Where a test runs is Bazel's to know.** Platform limits are Bazel constraints on the test, not CI filters.

## 5. The facts it rests on

Probed with throwaway Bazel packages in this repository (2026-12-10, Bazel 9.2.0; the packages deleted after), or read
from Bazel's own source at tag `9.2.0`:

| Fact | Evidence |
|---|---|
| Bazel exits 3 when a test failed, 1 when a test did not build or analyse, 4 when no test was left to run | probes |
| A test that fails analysis is absent from the console summary; the event log names it, `ANALYSIS_FAILURE` | probes |
| A test that fails to build is `FAILED TO BUILD` in the summary; in the event log, a target not completed | probes |
| Adding a custom tag to a test does not invalidate its cached result | probe: `(cached) PASSED` after tagging |
| `--test_tag_filters` that leaves no test makes Bazel exit 4 | probe |
| `--test_tag_filters` given twice: the last one wins | source: `LoadingOptions`, no `allowMultiple` |
| `bazel build --nobuild` with the test flags exits 0 when analysis succeeds; the test command after it loads no package again (it re-configured 3 of 4 targets) | probe |
| A test that failed, then passed on its retry, is `FLAKY`, and Bazel exits 0; the event log has one result per attempt | source |
| The remote cache, unreachable or losing a blob, under `--remote_download_minimal` | section 5a |

### 5a. When BuildBuddy fails

Read from Bazel's own source at tag `9.2.0` (research of 2026-12-10). Each claim was quoted from
`src/main/java/com/google/devtools/build/lib/remote/`, `.../exec/`, `.../skyframe/rewinding/` and
`failure_details.proto`.

| Case | What Bazel 9.2.0 does | Exit | Prevention |
|---|---|---|---|
| Unreachable at the start | its first cache call asks the server's capabilities; that failing is a hard error | 34 `REMOTE_ERROR` (most likely the night of 2026-12-09) | `--remote_local_fallback` with `--incompatible_remote_local_fallback_for_remote_cache`: the lookups fall back to building locally |
| A lookup or an upload fails mid-build | a warning; the action runs locally | none | already so |
| A cache hit's output, held only in the cache under `--remote_download_minimal`, cannot be fetched | the build fails ("also includes other remote cache errors, not just evictions") | 39 `REMOTE_CACHE_EVICTED` | no flag makes it a warning. A build command first meets Bazel's own whole-command retry (kept for builds, the user, 2026-12-10); a test command does not retry. What still ends on 39 ends the job, and the job's rerun heals it (6.4) |
| A needed blob was evicted | "Lost inputs no longer available remotely", then Bazel reruns the whole command ("Found transient remote cache error, retrying the build...", up to 5 times: `--experimental_remote_cache_eviction_retries`) | 39 after the retries | `--rewind_lost_inputs` (off at 9.2.0, Bazel's default from 9.3.0): rebuilds just the lost input, in place |
| The event upload to BuildBuddy fails | `--bes_upload_mode=fully_async`: never fails the build (measured 2026-10-07, in `.bazelrc`) | none | already so |
| A download host is down | BuildBuddy's remote downloader, with its local fallback | none | already so |

Two consequences:
1. **Bazel's own retry of the whole command overwrites the event-log file,** as our wrapper overwrites its output: each
   attempt is a new invocation, and the file is opened afresh. A test that failed in an attempt ending in exit 39 would
   vanish if the retry passed. So:
   - evictions are healed by rewinding;
   - `--experimental_remote_cache_eviction_retries=0` on test commands (`test:remote`), so any cache failure left ends a
     test job with exit 39 and a complete event log; a build, which writes no event log to lose, keeps Bazel's own retry
     (the user, 2026-12-10: "Yes, builds keep Bazel's retry"), and one that still ends on 39 has its exit recorded (6.4,
     "As built");
   - the job's rerun decides by the "no failed test" rule (6.4).

   The cost is a whole job rerun for a cache outage mid-build, which is rare.
2. **A connection that hangs rather than refusing waits `--remote_timeout`** (600 s here) per attempt, for up to 6
   attempts: an hour. Bazel has a circuit breaker (`--experimental_circuit_breaker_strategy=failure`); it is measured
   before anyone adopts it, outside this plan.

**Probed, 2026-12-10** (Bazel 9.2.0, a throwaway package; the logs are `tools/ci/testdata/bep/`):
- **An unreachable cache at the start** (`--remote_cache=grpc://127.0.0.1:1`): exit 34, "Failed to query remote
  execution capabilities" (`dead_cache.json`). With the two fallback flags, the same run passes, exit 0, and its event
  log names every test (`dead_cache_fallback.json`).
- **The event-log file must not convert its paths.** By default Bazel uploads the files the log names to the remote
  cache so that it can write their remote addresses; with the cache dead, that upload fails and Bazel exits 38
  (`PUBLISH_ERROR`) with every test passed. `--build_event_json_file_upload_mode=fully_async` avoids the 38 but loses
  the log's last events, the build-finished one with them. So every test step writes the file with
  `--nobuild_event_json_file_path_conversion`: the log then names local paths, reads nothing from the cache, and is
  always whole.

**Not confirmed:**
- whether the fallback flags avoid exit 34 on every path (the start and the lookups are confirmed);
- what the event log holds after a runner is killed (inferred: whatever was flushed, with no "build finished" event;
  `bep.py` reads it as far as it goes and marks it incomplete, tested on a log cut mid-line).

## 6. The design

### 6.1 Gating: Bazel's exit code
- Every test step runs `bazel test ...` and exits with Bazel's code. On every job: PR lanes, labelled heavy and cloud,
  the nightly.
- **Every test step runs with `--keep_going`,** so one test that fails to build never hides the rest: Bazel builds and
  runs all it can, reports every failure, and still exits non-zero.
- **Deleted:** `tools/ci/nightly_verdict.py`, and the `known-red` input of `gates-run.yml` with its fetch of main's
  list.
- **Kept until PR 3:** the `nothing_here` exit-4 check. Its cause (macOS and Windows shards holding only browser
  tests, which their filter removes) is only fixed in PR 3; deleted earlier, those nights would go red. PR 3 deletes it
  with its cause, the tag filter (6.6).

### 6.2 Known reds: a nightly quarantine, never scheduled where it would gate
- **The mark is where Bazel is asked:** a known-red test leaves its group and goes into `//gates:known_red`, or
  `//gates:cloud_bigquery_known_red` for a cloud one (its job needs that database's credentials). Each entry carries a
  dated comment naming its incident, as each list entry does today.
- **Exact tests, never whole suites.** Today's list names `//pct:pct_channel_b_bigquery`, which excuses four BigQuery
  tests that pass. The suite names only `//pct:pct_channel_b_bigquery_unclassified`; the other four go back to gating.
- **Nothing to filter.** A gating job runs its suite or its shard map, and neither holds a known red, so no
  `--test_tag_filters` and no tag appear anywhere.
- **Report-only jobs a night:** one for `//gates:known_red`, one for the cloud suite. Report-only is not something a job
  is told: `gates-run.yml` marks the Bazel step `continue-on-error` (GitHub's own way of saying a step's failure does
  not fail the job) exactly when the job runs one known-red suite alone, so no caller can make another job report-only
  (the second audit of PR #188, 2026-12-10: an input every job could set was a second way to tag a known failure). Their
  tests failing never turns the night red; the job failing otherwise (its setup, its runner) does, as any job's. Their
  `results.json` says which known reds PASSED (not FLAKY): "ready to come off".
- **How rulings 1 and 2 hold, with no guard of their own** (the user, 2026-12-10: "PR CI weird guard no? ... Don't we
  just want some very generic rule that PR doesn't have skipped tests?"): the known reds are nightly-only tests, which
  no PR job runs, and every PR job is judged by Bazel's exit code. A test leaves the jobs that judge it only by an edit
  to `gates/BUILD.bazel` that the user reviews on every merge, and the generic guards already there make each such edit
  plain: the lane guard (every test in the repository is in a lane or in `//gates:heavy`) and
  `//tools/ci:heavy_groups_test` (every heavy test in exactly one group, the known-red suites among them, so a known red
  is in no gating group). A PR never adds a known red: the user does, by a direct push. The generic rule the user asked
for, "a PR skips no test", was planned as the end state: with PR 5 the lane guard would tighten from "a lane or
  `heavy`" to "a lane" (but the by-hand tests); the known-red suites stay, normally empty, for nightly-only tests.
  **Ruled otherwise (the user, 2026-12-11, of the 51 tests PR 5 left outside the PR lanes: "51 tests yes"):** the guard
  stays "a lane or `heavy`", and `heavy` keeps exactly what a PR does not run by default. As built (PR 5): the query
  stays `tests(//...) except tests(//gates:lanes) except tests(//gates:heavy)`, and `//gates:heavy` is exactly its
  groups (`heavy_groups_test`), which are now only what a PR does not run by default: the by-hand tests
  (`heavy_dispatch`), the night's measurements and scale tests (`nightly_reports`, `nightly_scale`: the label
  `run-heavy`), the cloud databases (`cloud_*`: `run-cloud`) and the known reds. The three correctness groups left
  that list, so no test can leave the PRs into one of them. Two mechanical guards were
  built and dropped on the way (a check in `tools/guards/shrink_only.py` and one in `//tools/ci:shards_test`): each
  audit found shapes they missed, and every fix grew code for the next audit.
- **A platform-only failure** of a test PRs run cannot be known red: the test runs in a gating job. It is a fix or a revert.
  - **The one case on 2026-12-10**, the arm64 stdDev ledger of `//pct:pct_channel_b_lite_postgres_standard`, got a
    dated "not on arm64" constraint (`target_compatible_with`) for the transition.
  - The heavy failures' session fixed it first (#186, item C1: a channel B ledger row may hold on one CPU, and
    `testFloatStdDev`'s holds on x86-64 alone), so the constraint came out the same day.
- **Moved in, from today's list:**
  - `//gates:known_red`: `//spec:update_reference_lane_test`, `//spec:corpus_warehouse_verdict`,
    `//spec:manifest_world_census`, `//core:seam_benchmark_small_heap`, `//core:ts_replay_postgres_test`,
    `//datacube:timeseries_sql_measure`, `//datacube:ts_examples_measure`;
  - `//gates:cloud_bigquery_known_red`: `//pct:pct_channel_b_bigquery_unclassified`.
- **Deleted:** `tools/ci/nightly_known_red.txt`.
- **Emptied the same day:** the first night under Bazel's judging (run 48574020044, on main at 699b3993e2) passed all
  8 known reds on every attempt, the heavy failures' fixes having landed. Each went back to its group, and the night's
  map took them back; the two suites stay, empty, as the nightly's quarantine.

### 6.3 Reporting: Bazel's event log
- Every test step writes `--build_event_json_file` (the build steps only build, and judge by their exit code alone).
- **One small reader,** `tools/ci/bep.py`, turns it into the job's `results.json`: Bazel's exit code, whether the log
  is complete, each test's status (passed, failed, flaky, timed out, not built, analysis failed, no result), attempts
  and run time. It writes `results.json` whatever it finds: with no log at all (Bazel never started), the file says
  so, incomplete with no exit code. (The event log has no failure category: `failureDetail` was empty in every probe.)
- **The upload:** under a name that carries the run's attempt, so a rerun's upload never collides with the first's.
- **Who reads it:**
  - the job's summary: its failed tests, and every FLAKY one (ruling 3);
  - `tools/ci/night_report.py`, over every attempt of every job, so a failure on attempt 1 stays recorded; a skipped
    test job counts as "no result", never as fine;
  - the rerun rule (6.4);
  - later, the packer's test times.
- **Deleted:** `tools/ci/failures_by_lane.py`, `tools/ci/flaky-report.sh`, and the failed and known artifacts.

### 6.4 Infrastructure: prevent first, then rerun automatically
- **Prevent with Bazel's own flags** (5a):
  - `--remote_local_fallback` with `--incompatible_remote_local_fallback_for_remote_cache`;
  - `--rewind_lost_inputs`;
  - `--experimental_remote_cache_eviction_retries=0` on test commands: a test never retries the whole command; a build
    keeps Bazel's own retry (the user, 2026-12-10: "Yes, builds keep Bazel's retry").
- **Rerun automatically:** `auto-rerun.yml` reruns a run's failed jobs once, when every failed job is infrastructure by
  structured facts:
  - its `results.json` shows no FAILED test, and Bazel's exit code is an infrastructure one (32, 33, 34, 36, 37, 38, 39:
    Bazel's own `createInfrastructureFailure` list); or
  - it failed outside its Bazel step, by GitHub's own job and step results: no runner, the runner lost, a setup step, a
    step timeout.
- **Never rerun:**
  - a job whose event log shows a test that FAILED;
  - a job whose Bazel step finished but left no `results.json` (our reader failed): with no event log, nothing proves
    that no test failed, so it is red for a person, and the rerun's log says why;
  - a cloud job cut by its timeout (a second billed hour for the same answer, as today).
- The event log and `results.json` are written and uploaded even when the step fails (`if: always()`).
- `tools/ci/rerun.py` reads the jobs' `results.json` and GitHub's job and step results, never log text.
- **Deleted:** `tools/ci/bazel-retry.sh`.
- **The one blind spot:** a runner that dies mid-test may upload no event log. Its job is rerun, as infrastructure.
  BuildBuddy receives the event stream live, so its results could be recovered from there if this ever matters.

**As built (PR 2, 2026-12-10).** What GitHub's job and step results turned out to hold, read from the repository's
failed runs since 2026-11, and so what `tools/ci/rerun.py` reads:
- **A step timeout is not marked.** A step cut by its `timeout-minutes` is a plain step `failure` (the macOS
  warehouse's image build, run 48541363056, after its 70 minutes); the job is `failure` too. So a Bazel step was cut by
  its timeout when it ran its whole `timeout-minutes` by GitHub's start and end (gates-run.yml's: 70 minutes, the late
  shards' analysis 30; a caller's longer step-timeout is only a test step's), and, for the test step, Bazel's event log
  holds no verdict of its own (no end, or INTERRUPTED).
- **No runner** is a job GitHub cancelled with no runner and no step ("not acquired"); **a lost runner** is a step left
  in progress, or a runner with no step recorded.
- **A step outside Bazel** that fails in a gates-run.yml job (its setup, the uploads after Bazel) is infrastructure;
  another job's own step (the plan, the shrink-only check) is not.
- **A build step records its exit** (the user, 2026-12-10, of a build-only job's infrastructure failure going to a
  person: "Isn't the build the thing most likely to hit infra issue? How expensive/complex is the log"). A build writes
  no event log (6.3), so each `bazel build` that fails writes Bazel's exit code to a file (`tools/ci/lane-flags.sh`'s
  `bazel_exit`; the late shards' analysis records its own the same way), uploaded as the job's
  `exit=<platform>=<key>=<attempt>` artifact; one of Bazel's infrastructure exits reruns the job, any other is the
  code's. A Bazel step that ran its whole timeout with no exit or INTERRUPTED is cut by it, judged first; one that
  failed with no recorded exit (outside its Bazel command) is left for a person.
- **The no-retry flag is the test command's** (`test:remote --experimental_remote_cache_eviction_retries=0`): a test
  writes the event log a whole-command retry would lose; a build writes none, and keeps Bazel's own retry of exit 39,
  then its recorded exit (the user, 2026-12-10: "Yes, builds keep Bazel's retry"). Probed on 9.3.3: a `bazel build` then
  a `bazel test` in one server, the flag on the test alone, discards no analysis cache: the test configured 2 targets
  where the build had configured 2,937, and no "discarding analysis cache"; the control, a `--define` on one side,
  discarded it (2,873 configured again).
- **The wait for the build stage** is infrastructure when it ran out its own 60 minutes (a stage that built for
  longer), or when a job of that stage failed in the same run (that job's own verdict decides); failing alone and
  sooner (`stage_wait.py`'s stale map, the stage unread) it is left for a person.
- The rule reads gates-run.yml's step names; `//tools/ci:night_test` holds them, their timeouts and every `bazel build`'s
  recorded exit to the workflow, and tests the rule over real jobs (`tools/ci/testdata/rerun_jobs.json`) and Bazel's
  own event logs.
- The flags were probed again on 9.3.3, through `.bazelrc`'s own `remote` config: a dead cache at the start, exit 0 with
  the fallback and 34 without; `--rewind_lost_inputs` is 9.3.3's default (`bazel help build`); its
  `createInfrastructureFailure` codes are 32, 33, 34, 36, 37, 38, 39 (its `ExitCode`).

### 6.5 Flaky tests (ruling 3)
- `--flaky_test_attempts=2` everywhere: PRs, as today, and the nightly, from 1 today.
- **Every FLAKY is reported, every time:**
  - in the job's summary;
  - in the night's issue, with how many of the recent nights each test flaked, from every attempt of every job;
  - a night with a flaky test keeps the issue open; it closes on the first night with nothing to do.
- A known red that passes only on its retry is FLAKY, so it is not ready to come off.

### 6.6 Where tests run: Bazel's constraints, not CI's filters (ruling 4)
- **The browser tests** (about 20: DataCube, Query, Studio, the site, one guard) become Linux x86 only by
  `target_compatible_with`. Bazel skips them itself elsewhere.
  - **Deleted:** the `ci-linux-only` tag, its `--test_tag_filters` in `tools/ci/lane-flags.sh`, the `linux-only-tests`
    input and the `everywhere` mode.
- **PCT channel B at the lite door, on Postgres and H2,** loses its `ci-linux-only` tag and runs on every platform in
  the nightly.
  - A database's answer can depend on the machine: the arm64 stdDev failure is Postgres computing a float differently.
  - Bazel already fetches Postgres for all five platforms (`tools/postgres/postgres.bzl`).
  - No reason was recorded for the tag (the clean sheet's commit of 2026-12-07). The nightly trial measures the cost on
    macOS and Windows.
- **The packer puts a test only in the maps of the platforms it is compatible with,** so no shard is ever empty and
  Bazel never exits 4.
  - **Not built: found unneeded (2026-12-10).** Bazel 9.3.3 exits 0, not 4, when every test it is asked for is skipped
    as incompatible, named one by one with `--skip_incompatible_explicit_targets` or in a suite (the audit of PR 3,
    #208, by probe); the exit 4 came from the tag filter alone, which leaves Bazel no test target at all. PR 3's first
    commit built per-platform lists of incompatible tests anyway, on the wrong premise; the audit failed it. The user,
    2026-12-10, asked whether to drop the lists: "Drop them, keep constraints". Every map held every lane test, and
    Bazel skipped one where it did not run; since PR 5 (2026-12-11) each map holds exactly its platform suite's tests
    (`tools/ci/platform_suites.bzl`), and a constraint is left only where a test cannot run.
- **The late shards' head start** becomes `bazel build --nobuild` with the test flags: exit 0 on success, with no grep
  for "Couldn't start the build". The first trial measures how much of it the test step reuses.
- **The warehouse launch check** (`bazel run //warehouse:serve -- --port 'x&y z'` and a grep, in YAML) becomes a Bazel
  test beside the warehouse's others.
  - **And stays, a stated exception to principle 4 (2026-12-10).** The test cannot run `bazel run`, and the user's
    decision OD-2(2) of 2026-10-07 (`docs/build-inventory/program/PHASE_8.md`) is that "the warehouse lane proves U-6
    on every platform, every run", U-6 asking whether `bazel run` of a plain Windows executable keeps `&` and spaces
    intact (PR 3's re-audit, M1). The user, 2026-12-10: "Keep the bazel run check". So the warehouse job keeps its
    `bazel run` and grep, after its tests, beside `//warehouse:launch_test`: the one console read left.

**As built (PR 3, 2026-12-10):**
- **The constraint:** `LINUX_X86_64_ONLY` (`tools/platforms/defs.bzl`) on the 17 tests the tag held but channel B's:
  DataCube's 12 browser harnesses, `//query:verify_test` and `//query:tools_build_test`, `//site:verify_test`,
  `//studio:verify_test`, and `//tools/guards:workflows_test`. `browser_test` takes a narrower `target_compatible_with`.
  The user, 2026-12-10, on the 17: "Yes, as the plan says". So they no longer run on Linux arm64 (the nightly ran them
  there) or on a desk that is not Linux x86-64. The browser tests the tag never held (`//datacube:verify_smoke_test`,
  `:browser_guard_test`, `:verify_app_test`, the notebooks') keep running wherever Chromium does.
- **The maps: main's, unchanged.** No per-platform list (the packer's bullet above, not built). macOS's, Windows' and
  Linux arm64's maps still hold the 17, which Bazel skips there, and channel B at the lite door, which now runs on macOS
  and Windows too (Linux arm64 never filtered the tag, and ran it already). The arm64 map's shard-07 and shard-09 each
  hold one of the 17 alone, so those two jobs now skip their one test; they are left to the maps' next refresh.
- **Channel B's cost on macOS and Windows**, measured by the nightly trial 48655630268 from PR 3's branch: the six newly
  enabled tests (H2's and Postgres's at the lite door) took about 287 s of test time on Windows (the slowest,
  `//pct:pct_channel_b_lite_postgres_relation`, 105 s) and about 79 s on macOS; shard wall times moved by 3 minutes or
  less against the night 48574020044.
- **The head start:** `bazel build --nobuild` with `tflags`, its exit recorded when it fails as every build's is
  (`lane-flags.sh`'s `bazel_exit`, PR 2). Its reuse, measured on the PR's own run (gates run 48638852621, job
  149482741490): the head start analysed 39 targets, 48,846 configured, in 67.6 s; the test step after it loaded no
  package and configured 477, in about 1 s.
- **The launch check, both halves.** `//warehouse:launch_test`, in the warehouse lane, starts `:serve`'s executable
  with `--port 'x&y z'` as a list, with no shell between, and expects the server's refusal quoting the argument whole,
  and exit 2: the folder's executable is the server itself and receives the argument intact. The warehouse job's
  `bazel run //warehouse:serve -- --port 'x&y z'` and its grep stay after the tests (the stated exception above), so
  `bazel run`'s own passing of arguments (U-6) is still checked on every platform, every run.
- **Amended (2026-12-11, PR 5, section 6.8's "As built"):** the user, "Why are we not also fixing pr3 browser ones? Too
  expensive/complex?", then "We shouldn't just group these tests as a grouping or something?". The 17 constraints
  above were a choice of where CI runs the tests, not a fact about them, and are gone with `LINUX_X86_64_ONLY`: the 17
  are the lane `browser`, which `//gates:lanes_every_platform` leaves out, so CI runs them on Linux x86-64 alone and a
  desk wherever the pinned Chromium (or actionlint and shellcheck) is. The browser tests the tag never held keep
  running wherever Chromium does, in their own lanes.
- **Found on the way, not changed here:** the night 48574020044's `results.json` shows `//tools/guards:classpath_test`
  skipped as incompatible on all four platforms, Linux x86 included (a `cquery` on Linux x86-64 agrees: incompatible
  through a dependency), so that guard runs nowhere; and `//tools/guards:markdown_inputs_test` is skipped on macOS,
  Windows and Linux arm64.
  - **The classpath guard runs again (2026-12-11, classpath_test runs again).** The dependency was
    `//python:guard_classpaths`: `python/BUILD.bazel` gunzipped DuckDB's extensions with one `java_run` per extension
    per platform, each compatible with its own platform alone (since e72301dd0d, 2026-10-12, in PR #31), and
    `guards_package` reports every `java_run` of a package, so on every platform twelve of the fifteen made that
    report, and with it the guard, incompatible. Now one gunzip per extension takes this platform's file by `select`,
    as the warehouse's postgres extension does, and the guard runs on Linux x86-64 (off it, `//core`'s and `//pct`'s
    reports still cover tests that run on Linux x86-64 alone). Run again, it found what drifted while it ran nowhere:
    MongoDB's driver at 5.13.0 (a product jar since 2d2c3f04df, 2026-10-17) and at legend-engine's 5.3.1
    (`@maven_upstream`) on the same classpath: 155 PCT and parser-equivalence targets in the guard's reports, about
    185 in all with the 30 edge and engine-lane build steps no report covers (#229's audit); the upstream pool now
    leaves MongoDB's four jars out, as it leaves out the other drivers (`release.MODULE.bazel`), and every target that
    carried its copy carries the product's.

### 6.7 Deleted once measured
- **The download cache's actions/cache** (the product job's restore and save, and the pins' hash) is measured with and
  without on one PR run, and deleted if BuildBuddy's remote downloader alone is as fast. Test jobs already skip it,
  because they measured faster without it (2026-12-07).
- **The diagnostics** (network bytes, the CPU line, `du -sh`) are deleted. BuildBuddy's page for each invocation shows
  timings and bytes.

**As built (PR 4, 2026-12-10):**
- **The download cache: measured, about 8 s slower without it, and deleted on the user's word.** The product job,
  Linux x86, from a warm remote cache
  every time (its 1,514 actions all remote cache hits or internal), its step times from GitHub's job results and
  Bazel's own from its log. With the cache: the 18 such product jobs of the 22 green `gate.yml` push runs on `main`
  from 48444555363 to 48665032576 (the range's 23rd, 48516464611, is a second attempt and left out; the other 4 built 8
  to 12 actions on the runner), and the 36 such of other PRs' runs on 2026-12-10 (48565319128 to 48667511297). Without:
  #210's five runs (48669538664, 48670354106, 48671241321, 48672158212, 48673474052). The restore, the build step and
  the job are GitHub's times (a step's or the job's start to its end); the analysis, the execution and the critical
  path are Bazel's own, from its log. The audits of #210 rebuilt every number from those records.

  | | with the cache, `main`: 18, median (range) | with the cache, PRs: 36, median (range) | without, #210: each of 5 |
  |---|---|---|---|
  | the restore (1,192 MB on Linux) | 9 s (8 to 14) | 9.5 s (7 to 14) | none |
  | Bazel's analysis, where it fetches the downloads | 38.5 s (22.1 to 59.5) | 38.0 s (18.7 to 80.9) | 39.9, 49.5, 56.4, 51.4, 75.4 s |
  | **the restore and the analysis together** | **47.3 s (32.1 to 67.5); mean 48.4 s** | **47.5 s (27.7 to 87.9); mean 48.4 s** | **median 51.4 s; mean 54.5 s** |
  | Bazel's execution, every action a cache hit | 29.4 s (10.0 to 43.1) | 39.3 s (13.2 to 151.1) | 23.0, 84.1, 34.9, 46.9, 22.1 s |
  | its critical path | 4.2 s (2.6 to 14.3) | 9.4 s (2.9 to 48.3) | 7.9, 35.4, 9.2, 12.9, 8.9 s |
  | the product build step | 67.5 s (51 to 93) | 80.5 s (48 to 185) | 63, 134, 92, 99, 99 s |
  | the job | 90.5 s (76 to 116) | 105.5 s (71 to 221) | 77, 147, 107, 111, 116 s; median 111 s |

  - **What the cache changes, its restore and the fetching in Bazel's analysis, is about 6 s, not measurably more than
    the noise:** a mean of 48.4 s with it (on `main` and on PRs alike), 54.5 s without; a median of 47.3 to 47.5 s with
    it, 51.4 s without. The difference of the means, +6.1 s, has a one-sided permutation p of about 0.10 (on the first
    four runs alone it was +0.9 s). Bazel's analysis alone is 15.8 s slower without the cache (p about 0.004), and the
    restore's 9.5 s, which goes, pays back most of that. One job's analysis alone varies more than 6 s from run to run
    (with the cache, 18.7 to 80.9 s on PRs).
  - **The whole job, against other PRs' runs:** PR runs spend longer than `main`'s in Bazel's execution, where it reads
    its actions' outputs from BuildBuddy's action cache, which the downloads cache never held, with the cache or
    without; so #210's runs are compared with theirs: a job median of 111 s without, 105.5 s with; the build step and
    the restore, a median of 99 s without, 91.5 s with (the median of each job's sum).
  - **A sixth run, and the time of day ruled out** (the second audit of #210, 2026-12-11): the head's own run,
    48676807904, analysed in 65.6 s (its job 127 s). Over six runs the restore and the analysis average 56.4 s
    without the cache against 48.4 s with it, **+8.0 s**, one-sided permutation p about 0.04 (0.05 against PRs alone,
    0.06 against `main` alone, 0.08 against the 29 runs on Bazel 9.3.3); the medians differ by 6.1 to 6.6 s. The 12
    product jobs with the cache that ran in the same hour as #210's (22:41 to 23:52 UTC, 48664894215 to 48676484414)
    analysed in 29.2 to 49.5 s, a mean of 38.0 s; and Bazel's version does not explain it (with the cache, 39.3 s on
    9.3.3, 38.2 s before). So the downloader alone is about 6 to 8 s a product job slower: not "as fast", 6.7's
    condition.
  - **So deleted, on the user's word** (2026-12-11, told it is about 8 s a PR: "8s total? That'd not worth it is it?"):
    about 8 s a product job (one a PR, whose late shards wait on it, and one a platform a night) is not worth what the
    cache costs: the restore and the save, the pins' hash and its guard, and an entry a platform in the repository's
    10 GB of Actions cache. The restore, the save and the pins' hash go from `gates-run.yml`, with the restores that
    read the cache in `pages.yml` and `engine-verdict.yml`. To bring it back: `git revert 0f32d98f2a` ("the downloads
    cache deleted"), its conflicts, all in comments of `gates-run.yml`, `pages.yml`, `NIGHTLY-SIMPLE.md` and
    `ci_policy_test.py` (reworded by #210's later commits), resolved to the cache-era text, with this section.
- **`pages.yml`'s build** (with the cache, 22 green runs, 48457828291 to 48666334296: the restore 11 s, 7 to 20; the
  build step 58 s, 44 to 98; its analysis 37.9 s) is not measured without it: it runs only after a push to `main` or by
  a dispatch, which deploys. What it fetches is a part of the product job's (`//:sites` is `//site:dist`, with the same
  flags), and the product job fetched all of it about as fast without the cache (above). It had the cache but not
  BuildBuddy's remote downloader, so it now writes the downloader's two lines as `gates-run.yml` does. Its first run
  after the merge is the measurement.
- **`engine-verdict.yml`** (by hand, no BuildBuddy) restored the same cache, which nobody saves any more: the restore is
  deleted and its jobs fetch the downloads themselves. Being changed, its checkouts keep no credential, and
  `.github/zizmor.yml`'s exception for them ("until it is next changed") is gone.
- **macOS, Windows and Linux arm64** lose the product job's cache too (the nightly's build stage; with it, the night
  48574020044's restores took 8 to 17 s); their first night without it is their measurement.
- **The guard:** `//tools/guards:ci_policy_test`'s rule 3, the downloads cache keyed by every pin, became: no workflow
  caches Bazel's downloads (a path under `bazel-repo`) with `actions/cache`; a cache brought back is a decision, made
  with its measurement. Every job's cache of the Bazel binary (bazelisk's, keyed by `.bazelversion`) stays.
- **The diagnostics:** `tools/ci/net-bytes.sh` and its three steps, the runner's CPU line and the product job's `du -sh`
  of the downloads folder are gone. (`pages.yml`'s `du -sh` of the site it publishes is not one of them, and stays.)

### 6.8 Heavy correctness on every PR (after the heavy failures are fixed)
- **Measured 2026-12-10, from the night 48448374297 and #178's labelled run:**
  - fresh, the server databases' PCT (50 targets, 55 test-minutes), the rest of PCT (28 targets, 27) and the corpora
    (17 targets, 10) ran in shards that finished in 6 to 9 minutes: about a PR's own worst case;
  - from the cache, the passing ones answered in about 2 minutes a job;
  - no single target took over 4 minutes.
- **So they move into PR lanes,** with a repack of the PR map: about 7 or 8 more jobs a PR, at about the same wall
  time. Each test moves only once it is fixed.
- **What stays nightly-only:**
  - the measurements (`nightly_reports`) and the scale tests (`nightly_scale`), up to 20 minutes each;
  - the cloud databases (billed);
  - the other platforms (the user's ruling).

**As built (PR 5, 2026-12-10).** The heavy failures were fixed: the night 48574020044 on 699b3993e2 passed every heavy
group, the known-red suites were emptied (#201), and the trial 48655630268 ran the extra lanes green. The user,
2026-12-10: "For 5, I think all heavy tests pass now?" So all three groups moved at once.
- **The lanes.** `nightly_servers`, `nightly_pct` and `nightly_corpora` became the lanes `servers` (50 targets),
  `pct_more` (28) and `corpora` (17) of `//gates:lanes`. Each member is a correctness test, a pass or a fail of its
  own: PCT and channel B against their ledgers, #TS against DuckDB, the door-parity pins, the census floors and
  ceilings (`//parser-equivalence:diagnostics`, `//spec:manifest_world_census`), the reference lane's reasons, the
  oracles' drift, the Python lock re-resolved. The three suites and `lanes` are tagged manual: a suite that //...
  matches runs every test it lists, manual or not (probed on 9.3.3), so `bazel test //...` and the nightly's Bazel 10
  analysis of //... reach the heavy tests no more than before. CI names them; `tests(//gates:lanes)` expands them.
- **The PR map** (`tools/ci/shards.json`), repacked from the Linux x86 times of the night 48574020044 and the trial
  48655630268 (the longer of the two, `tools/ci/run_times.py`): 18 early shards and 9 late (a late count of 8; the
  split between the C pool and the rest adds one), 27 shards for main's 21, so six more jobs a PR. The early count
  was raised until the longest early shard, counted by memory as Bazel schedules it
  (`--local_resources=memory=HOST_RAM*.6`: a 4,096 MB PCT target holds 1.7 of a runner's four test slots), was no
  longer than main's map counted the same way over the same times: 343 s against 366 s. The packer
  itself counts cores (`cpu:N`), not memory; the corpora are a C lane (`shards.C_LANES`: the warehouse corpus reads the
  GraalVM server).
- **The night's extra map** (`tools/ci/shards-linux-nightly.json`) holds the measurements and the scale tests alone:
  three jobs for twelve. `run-heavy` runs those on a PR now.
- **What each platform runs is a suite; where a test cannot run is a constraint** (2026-12-11). The user, asked
  "Should #211 keep the heavy tests on Linux x86 only for now?": "Yes keep heavy to Linux for now". A first cut
  (0c96504b35) put `LINUX_X86_64_ONLY` on 55 of the 95 heavy tests, in about 15 places; the user, of it: "For 211 still
  feels like we are hacking or at least not taking a step back and thinking thru holistically? What is the right expert
  bazel way to do this 'run everything on Linux x86, run subset on everything else'? That makes it simple and easy".
  Bazel's usual split, built instead: a test's `target_compatible_with` says where it CANNOT run, a fact, and Bazel
  skips it there on a desk as in CI; a test suite says what a platform's CI CHOOSES to run, a policy, in one place.
  - **The suites** (`gates/BUILD.bazel`): Linux x86-64 runs `//gates:lanes`, every lane, as every PR does; macOS,
    Windows and Linux arm64 run `//gates:lanes_every_platform`, every lane but `servers`, `pct_more`, `corpora` and
    `browser` (below). `bazel test //gates:lanes_every_platform` runs what those platforms' CI runs; widening it is a
    line of that suite and a repack of the three maps. The policy is lane-level alone: a platform runs a lane or not.
  - **One table** (`tools/ci/platform_suites.bzl`): each CI platform's suite, loaded by `tools/ci/BUILD.bazel` and read
    by `tools/ci/repack.sh` (through `shards.py`). Each platform's map is packed from its suite's lanes;
    `//tools/ci:shards_test` holds each map to exactly its suite's tests, its lanes whole, and Linux x86-64's to every
    lane; `gates-run.yml`'s lanes mode (a `run-platforms` PR's macOS, Windows and Linux arm64 jobs, a dispatch) runs
    the lanes the platform's map holds, so no workflow list says what a platform runs.
  - **Constraints only where a test cannot run:** Trino's ten PCT targets (`LINUX_AND_MACOS`) and the Python lock's
    check (`LINUX_ONLY`), the next bullet; the embedded MariaDB, MySQL, ClickHouse and MongoDB on Linux x86-64, by
    their builds, as on main. The first cut's other constraints are reverted (the DuckDB-lite and SQLite PCT lists,
    channel B on H2, Postgres, SQLite and twice, the #TS replay on Postgres, the parser-equivalence diagnostics, the
    corpora and door-parity tests, the reference lane and the census, the oracles, and `spec/corpus.bzl`'s parameter),
    so those tests, and the re-bless targets their macros make (`//spec:update_reference_lane`,
    `//tools/engine-runner:update_batteries` and `:update_pure_v1_oracle`, `//tools/python:requirements.update` on
    Linux arm64), run on any desk they can run on again.
  - Section 6.6's "Bazel's constraints, not CI's filters" is kept in spirit: the suite is Bazel's, queryable and held
    by a test, never a filter in a workflow's flags; constraints keep to where a test can run at all.
- **Trino and the lock's check cannot run everywhere** (2026-12-11, the independent audit of #211, M1). Trino 483
  starts on Linux and macOS alone: its server's `TrinoSystemRequirements.verifyOsArchitecture` prints "Trino requires
  Linux or Mac OS X (found %s)" and exits 100 on any other OS (read with javap from the pinned
  `io.trino_trino-main-483.jar`), and `//testing` `EmbeddedTrino` starts that server's own main. So the ten Trino PCT
  targets take `LINUX_AND_MACOS` (`tools/platforms/defs.bzl`), and Bazel skips them on Windows. The lock's check (and
  its `.update`) takes `LINUX_ONLY` (the second audit of #211, N1): the check compares the lock's whole text with a
  fresh resolution's, the lock was written on Linux, and on macOS ipykernel asks for appnope, so appnope's `via` gains a
  line (shown with pip-tools 7.5.3 run as the check runs it; on Linux arm64 the text is the lock's, byte for byte); on
  Windows the package set differs (`pywinpty` added, `pexpect` and `ptyprocess` dropped). Today no CI runs either off
  Linux x86-64 in any case: their lanes are not in `//gates:lanes_every_platform`.
- **PR 3's 17 tests the same way** (2026-12-11; the user: "Why are we not also fixing pr3 browser ones? Too
  expensive/complex?", then "We shouldn't just group these tests as a grouping or something?"). PR 3 had kept them on
  Linux x86-64 by `LINUX_X86_64_ONLY` (6.6's "As built"), a choice of where CI runs them rather than a fact. Each can
  run elsewhere: the dispatch 37661408648 (2026-10-07) ran the eleven harnesses of then on macOS and Windows, all green;
  the Linux arm64 nights ran them until PR 3; the pinned Chromium is fetched for Linux x86-64 and arm64, macOS on both
  CPUs and Windows x86-64, and the workflows' guard's actionlint and shellcheck are pinned for the same five. So their
  constraints are gone (each takes its own platforms again: the pinned Chromium's, `browser_test`'s default; for the
  workflows' guard, shellcheck's; for Query's, the warehouse's native image's through its dependency), and
  `LINUX_X86_64_ONLY` with them, unused. They are a lane of their own, `browser`, in `//gates:lanes` and not in
  `//gates:lanes_every_platform`: DataCube's twelve harnesses (`//datacube:run_stress_test` and every
  `//datacube:verify_*_test` but the smoke harness and `verify_app_test`, which every platform runs as before),
  `//query:verify_test`, `//query:tools_build_test`, `//site:verify_test`, `//studio:verify_test` and
  `//tools/guards:workflows_test`, out of `datacube`, `ui` and `checks`. A C lane (`shards.C_LANES`), as those three
  are, in `//gates:local` beside them, and in the Windows job's Eastern zone should Windows run it again.
- **The maps.** The PR map (`tools/ci/shards.json`), repacked from the times it was packed from (above): the same 27
  shards (18 early, 9 late) holding the same tests; only the lanes the shards name (their titles, `lanes`) and the map's
  `c_lanes` and `lanes` moved with the 17 tests. The night's extra map is unchanged. macOS's, Windows' and Linux arm64's
  are packed from `//gates:lanes_every_platform`'s lanes, from the platforms' times of #211's earlier repacks, at main's
  shard counts: macOS 12 early and 12 late (24), Windows 7 and 9 (16), Linux arm64 6 and 9 (15), their longest estimates
  964 s, 627 s and 582 s (main's maps: 24, 16 and 15 shards). Built first and dropped on 2026-12-11: those maps took the
  heavy tests compatible there (55 on Linux arm64, 54 on macOS, 44 on Windows; 17, 29 and 18 shards), by times estimated
  from Linux x86's.
- **Measured on the PR's own run** (gates run 48672679616, on d010d3d13a): 47 jobs for 41 (six more shards), 8.7
  minutes from the first job's start to the last one's end, against recent PR runs of 41 jobs: 3.9, 4.2 and 8.9
  minutes for changes to CI (48662043092, 48669538664, 48665964628), 11.0 and 11.3 for a change to code (48658879949,
  48665226075). Its longest job was shard-02 (8.5 minutes), which ran `//spec:door_parity_corpus_h2` afresh (224 s);
  the 13 early shards holding the server and PCT tests answered from the cache, in 1.6 to 2.5 minutes each.
- **Measured on a change to core** (2026-12-11, the audit of #211's S5): the same public method added to core's error
  library on #211's branch (#222, gates run 48737832037: the 95 heavy tests afresh among 400 of 795, 10.6 minutes, 42
  jobs at most at once) and on `main` alone (#221, run 48737828940: 10.4 minutes, 35 jobs), started together: the heavy
  tests cost about 0.2 minutes; the warehouse's job still set the wall. PR 6 (6.11) takes it under ten minutes.
- **Not measured:** the heavy tests on macOS,
  Windows and Linux arm64, which no run has made: no CI runs them there now; a trial that widens
  `//gates:lanes_every_platform` measures them first.

### 6.9 Runners (ruling 5)
- **The repository is public,** so GitHub's standard runners cost nothing per minute. With 500 concurrent, the nightly's
  peak of about 98 jobs is far from the limit.
- **So the shards stay on standard runners:** the GitHub-native way to use many machines, costing complexity, not money.
  This plan removes the interpreting around them, not the shards themselves.
- **Two measurements after this plan, each one run, no commitment:**
  1. **Larger runners within $300 a month.** Larger Linux runners bill per minute even for public repositories (roughly
     6 cents a minute for 16 cores; check GitHub's current list), so the budget covers a few critical-path jobs, not
     CI. Find which jobs set the wall time (likely the build stage's native images, and the night's 20-minute scale
     measure), and measure those alone.
  2. **Remote execution on our own runners.** BuildBuddy's executor programs connect outward, so a matrix of GitHub jobs
     could each run one while one job drives `bazel test` across them. That would be real remote execution on free
     runners, with no shard maps or stages. It is unusual and possibly fragile, and whether BuildBuddy's plan allows
     our own executors is not checked. One spike, then the user decides.

### 6.10 Bazel 9.3.3

- **Read from Bazel's tags on 2026-12-10** (`git ls-remote`): the latest stable release is **9.3.3**; 9.4.0 is a release
  candidate; 10.0.0 has only pre-releases. We ran 9.2.0; PR 1b (#199) moved us to 9.3.3 the same day.
- **Why now:** 9.3.0 made `--rewind_lost_inputs` the default (section 5a), which PR 2 depends on, and a patch release
  within Bazel 9 is the smallest kind of upgrade.
- **How:** its own PR after PR 1: `.bazelversion`, the lock file Bazel rewrites (CI runs `--lockfile_mode=error`), and
  `run-heavy` with `run-platforms` once on its final commit, since it changes the build on every platform.
- **The cost:** built-in rules can change their actions' command lines between releases, so the first runs after it
  rebuild more from scratch.
- **Bazel 10 later:** the repository already analyses everything under Bazel 10's breaking flags (`--config=bazel10`),
  so that upgrade waits for a stable 10.

### 6.11 PR CI under ten minutes on a change to core (PR 6)
**Approved by the user, 2026-12-11**, asked whether they approved PR 6's changes to the design and the ruling (this
section, the design page's two rewritten paragraphs and the merge-flow ruling's one sentence), with the first night as
the first test of its nightly path: "Approved and merge please".

The user, 2026-12-11: "Let's do the PR to bring PR under 10 min".

- **Measured first** (four runs of a change to core, the same hour, read from GitHub's jobs and logs): on `main` alone
  48734936217 and 48737828940 (10.2 and 10.4 minutes from the first job's start to the last one's end), on #211
  48734590961 and 48737832037 (10.6 and 10.6 minutes, 47 jobs, a peak of 42 at once). The investigation before them
  (core-change runs: a median of 603 s on Bazel 9.2.0, 658.5 s on 9.3.3) ruled out queueing, set-up, cache misses,
  retries and BuildBuddy errors. On #211 the end was:
  - **the warehouse job** (it ended 10.5 minutes into both runs): it waited for the build stage until 310 to 347 s, then
    its images step took 74 and 56 s, downloading every output of the lane's tests with every action a cache hit, the
    images built by the stage, and its tests 238 and 218 s, about 560 s of test time on a runner that runs four at once;
  - **the early shard-02** (ended at 9.9 and 10.2 minutes): `//spec:door_parity_corpus_h2` (354 and 349 s afresh) after
    its shard's 233 targets analysed for 126 and 122 s, the C pool's one-second tests having piled onto its shard;
  - **the guardrails' shard** (9.6 and 9.3 minutes): two shards of 251 and 202 s after the stage;
  - **the early JVM shards** holding the server databases' and PCT's tests (up to 9.6 minutes), packed from the night's
    times, which a change to core exceeds: up to 1,299 s of test time a shard.
- **What changes:**
  1. **The guardrails in four shards: measured, and dropped.** `//compatibility/test-runner:guardrails`'s 329 methods'
     times in 48737832037 (414 s, the longest 92 s), dealt as `tools/junit/JUnitMain.java` deals them, gave four shards
     of at most 166 s (the same calculation gives the two measured shards, 232 and 182 s, exactly). Run so, four JVMs on
     the runner's four cores, every method took about twice as long (the 92 s one 134 s; 680 s of methods for 414): its
     slowest shard took 230.6 s on a change to core (48744527459) and 260.7 s on this PR's own run (48744472528),
     against 198.0, 202.8, 201.5 and 251.1 s at two shards in the four timed runs. So it keeps two.
  2. **The warehouse lane in two jobs** (`tools/ci/shards.py`'s `WHOLE_LANE_PARTS`): `warehouse` (Python's tests and the
     warehouse's own, with the images step where it runs, the `bazel run` check and the wheel) and `warehouse_datacube`
     (the lane's eight DataCube tests, 214 s of test time). The lane's own two jobs, not its tests packed into the late
     shards (the user reverted that on 2026-12-08): about 60 s off its tests, one job more.
  3. **No images step where the job waited for this run's build stage** (a PR's, the merge queue's and `main`'s Linux
     jobs): the stage's `image_compiler`, `image_engine` and `image_server` built and uploaded the three images, and the
     test step, with `--remote_download_minimal` as every shard's, downloads what a test it runs reads. The wheel the
     job keeps is built alone after the tests and the launch check (from the cache), each in a step of its own since
     the audit (As built, below). The night, the lanes mode and every other platform keep the step: 56 to 74 s off the
     warehouse's job.
  4. **The two WebAssembly pages of `//:wasm`** (`//sdlc-server:page`, `//wasm:engine_planner`) **out of
     `generators_corpus_h2`**: listed there (`tools/ci/stage.bzl`, `builds.json`), they made the 56 lane tests that
     read them (a `bazel query` of `rdeps` at 28769ae7d4: 52 in jobs with the C toolchain, DataCube's, the browser
     harnesses, the guardrails, the warehouse's; and 4 without it, `//depot-client:wasm_test`,
     `//pure-protocol:twins_test`, `//sdlc-client:wasm_test` and `//wasm:round_trip_test`) wait for that job, which
     ended 38, 56, 79 and -5 s after the product job in the four runs, and 154 s into 48744527459 without them. They are
     the product job's pieces now, which builds them in `//:wasm` with the C toolchain; `generators_corpus_h2` still
     builds them without it, as its `cache_only` (new in `builds.json`; `gates-run.yml`'s mode builds builds it with the
     group's targets): the outputs of the two configurations are not shared, and with the product job's build alone
     (48744527459) the no-C late shard built `//wasm:engine_planner` itself for 135 s, its step 179 s for 57 to 65 s
     before. The four no-C tests find them built only because the map packs them into the one no-C late shard
     (shard-32), which waits for `generators_corpus_h2` for its other tests' pieces: nothing holds them to a shard that
     waits for it, and a repack that put one in another no-C shard would have that shard build the pages itself, slower
     but with the same answer. (A new job of their own was tried first, and dropped: the other platforms' maps and the
     night's, which this PR leaves to #211, would have to wait for it.)
  5. **The PR map repacked from the four runs' times** (`tools/ci/run_times.py` over them: each test's longest), at 22
     early shards and 9 late (10 with the JVM pool's), for 18 and 8 (9): `builds.json`'s `ready_s` from the same runs
     (each job's latest end), and the early C pool given 6 of the 22 (`--count-c`, kept in the map as the counts are: by
     load it got 5, whose level reached `//spec:door_parity_corpus_duckdb`'s 293 s, and that shard took 239 targets), so
     each door-parity test has a shard of its own and the 16 JVM shards at most about 1,030 s of test time each (by the
     four runs' times, 8 of them 1,032 to 1,033 s and the rest 298 to 915 s: the packer levels their load, in which a
     test's time counts once for each core it holds and each shard it is split into), where #211's held up to 1,299 s
     on a change to core. 35 jobs of tests (product_checks among them) for 29: a peak of about 48 jobs at once for 42.
- **Not changed:** the stage's poll of 30 s (it measured 31 to 34 s from a job's end to the wait's go): every late job
  reads the run's jobs once a poll with the run's token, which GitHub limits to 1,000 requests an hour a repository, and
  the twelve late jobs of a run, polling twice as often, would spend about twice the 70 to 80 requests a run they spend
  now, with several PRs an hour. Bazel's version and flags. And `//compatibility/test-runner:guardrails` still waits for the
  native images, through `//core:shipped_edge_reach`, a `genquery` whose scope names them: a genquery reads the targets'
  graph, not their files, so it may need none of the stage, but `//tools/ci:shards_test` holds a test to every job a
  query of the graph says it reads, and changing that is a change to the guard (a follow-up, measured first).

**As built (PR 6, #223, 2026-12-11).** Measured as the four runs were: a throwaway PR, a public static method added to
`LegendCompileException` (returning a value no earlier run used, so no cached result is shared). The user, 2026-12-11:
"Yes pr6 as built with another timing run". That run is a pair started together, as the user asked: #226, #211 alone at
a1d3601c6b (the commit `main` merged), and #227, this PR at 2eddb03189, the same method added on each, their gates runs
created two seconds apart (09:02:22 and 09:02:24). The first same-time pair before it was `main` and #211 (#221 and
#222, created 07:37:16 and 07:37:17); this PR's first two timings, #224 and #225, ran with no pair, #225 an hour after
#222 (08:41:12), not with it, so the last two columns compare runs an hour apart.

| | 48750293843 (#226: #211) | 48750298138 (#227: this PR) | 48737832037 (#222: #211) | 48747059678 (#225: this PR, at cc28ecc81b) |
|---|---|---|---|---|
| created | 09:02:22 | 09:02:24 | 07:37:17 | 08:41:12 |
| first job's start to last job's end | 9.7 minutes (580 s) | **8.85 minutes (531 s)** | 10.6 minutes (636 s) | **8.75 minutes (525 s)** |
| jobs; the most at once | 47; 41 | 53; 47 | 47; 42 | 53; 48 |
| test targets run afresh, of 795 | 339 | 396 | 400 | 399 |
| the product job ended (seconds into the run) | 304 | 273 | 272 | 297 |
| the five that ended last (minutes into the run) | `warehouse` 9.6; shard-02 (door parity on H2, checks, DataCube) 9.2; shard-26 (DataCube) 8.9; shard-19 (`//datacube:verify_features_test`) 8.9; shard-18 (servers, PCT) 8.6 | shard-15 (servers, PCT) 8.8; shard-25 (checks, DataCube) 8.4; `warehouse` 8.3; shard-23 (`//datacube:verify_features_test`) 8.3; shard-26 (`//datacube:verify_flow_test`) 8.2 | `warehouse` 10.5; shard-02 (door parity on H2, checks, DataCube) 9.9; shard-20 (the guardrails) 9.6; shard-26 (DataCube) 9.3; shard-12 (servers, PCT) 9.2 | shard-23 (`//datacube:verify_features_test`) 8.7; shard-24 (the guardrails) 8.6; `warehouse` 8.5; shard-29 (DataCube) 8.4; shard-26 (`//datacube:verify_flow_test`) 8.4 |
| the last early shard; the last late job | 9.2; 9.6 | 8.8; 8.4 | 9.9; 10.5 | 8.4; 8.7 |
| door parity on H2; on DuckDB | 9.2 (shard-02); 5.4 (shard-03) | 4.4 (shard-01, alone); 6.4 (shard-18, alone) | 9.9 (shard-02); 8.4 (shard-03) | 5.6 (shard-01, alone); 5.5 (shard-18, alone) |
| `warehouse`; `warehouse_datacube` | 9.6 (its images 44 s, its tests 212 s) | 8.3 (tests 195 s); 6.8 (tests 122 s) | 10.5 (its images 74 s, its tests 238 s) | 8.5 (tests 196 s); 7.2 (tests 121 s) |

- **The pair** (#226, #227): 9.7 minutes for #211, 8.85 for this PR, both green. Two differences between them lean
  opposite ways: #211's build stage ended about 30 s later (its product job at 304 s, against 273), which every late
  job waited for, and #211 ran 57 fewer tests afresh (339 against 396; the rest answered from the cache). The early
  shards wait for no stage: there #211's ended at 9.2 minutes (shard-02, door parity on H2 behind 233 targets), this
  PR's at 8.8 (shard-15, servers and PCT).
- **#211's branch, timed twice** with the same kind of change (#222 on 0c96504b35, created 07:37:17; #226 on
  a1d3601c6b, 09:02:22), took 10.6 and 9.7 minutes, and `main`'s run started with #222 (#221, 48737828940) 10.4: runs
  an hour or more apart differ by most of a minute, so a comparison is made of runs started together. This PR's two
  timings (#225 and #227) took 8.75 and 8.85 minutes.
- **The stage ended later in 48747059678** (the product job at 297 s, against 239 to 273 in the four runs), so every
  late job waited longer for it.
- **The first timing** (48744527459, the throwaway #224 on 8b8c80292d: 9.0 minutes, 47 at once) ran the guardrails in
  four shards and the two pages from the product job alone, and showed both items above: the guardrails' slowest shard
  230.6 s (its job ended last, 8.9 minutes), and the no-C late shard building `//wasm:engine_planner` itself (8.8
  minutes; 6.9 in 48747059678, its step 68 s). 57acc6be26 kept the guardrails at two shards and had
  generators_corpus_h2 build the pages again, as its cache_only.
- **The throwaway PRs and their branches**, every one closed unmerged, the branches left, since no session here can
  delete a branch: #219 (`claude/ci-timing-core-change-1796971586`) and #220 (`claude/ci-timing-main-1796973356`), the
  first two reference runs (#211's 48734590961 and `main`'s 48734936217, created 07:13:43 and 07:16:12); #221
  (`claude/ci-timing-api-main-1796974615`) and #222 (`claude/ci-timing-api-pr211-1796974615`); #224
  (`claude/ci-timing-pr6-1796977455`) and #225 (`claude/ci-timing-pr6b-1796978465`); #226
  (`claude/ci-timing3-pr211-1796979720`) and #227 (`claude/ci-timing3-pr6-1796979720`).
- **This PR's own runs** (no change to core): 48744472528 green, 7.0 minutes (the guardrails in four shards, run
  afresh, 6.9); 48747027790 green, 4.8 minutes.
- **After the audit (2026-12-11, its S1):** the warehouse job's launch check and wheel build, until then inside its
  test step after the tests, are steps of their own named `bazel ...` (`gates-run.yml`), in the same order: where no
  images step runs they download what it did (the server's image, the 78 MB wheel), and inside the test step an exit
  of Bazel's own from them after green tests was judged by the tests' `results.json` alone and never rerun; a step of
  its own is judged by the exit it records, as the images step is (`//tools/ci:night_test`).

### 6.12 The pauses (2026-12-11)
**Approved by the user, 2026-12-11:** on Bazel's version: "I'm good to keep 9.3.3"; asked to approve this section: "We
have to stop asking me about updating docs in general".

The user, 2026-12-11: "dig into the bazel slowness and pauses holistically".

Read from GitHub's jobs and logs of nine runs of a change to core (PR 6's 48747059678 and 48750298138, and the
throwaways below), and from each step's Bazel profile and gRPC log, which the throwaways kept as artifacts.

- **The wait after "Build completed successfully": no difference between 9.2.0 and 9.3.3 at 14:01 UTC; slow waits at
  some hours, on 9.3.3 between 20:16 and 03:57 UTC and once on 9.2.0 at 18:02. Whether 9.3.3 is slower inside those
  hours is unproven.** The wait is Bazel uploading what it built locally before it exits. Since #199 it had measured a
  median of 10 to 14 s, up to 29 s, against about 2 to 3 s on 9.2.0, and a self-written local cache showed no
  difference between the two versions. The A/B (the throwaway #230, run 48797863297, 14:01 UTC) ran both versions at
  once on the same commit against BuildBuddy, with `--experimental_remote_grpc_log`:
  - image_engine's 90.7 MB image (39.1 MB on the wire, zstd) uploaded in 2.65 s on 9.2.0 and 2.59 s on 9.3.3; the
    waits were 2.7 and 3.0 s;
  - the warehouse images build waited 3.4 and 1.8 s;
  - a fresh 90 MB blob, built 15 times on each version, uploaded in 1.7 to 3.4 s on both, with or without compression,
    the event service or the disk cache;
  - no call failed and none was retried (only NOT_FOUND and ALREADY_EXISTS answers, alike on both).

  Both versions were fast at that hour. The waits read from the jobs' logs:
  - on 9.3.3, from 00:10 to 00:57 UTC (48679252477, 48686142912), the product job waited 13.1 and 16.7 s,
    image_engine 13.0 and 18.4 s, and the warehouse job 15.9 and 29.2 s;
  - on 9.3.3, image_engine waited 3.9 to 5.3 s from 03:16 to 03:57, and 2.6 to 3.1 s in the six runs from 07:14 to
    08:41;
  - on 9.2.0, the warehouse job of 48125380730 (12-08 18:02) waited 2.7, 3.6 and 10.9 s.

  No 9.2.0 run that uploaded anything was measured between 20:16 and 03:57: the nine from 12-09 21:31 to 12-10 02:41
  were all cache hits, and 48149264346 (20:03) waited 0.0 s with 6 local actions. So the slow hours are shown, and
  their cause is not. A 9.3.3-only cause is unproven either way until an A/B runs inside them. The sampler of both
  versions' uploads (run 48799755820, its artifact `ab-sampler`) ends at 20:00 UTC, before the hours seen. Bazel stays
  9.3.3, on the user's word above.
- **The pauses of a change to core's run**, as medians (maxima) over the three baseline runs (48747059678,
  48750298138, 48802045249). Each job on the critical path pays the rows marked "every job".

| Pause | Where | How long | Who pays on the critical path | Cause | Fix, and its saving |
|---|---|---|---|---|---|
| before any Bazel job | the plan job, then each call's `lane matrix` job | 15 to 18 s from the run's creation | every job | two jobs in sequence: the plan (6 to 9 s), then the matrix (about 8 s) | the matrix computed by the plan job: about 8 s. Not done: it changes `gates-run.yml`'s inputs and the nightly's calls |
| set-up | `Set up job`, the checkout, the Bazel binary's cache | 11 s (15) | every job | the checkout of a 195 MB tree: 8 s (11) | none cheap: tests read `docs/` (69 MB of it) |
| Bazel's start | the client and the server | 3.5 s (9.3) | every job | the server's JVM | none |
| Swift's detection | every job's analysis | 17.2 s (58) in 41 of 42 jobs (48802045249); 13.7 and 15.2 s alone | every job, the product job's included | rules_swift, through aspect_rules_js, detects the machine's Swift by compiling a program with the runner's `swiftc`, and the analysis waits | **#234**: analysis 17.2 s shorter (median of 46 jobs paired), 45 s off the run (pair A, below); in the three-way run, analysis 12.9 s shorter (paired) |
| the server databases' downloads | the early shards with server tests (14 of 22) | Trino 29 s (56), MariaDB 19 s (37), MySQL 13 s (21), ClickHouse 10.6 s (30), MongoDB 5.6 s (15.5), in parallel within a job | those shards | each job downloads and unpacks the tarballs (Trino's is 852 MB) | the remote repository cache was measured and dropped (below). Follow-up: have the packer charge a shard for the repositories it fetches, so fewer shards fetch them |
| the rest of the analysis | every job | early shards 66 s (190), stage 41 s (79), the product job 53 s (78) | the early shards; the product job, which every late job waits for | fetching and loading. At 09:02 a shard's analysis took 2.5 and 3.7 times what it took alone at 14:12 (shard-15 145 against 58 s, shard-20 190 against 52 s); at 14:25, 1.2 times (72 and 63 s) | #234 above; the rest varies with the hour, as the uploads do |
| the product job's WebAssembly | the product job's critical path | //wasm:planner's TeaVM 133 s (48802045249) | every late job that waits for the product job | three or four TeaVM compiles at once on four cores | follow-up: a stage job of its own for the planners, measured first |
| the stage's poll | the late jobs' wait | 18.4 s (33) from the awaited job's end to the wait's go, over 36 waits; 6.11's 31 to 34 s were single waits near a whole period (a 30 s sleep and a 2 s read) | the 12 late jobs | a 30 s poll of GitHub's API | not done: at 10 s, about three times the requests, against GitHub's 1,000 an hour for a repository (6.11) |
| the upload at the end | every Bazel command that built something | stage jobs 0.4 s (2.8) in the three runs (08:41 to 14:25); up to 29 s from 20:16 to 03:57 UTC on 12-10 and 12-11 | the stage jobs | slow at some hours, its cause unproven (above) | none in this repository |
| reading the cache | the stage and late jobs' builds | the same build, every action a cache hit, on six runners at once (48808910147): the product job's 66 to 126 s, the warehouse images' 83 to 138 s | the stage and the late jobs | the remote cache's calls, whose summed time varied between runners at the same moment (their profiles) | none in this repository |
| a shard's tail | the early shards' tests | shard-15 (48750298138): 898 s of tests in 297 s on four slots, against 225 s packed perfectly | the early shards | Bazel's order of the tests | none cheap |
| the steps after the tests | every job | 5 s (16) | every job | the results, the logs' and the wheel's uploads | none |
| `gates green` | after the last job | 5 to 6 s | the run | the one required check's job | none |
| queueing | when runs overlap | job starts delayed up to 66 s (48802058608) | whichever jobs wait | the account's concurrent jobs, shared with other runs and CodeQL's four jobs on every PR | none here |

- **Off Linux x86-64:** rules_swift's repository also holds the Xcode and Windows toolchains, which nothing here loads
  (nothing builds Swift or uses Apple's rules), but no macOS, Windows or Linux arm64 job has run with the override yet:
  the next nightly, which runs those platforms, is its proof there.
- **Measured and dropped:**
  - No disk cache in CI (#235, closed unmerged). In one pair (48799755820), the product job's build with every action
    a cache hit took 77.9 s with the disk cache and 61.3 s without. Three more pairs started together (48808910147)
    took 82.9, 80.7 and 126.0 s with it against 82.6, 96.2 and 66.9 s without. The warehouse images build took 93.5,
    99.8 and 138.4 s against 83.5, 129.8 and 106.9 s. That is no difference beyond the runs' spread, and none on a
    change to core either (pair B, the three-way run).
  - Bazel 9's remote repository cache (`startup --experimental_remote_repo_contents_cache`), filled and read back in
    48799755820: shard-20's analysis took 123 s against 59 s without it, shard-15's 68 s against 60 s. Package
    creation, which reads each BUILD file from the cache one at a time, took 62.6 s of summed time against 4.9 s.
  - Not uploading the 78 MB wheel to the remote cache: `//datacube:jupyterlab_test` and `//datacube:marimo_test`
    (`warehouse_datacube`) read it from the cache. Without the upload, that job and every later run would build the
    wheel again.
- **The timings** (each arm with a public static method added to `LegendCompileException`, returning a value no earlier
  run used; started together; from the first job's start to the last job's end):
  - **Pair A:** `main` (#236 at dd93fac0ba, run 48804625844) took 8.98 minutes; #234 (#237 at ec8a6f771d, run
    48804627333) took 8.23. No job waited more than 4 s for a runner. #234's analyses were 17.2 s shorter (the median
    of the 46 jobs, paired by name), and its product job ended at 237 s against 276.
  - **Pair B:** `main` (#236 at f7523e4051, run 48806382803) took 10.38 minutes; #235 (#238 at 768ad4693a, run
    48806381520) took 9.23. In #235's arm the late shards ran fewer of their tests and answered the rest from the
    cache (shard-28 ran 0 of 20, against 17 of 20 in `main`'s arm), and `main`'s shard-22 alone ran to 10.3 minutes.
    So the wall clocks are not a comparison. Over the jobs that ran the same tests in both arms, #235's exec times
    differed by -7.0 s (early shards, median) and -1.7 s (stage jobs): within the runs' spread.
  - **A three-way run first** (`main`, #234 and #235 at 14:24): `main` 9.40 minutes (48802045249), #234 8.98
    (48802050557), #235 8.78 (48802058608). Other sessions' runs and CodeQL's jobs were running too, and the account's
    limit on concurrent jobs held some jobs: #234's stage jobs started 15 to 38 s late, and #235's jobs up to 66 s late.
    So its wall clocks are not a comparison, though the paired per-job numbers are (#234's analyses 12.9 s shorter).
- **The throwaway PRs and their branches**, every one closed unmerged, the branches left: #230
  (`claude/ci-ab-bazel-upload-1797000000`: the A/B, then 48799755820's probes and sampler); #236
  (`claude/ci-timing-pauses-main-11`), #237 (`claude/ci-timing-pauses-swift-12`) and #238
  (`claude/ci-timing-pauses-disk-13`), whose branches each kept every step's Bazel profile as an artifact.

### 6.13 The cloud jobs

**Approved by the user, 2026-12-11:** asked how much harness-level parallelism would cost against merging this
version: "If that's too expensive now, let's get the new 12 job version also merged to main", answered that it was (a
new test-runner mechanism with its own design, about a day, mainly fewer jobs, not less time).

The user, 2026-12-11: "want to profile the cloud jobs, would like to dig in and see if we can get all the cloud jobs to
finish within 8 min PR time as well including the very long snowflake timeseries jobs but also just the 3 'regular'
cloud jobs".

**The profile, from what already ran** (no cloud run made for it): every cloud job of nine runs, read from GitHub's jobs
and their logs (Bazel's console: its invocations, its analysis, each test's `PASSED in` line and the running test's
seconds on each progress line) and the jobs' `results.json`: the nights 48439320609, 48448374297, 48574020044 and
48726067222, and the `run-cloud` PR runs 48230811877, 48289674649, 48307247205, 48534779163 and 48550850183 (#170, #179,
#187; each test run afresh, every build action a cache hit). Seconds; the median of the nine, then the range. A night's
"to its first test" holds its build from the cache, a step of its own (about 60 to 100 s).

| Job | Its length | To Bazel | Analysed | To its first test | Its tests | Its tests' time, summed | Its slowest test |
|---|---|---|---|---|---|---|---|
| `cloud_databricks` (10 tests) | 590 (550-750) | 16 (10-22) | 64 (45-95) | 87 (73-143) | 466 (434-657) | 1,157 (1,090-1,516) | 197 (172-230) |
| `cloud_bigquery` (9-10) | 636 (413-708) | 17 (12-32) | 60 (52-77) | 82 (73-102) | 529 (325-613) | 1,251 (716-1,525) | 193 (109-276) |
| `cloud_snowflake` (10) | 618 (496-705) | 16 (11-18) | 63 (47-99) | 85 (60-120) | 499 (399-634) | 1,118 (908-1,426) | 171 (130-250) |
| `cloud_snowflake_ts` (6 targets, 11 runs) | 1,701 (1,455-1,879) | 16 (12-18) | 68 (42-84) | 92 (57-99) | 1,596 (1,379-1,815) | 3,404 (3,206-3,900) | 1,100 (954-1,322), the island's slowest shard |

Each job's last 2 to 16 s are its results' upload. So:
- **Set-up is not the problem:** checkout, the Bazel binary, the remote cache's key and the credentials take 10 to 32 s;
  Bazel's server and analysis (334 packages, 39,169 targets for a PCT job) 30 to 60 s more; fetching the tests' inputs
  from the cache about 25 s. No job compiled anything: every build action was a remote cache hit.
- **Nor is a database's start:** the shortest suites (channel B's Unclassified, 22 to 41 s including a JVM's start and
  its PCT discovery) bound any warehouse's resume or a Databricks serverless warehouse's start well under that. Warming
  a warehouse while Bazel builds would save next to nothing.
- **The time is the tests', one statement at a time, run three or four at once.** A PCT test is a JVM that sends its
  suite's statements one after another (channel B's runner over its suite's 93 to 469 PCT functions in order, channel
  A legend-pure's interpreter): a cloud round trip each, so channel B's Essential (345 functions) takes 109 to 276 s on
  a cloud against 40 s on DuckDB in the same night (48726067222). Bazel ran three or four of a job's ten at once:
  `--local_test_jobs=12` (gates-run.yml's `test-jobs`) was capped by `--jobs`, the runner's four cores ("WARNING: High
  value for --local_test_jobs: 12. This exceeds the value for --jobs: 4. Only up to 4 local tests will run
  concurrently", in every cloud job's log). Memory held them too: with `--local_test_jobs` set, Bazel 9.3.3 counts
  each test's `resources:memory` tag (its `memory_mb`) against .bazelrc's `--local_resources=memory=HOST_RAM*.6`,
  about 9.6 GB on a 16 GB runner, beside the number of tests (`StandaloneTestStrategy`, `SimpleSpawn`,
  `ResourceSetOrBuilder` and `ResourceManager`, read at 9.3.3's tag, and a 9.3.3 experiment, by the audit of #232's
  second round; its first round's S2 said the opposite, which was wrong). Two channel A JVMs of 4,096 MB fill it, so
  progress lines such as "(4 actions, 2 running)" stay for minutes. So a job's tests took 325 to 660 s for 716 to
  1,525 s of test time, where its slowest single test took at most 276 s.
- **The #TS job is the island's slowest shard, and Snowflake's compiler.** Its eleven runs (the documents, four replay
  parts, six island shards) went four at a time for the same reason; in the night 48726067222 the four replay parts
  started first, the documents at 225 s, and the island's first shard at 373 s, which then ran 1,100 s alone to the
  job's end. The island's six shards summed 2,830 s there (`results.json`): its slowest shard is 1,100 s where the other
  five average 346 s. TS_DECISIONS item 18b measured why: Snowflake compiles these statements for minutes and runs
  them in milliseconds (the gallery 99.1% compile; macd C 315 to 344 s of compile, 21 nested SELECT levels; one island
  statement, a SAMPLE BY's `__let0`, 598.6 s to compile at 0a1d84b2c; the documents' spec-13 130.5 s), and compiling
  is Snowflake's cloud services, so a bigger warehouse would not shorten it. Each island query also opens a workspace
  of its own (a new login, a schema, four tables loaded, the query, the schema dropped: about ten round trips around
  each statement).
- **No test re-proves what the lanes prove:** each cloud test is the one place its database answers. Channels A and B
  send their suites' statements to the same database by two roads (legend-pure's interpreter and lite's own compiler);
  each is judged by its own ledger. Running one channel on a cloud would halve the PCT jobs' statements, but it drops
  tests: the user's to decide, not proposed here.

**The changes, ranked by what they save on a PR** (money: what the clouds bill. GitHub's standard runners cost this
public repository nothing; Snowflake bills its warehouse by the second while it is up, Databricks its SQL warehouse
likewise, BigQuery by the bytes a query reads, so running a job's statements at once costs no more and a shorter job
less):

| # | Change | Saves | Money | Complexity |
|---|---|---|---|---|
| 1 | Each database's PCT in four jobs (Essential; Relation; Standard; Grammar and Unclassified), each job's tests at once | the regular jobs from 413-750 s to about 85 + 276 + 10 = 371 s at worst (the slowest test seen, BigQuery's channel B Essential), 300 s typically | none; less warehouse time. The clouds see about ten sessions at once where they saw four (Snowflake's X-Small queues past eight running statements; a Databricks warehouse with more than one cluster may scale out) | low: gates/BUILD.bazel's suites and the two workflows' lists |
| 2 | `test-jobs` takes effect: `--jobs` with `--local_test_jobs` (tools/ci/lane-flags.sh) | lets a job run more than four tests at once (the island's six shards) | none | one line |
| 3 | Snowflake's #TS tests in two jobs (the island's six shards; the documents and the replay's four parts), each job's tests at once | the #TS job from 1,455-1,879 s to about 90 s + its slowest run (the island's slowest shard, 954 to 1,322 s): about 17 to 24 minutes | less warehouse time | low |
| 4 | Each test's runs and slowest test cases in `results.json` (tools/ci/bep.py, version 3: a shard's time, its start, and its test.xml's ten slowest cases, names and times alone) | nothing by itself: it names the island's slow methods and every shard's time, which a sharded test's summary hides | none | low |
| 5 | The #TS tests split by measured time (the island's methods into more shards, the replay's parts and the documents' examples dealt by their times) | down to the slowest single statement's compile, plus a workspace and a JVM: about 600 s if the island's 598.6 s statement still compiles that long | none | moderate: needs 4's numbers first, and the documents a part property of their own |
| 6 | Fewer statements' compile on Snowflake: the open A/B of TS_DECISIONS 18b (lite's level merging, SelectMerge and SelectLayers, against macd C's 369 s) | what it takes off the slowest statements | none | a product change: the user's |
| 7 | One workspace per JVM for the island (seeded once, read by every query) | about ten round trips a query, a few seconds each of some hundreds of queries | none | changes the test's isolation (each query in a workspace of its own, item 10's choice): the user's |
| 8 | A larger runner for the cloud jobs (16 cores: every test of a database in one job) | the same as 1, with fewer jobs | about 6 cents a minute: a few dollars a run | low, but money: the user's |

**Under the PR's cap of 50 jobs at once** (the user, 2026-12-11: "we also need to keep the build to 10 min and under 50
concurrent jobs at peak"). A PR's run starts its build stage, its early shards and its late shards (which wait for the
stage inside their jobs) with the plan: 46 to 48 jobs a minute in, a change to core (48750298138) or not (48800212637,
this PR's own run). The four cloud jobs started with them (needs: plan), 48 at once on the `run-cloud` runs above
before PR 6's map, 51 to 52 by today's; fourteen would be 62. So on a PR the cloud now starts when the build stage ends
(`needs: [plan, linux-build]`, `!cancelled()`: it reads nothing the stage builds): 88 to 104 s into a run whose builds
are cached, as a `run-cloud` run's usually are (the label goes on a commit that has run), when about 30 other jobs are
left (46 a minute in, 34 at 90 s, 22 at 120 s in 48800212637); 323 s into a change to core, about 31 left. About 44 at
once either way. The cloud jobs end about 1.5 minutes later for it: a PCT job at about 1.7 + 6.2 = 7.9 minutes into
the run at worst, 6.5 typically. The night is not a PR: its cloud starts at once as before, ten jobs more beside the
night's 94 to 98 (section 6.9; NIGHTLY-DESIGN.md 9.8), the cloud's cap outside NIGHT_SLOTS (150).

**What keeps a job inside its runner is Bazel's memory budget** (above: each test's `memory_mb` against about 9.6 GB),
not the packing alone; the packing decides how many of a job's tests fit in it at once. A suite's two (4,096 and
2,048 MB) run together; the Grammar and Unclassified jobs' four (12,288 MB) run three at once, so a channel B test waits
for a channel A test to end (50 to 65 s in 48802902006); each #TS job's tests (1,024 MB each, at most nine in the
budget) all at once. **A new cloud test goes into a job's suite** (gates/BUILD.bazel's `cloud_<database>_<part>`, or the #TS
jobs'): one listed only in a database's group (`cloud_databricks` and the like) passes the lane guard and
`//tools/ci:heavy_groups_test` and runs in no job (the audit of #232, nit 3).

**What was done** (this PR): 1 to 4, the PR's cloud after its build stage. **What needs the user's word:** the #TS job cannot reach eight minutes by CI alone
while one statement compiles for more than about six minutes on Snowflake (5 cannot go below it); 6 or 7 is a change to
the product or to the test, and 8 money.

**As measured (2026-12-11, one `run-cloud` run, every cloud test afresh).** The throwaway draft #233 is this PR's
7e8a346efd plus an unused constant in core's `CloudBackend`, so every cloud test's inputs changed, the practice of
section 6.11's timings. Its first run built and cached everything; the label then went on, as on a typical `run-cloud`
PR. Gates run 48802902006, green, 22.0 minutes from creation to its last job's end (the `run-cloud` runs above took 25
to 31):
- **At once:** the peak was 46 jobs, 54 s in, before the cloud; the build stage ended at 93 s and the fourteen cloud
  jobs started at 99 s; 42 at once at 120 s, and never more after.
- **The twelve PCT jobs: 184 to 292 s each** (3.1 to 4.9 minutes), 41 to 84 s to the first test. The last ended 6.6
  minutes into the run. `results.json`'s runs put each job's tests within 2.6 s of each other, but a run's `start` is
  when Bazel scheduled it, before it waits for memory: in the three Grammar and Unclassified jobs "(4 actions, 2
  running)" stayed for 40 s or more, and the channel B tests waited about 50 to 65 s for a channel A test to end (the
  audit of #232's second round).

| PCT job | Its length | Its tests, each (channel A, B; the last job's A Grammar, A Unclassified, B Grammar, B Unclassified) |
|---|---|---|
| BigQuery: Essential, Relation, Standard, Grammar and Unclassified | 276, 283, 188, 195 | A 170, B 209; A 156, B 213; A 102, B 133; 94, 55, 58, 21 |
| Databricks: the same | 277, 292, 211, 219 | A 165, B 212; A 160, B 218; A 117, B 161; 105, 64, 68, 29 |
| Snowflake: the same | 225, 213, 283, 184 | A 135, B 157; A 132, B 143; A 154, B 216; 83, 49, 60, 26 |

- **Snowflake's #TS: 921 s and 1,212 s.** The documents and replay job took 921 s: the documents 855.3 s, 45 s short
  of their `large` timeout of 900 s (614 to 838 s in the nine runs above), and the replay's parts 405, 251, 375 and
  714 s. The island job took 1,212 s: its six shards all started at 0 s and took 1,141, 362, 197, 595, 222 and 413 s.
  Its test cases, the first time any run showed them, name the slowest shard's cause:
  `everyFunctionOfTheCatalogPlansAndRuns` 948.7 s, one method over the catalog's 106 calls, each a query in a
  workspace of its own, one after another. It is not one statement compiling. The next are `theSharpeRatioIsGsQuants`
  411.5 s (two queries, one with seven words), `aWindowsRampApartFromItsSizeIsGsQuants` 235.0 s,
  `wordsOfNObservationsOfALineOfSeveralRowsOnADateAreRefusedNamingTheFix` 204.1 s, and none of the rest over 89 s.
- **Cost:** the clouds' bills are not readable from here. By the estimate above, Snowflake's warehouse was up about 20
  minutes, for about 26 before; Databricks about 5 minutes, for about 10.

**The risks, and what is not proven** (section 11, item 8, holds the first):
- **The documents' examples ran 855.3 s of their 900 s timeout** in the one run of this layout (614 to 838 s in the
  nine before; about 21 Snowflake sessions at once where there were about 8 is a likely cause, not a proven one). One
  slow night times them out: a FLAKY test at best, a red night if both attempts time out. The timeout stays as it is:
  the fix is the follow-up PR #239, which runs the examples in four methods, a shard each.
- **The night's cloud at fourteen jobs** has had no trial night: the first night after the merge is its test.
- **An automatic rerun of a failed `linux-build`** now reruns a `run-cloud` PR's cloud jobs too, which need it; their
  tests answer from the cache then. Not observed.

**As built: the #TS split (#239, 2026-12-11).**

**Approved by the user, 2026-12-12:** asked "On #239, accept splitting the replay tests by count?": "Yes write the
design, and yes to all four".

Item 5 of the ranking above, built by count where item 5 says "dealt by their times" (a departure the user approved,
above); item 7 measured, then dropped:
- **The island:**
  - `everyFunctionOfTheCatalogPlansAndRuns` is eight test methods. Each plans and runs every eighth of the catalog's
    106 calls and holds them as before (`TsIslandTest.CATALOG_PARTS`).
  - The island runs in nine shards, not six.
  - Each query keeps its own workspace on a server database, as before. One workspace per test method (item 7) was
    built and measured below, then reverted: the #TS jobs' length is set by the replay's with it (measured) and, by
    the estimate below (unproven), without it; item 7 stays the user's to decide.
- **The documents' examples:** four test methods, each every fourth example of the file. The Snowflake target shards
  them four ways; the Postgres and ClickHouse lanes run the four in one JVM.
- **The replay:** eight parts, not four.
- **The jobs:** the #TS tests are three jobs, each within Bazel's memory budget (about 9.6 GB of `memory_mb`), so each
  runs all its tests at once:
  - the island's nine shards, 9,216 MB;
  - the replay's eight parts, 8,192 MB;
  - the documents' four shards, 4,096 MB.

  That makes fifteen cloud jobs.
- **Dealt by count, not by measured time.** JUnitMain deals the island's methods round robin in name order, so the
  balance rests on where the slow methods fall (TEST_SHARD_INDEX, Bazel's shard one more; the audit of #239):
  - `theSharpeRatioIsGsQuants` falls with catalog part 2 at index 7;
  - the window-ramp test with part 3 at index 8;
  - `wordsOfNObservations...` with part 6 at index 2.

  The replay's parts take every eighth statement.

**Measured:** gates run 48864998375 on 1ee5e650ca, `run-cloud`, green. Every cloud test ran afresh, since main's #234
had changed their inputs. **That run included the shared workspace (item 7); the final commit reverts it to the
per-query workspace the island had before**, so the island's numbers below are item 7's, not the final commit's.
- **The run:** 15.6 minutes from creation to its last job's end (22.0 in 48802902006).
- **Jobs at once** (seconds from the run's creation): the peak was 47, 18 to 19 s in, before the cloud. The fifteen
  cloud jobs started at 94 s, and 32 jobs were running at 120 s.
- **The twelve PCT jobs:** 167 to 270 s each.
- **The island's job: 621 s** (1,212 before).
  - Its shards: 195, 144, 194, 150, 202, 114, 154, 572 and 411 s.
  - Its slowest methods: `theSharpeRatioIsGsQuants` 424.2 s; the window-ramp test 204.1 s; catalog part 3 151.7 s;
    `wordsOfNObservations...` 118.1 s; catalog parts 8, 4, 2 and 5 at 99.1, 97.0, 88.9 and 59.3 s; the rest at most
    68.6 s.
  - The catalog's eight parts take about 550 to 670 s together, against 948.7 s as one method: about 5 to 6 s a query
    where each had its own workspace's 9.
  - **Without the shared workspace, as the final commit has it (an estimate, unproven):** each query costs about 3 to
    3.5 s more (Snowflake's query history: a median 3.0 s of a workspace's own statements), so the slowest shard about
    650 to 670 s and the island's job about 700 to 720 s, below the replay's 836 s.
- **The documents' job: 426 s.** Its shards took 375, 233, 225 and 211 s, against 855.3 s as one method of `large`'s
  900. Section 11's item 8 is closed by it.
- **The replay's job: 836 s, now the #TS jobs' slowest and their bottleneck** (921 s with the documents before).
  - Its parts: 316, 172, 144, 239, 231, 191, 432 and 776 s.
  - The eighth part (every eighth statement from the eighth) took 776 s, more than the four parts' slowest, 714 s,
    which it is half of: dealt round robin by count, the slow statements land in it together.
  - Dealing them by measured time needs each statement's time, which the test prints to its log and CI keeps for no
    cloud test. Their compile is the product side's (TS_DECISIONS 18b).
- **Every answer as before:** every test passed.
- **Cost:** about $2-5 by section 6.13's estimate.

## 7. What stays, and why

| Piece | Why it stays |
|---|---|
| checkout, line endings and long paths, the MSYS label fix, bazelisk on the arm image, the Bazel binary's cache | machine setup Bazel cannot do |
| the BuildBuddy key into `~/.bazelrc`; `tools/cloud-lane-credentials.sh` | secrets reach Bazel only this way |
| `tools/ci/pr_plan.py`; `gate.yml`'s and `nightly.yml`'s `green` jobs | which jobs run, and one required check: GitHub policy |
| `tools/ci/nights.py`, `tools/ci/night_caps.py` | GitHub's late cron and the runner cap: GitHub policy |
| `tools/ci/night_report.py`, `tools/ci/night_tell.py` | the issue and the PR comments; their input becomes `results.json` |
| the shard machinery (`shards.py`, the maps, `builds.json`, `stage_wait.py`) | until the runner measurements (6.9) say otherwise |
| the product job's checks (Bazel 10 flags, A25, the lane guard), `shrink_only.py`, zizmor | they need `bazel query` or git history, which a test's sandbox cannot run |
| `tools/ci/lane-flags.sh`, smaller | it composes the job's `--config`s; its platform branch goes |
| the warehouse job's `bazel run //warehouse:serve -- --port 'x&y z'` and grep | `bazel run`'s own passing of arguments (OD-2(2), U-6), which no Bazel test can run: a stated exception to principle 4 (6.6; the user, 2026-12-10: "Keep the bazel run check") |
| `pages.yml`, `engine-verdict.yml` | deploying the site; a by-hand measurement |

## 8. File by file

| File | Change | PR |
|---|---|---|
| `.github/workflows/gates-run.yml` | the test step: `bazel test`, its exit code, `--build_event_json_file`, `bep.py`, upload `results.json`; `continue-on-error` exactly when the job runs one known-red suite alone; the `known-red` input removed | 1 |
| | `bazel-retry.sh` gone from every step; each failed build's exit recorded (`bazel_exit`) and uploaded as `exit=` | 2 |
| | the head start by `bazel build --nobuild`; the `linux-only-tests` input and `nothing_here` removed; the warehouse's `bazel run` check kept, a stated exception (6.6) | 3 |
| | the diagnostics, and the download cache once measured, removed | 4 |
| | a whole lane's parts as jobs of their own; a build group's `cache_only` built with it; no images step where the warehouse job waited for the stage; its launch check and wheel each a step of its own named `bazel ...`, judged by the exit it records (6.11) | 6 |
| `.github/workflows/nightly.yml` | the two report-only known-red jobs; the report reads `results.json` | 1 |
| `.github/workflows/gate.yml` | labelled heavy and cloud jobs judged as every job; the `linux_only_tests` input removed | 1, 3 |
| `.github/workflows/auto-rerun.yml` | reads the `results.json` and `exit=` artifacts (its token's `actions: write` already reads them) | 2 |
| `.bazelrc` | `common:remote`: the fallback flags (rewinding is 9.3.3's default, set nowhere); `test:remote`: no whole-command retries, a build keeping Bazel's own (the user, 2026-12-10) | 2 |
| | `test:nightly --flaky_test_attempts=2` | 1 |
| `tools/ci/bep.py` (new), with its test | the event log to `results.json` | 1 |
| `tools/ci/night_report.py` | reads `results.json` of every attempt; flaky tests with their recent nights; a skipped test job is "no result" | 1 |
| `tools/ci/rerun.py` | the deleted verdict's own message no longer read as infrastructure | 1 |
| | the rule from `results.json` and GitHub's job results; no regexes | 2 |
| `gates/BUILD.bazel` | the known-red suites; their tests out of their groups; `cloud_bigquery` names its four passing channel B tests | 1 |
| `tools/ci/BUILD.bazel` | the known-red suites as heavy groups (`heavy_groups_test`: each in one group) | 1 |
| the night's map (`tools/ci/shards-linux-nightly.json`) | repacked without the known reds | 1 |
| `tools/ci/shards.py`, `tools/ci/repack.sh`, the maps | each test only in its compatible platforms' maps (not built: found unneeded, 6.6) | 3 |
| | the heavy correctness groups into the PR map; each platform's map holds exactly its platform suite's tests (`tools/ci/platform_suites.bzl`: Linux x86-64 `//gates:lanes`, the others `//gates:lanes_every_platform`); the night's extra map the measurements and scale tests alone | 5 |
| | a whole lane's parts (`WHOLE_LANE_PARTS`: the warehouse's DataCube tests, `warehouse_datacube`); the early C pool's share named (`--count-c`); the PR map repacked from four core-change runs; `builds.json` and `stage.bzl`: the two pages the product job's, built again without the C toolchain as `generators_corpus_h2`'s `cache_only`, `ready_s` from those runs | 6 |
| `tools/ci/lane-flags.sh` | `bazel_exit`: a failed Bazel command's exit, written for the rerun rule | 2 |
| | the platform branch gone | 3 |
| `pct/BUILD.bazel` | the arm64 constraint on the stdDev test (transition; out the same day, #186 having fixed it) | 1 |
| | channel B's `ci-linux-only` tag removed | 3 |
| the browser tests' BUILD files | `target_compatible_with` Linux x86 in place of `ci-linux-only` | 3 |
| `warehouse/BUILD.bazel` | the launch check as a test | 3 |
| deleted | `nightly_verdict.py`, `failures_by_lane.py`, `flaky-report.sh`, `nightly_known_red.txt` | 1 |
| | `bazel-retry.sh` | 2 |
| | `net-bytes.sh` | 4 |
| `tools/ci/night_test.py`, `tools/ci/testdata/` | tests for `bep.py`, the rerun rule and the report, over real event logs (section 9) | 1, 2 |
| `MODULE.bazel`, `tools/cc/no_swift.bzl` (new), `tools/cc/BUILD.bazel` | rules_swift's detected Swift toolchains' repository replaced by an empty one (`override_repo`), so no job's analysis waits on Swift's detection (6.12) | 7 |
| `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md`, `AGENTS.md`, `docs/decisions/dev-loop-and-landing-2026-12-09.md` | the design of record and the briefing say what is true, in each PR | 1 to 5 |

## 9. How it is proven

- **Real event logs as test data, not invented ones.** Each is a probe's own `--build_event_json_file`:
  - a pass, a fail, a flaky test;
  - a test that fails to build, and one that fails analysis;
  - a timeout;
  - **an unreachable cache**: Bazel pointed at a dead address, with and without the fallback flags, so the
    infrastructure case is Bazel's real output too.
- **Tests,** kept to what earns its keep:
  - `bep.py` over each file;
  - the rerun rule: never rerun across a FAILED test, infrastructure by structured facts only;
  - the report reading two attempts.
- **Trials before landing:**
  - a draft PR's own CI;
  - for PR 1, a nightly dispatched from its branch with `night` off (it tells nobody): the new judging on a real night,
    and, once, offline, the old verdict over the same night's output, to see where the two disagree;
  - `run-heavy` once on the final commit;
  - one nightly trial by hand (`night` off, so it tells nobody), checking the report, the known-red job and channel B
    on every platform;
  - the download-cache measurement;
  - the head start's reuse, read from the event log's analysis timing.
- **An independent audit** per PR (xhigh before landing), given the diff and this plan, never my conclusions.

## 10. The order

| PR | What | Needs first |
|---|---|---|
| 1. Bazel judges | the exit code gates; `bep.py` and `results.json`; the report from it, with every FLAKY; the known-red suites and their report-only jobs, the arm64 transition constraint; the nightly's flaky retry | nothing |
| 1b. Bazel 9.3.3 | `.bazelversion` and its lock; `run-heavy` and `run-platforms` once (section 6.10) | PR 1 |
| 2. Infrastructure | the flags of 5a; `rerun.py` from facts; `bazel-retry.sh` deleted | PR 1 (`results.json`), 1b |
| 3. Where tests run | constraints in place of `ci-linux-only`; channel B on every platform; maps per platform (found unneeded, 6.6); the head start without a grep; the warehouse check as a test, its `bazel run` kept (6.6) | PR 1 |
| 4. Measured deletions | the download cache, the diagnostics | the measurement |
| 5. Heavy on every PR | the heavy correctness groups into the PR map, one test at a time as each is fixed; then the lane guard's generic rule, a PR skips no test (every test in a lane, but the by-hand ones). As built: all at once, every heavy test green (6.8, "As built"); the lane guard is unchanged (every test in a lane or in `heavy`'s nightly-only groups, 6.2's "As built"), not tightened, on the user's ruling (2026-12-11: "51 tests yes", the audit of #211's M2) | the heavy failures' fixes |
| 6. Under ten minutes | the warehouse lane in two jobs, with no images step where the stage built them; the WebAssembly pages read from the product job; the PR map repacked from a change to core's times; the guardrails in four shards, measured and dropped (6.11) | PR 5 |
| 7. The pauses | every pause of a change to core's run, found and measured (6.12); no Swift toolchain detection; CI without the disk cache, and Bazel's remote repository cache, measured and dropped | PR 6 |
| Then | the runner measurements (6.9), each with the user's decision | PRs 1 to 4 |

**Each PR:** built, audited, its CI green, merged on the user's word. PRs 2 and 3 can be built side by side once PR 1 is
in.

## 11. Risks, and what is not covered

1. **A test can leave the jobs that judge it** by an edit to `gates/BUILD.bazel`: a PR could put it in a known-red
   suite, or:
   - delete the test;
   - mark it incompatible (`target_compatible_with`);
   - move it out of the lanes into a nightly-only group.

   The lane guard catches a test in no suite at all. Everything else on that list is review's job, as today. A guard on
   new incompatibility constraints is possible, if the user wants one.
2. **Until PR 1 lands, the nightly's verdict keeps its holes.** The heavy failures' session judges by Bazel's exit code
   directly, never by a green night.
3. **The migration lands while the heavy failures' session is fixing tests.** Each fix that lands first simply means one
   fewer known red. A fix after it moves its test out of the suite.
4. **Between PR 1 and PR 2, the retry wrapper's overwrite gap remains:** it reruns Bazel when its output reads as an
   infrastructure failure and rewrites the event log, the second run's exit replacing the first's. With `--keep_going`
   on every PR job, a build failure beside failing tests now exits 1, which the wrapper may rerun where it read a
   test's printed log as infrastructure: slightly wider than before, for one PR. PR 2 removes the wrapper.
5. **Rewinding (`--rewind_lost_inputs`) is off by default at 9.2.0,** and the default from 9.3.0: PR 1b's upgrade makes
   PR 2 rely on Bazel's tested default rather than an opt-in (9.3.3's default, read by PR 2).
6. **The event log after a killed runner** is inferred, not observed (5a). It is the one case rerun without that
   evidence.
7. **A build step's infrastructure failure** (a lost blob, 39; Bazel's crash, 37): closed in PR 2 by two rulings of
   the user, 2026-12-10:
   - a failed build's exit is recorded, and one of Bazel's infrastructure exits reruns its job, as a test's does
     ("Isn't the build the thing most likely to hit infra issue? How expensive/complex is the log");
   - a build keeps Bazel's own whole-command retry of exit 39, while a test command never retries ("Yes, builds keep
     Bazel's retry").

   Every judged `bazel build`, and the late shards' analysis, records its exit when it fails; the test step has its
   event log (6.4, "As built"). Left for a person: a Bazel step that failed before its timeout with nothing recorded
   (a `bazel query` or a check of its own, as in the product's checks).
8. **Closed by #239: Snowflake's documents' examples were 45 s from their timeout** (section 6.13, the cloud jobs as
   measured: 855.3 s of `large`'s 900 s, in gates run 48802902006). #239 runs them in four methods, a shard each:
   211 to 375 s in gates run 48864998375. Their timeout was not raised.
9. **Snowflake's replay's eighth part is 124 s from its timeout** (section 6.13's last "As built": 776 s of `large`'s
   900 s in gates run 48864998375; on `main` the four-part replay's slowest part ran 716 to 784 s on the last three
   nights, the audit of #239). Its parts are dealt by count, so its slow statements land together; dealing them by
   measured time, or the product side's work on those statements, is the fix. Its timeout is not raised.
