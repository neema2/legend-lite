# CI where Bazel judges: the plan (2026-12-10)

**Status: for the user's approval. Nothing is built.**

The user, 2026-12-10:
- "How do you know the verdict is only broken one way ... and can't be wrong the other way";
- "Why do we need to interpret things at all and why wrappers at all, why not just the true bazel output?";
- "How many things in our CI are NOT a pure bazel command? ... see if that's compensating for something or legitimate
  across every single CI job";
- "We can be strict, but ... I really do not want to babysit those";
- "Let's focus now in fixing whole CI now".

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
(about 2,300 lines). Section 6 places every one of them.

## 2. The principle

1. **Bazel decides.** A test step's result is Bazel's exit code: 0 green, anything else red. Nothing between Bazel and
   the job's colour.
2. **Our code only describes.** Reports, PR comments, the night's issue and "ready to come off" are read from Bazel's
   event log (`--build_event_json_file`), its documented machine interface, never from console text. A bug there can
   word a report wrongly; it cannot change a colour.
3. **A rerun never crosses a failed test.** Infrastructure is healed automatically, with no one watching. But a job
   whose event log shows a test that FAILED is never rerun, so a rerun can never turn a real failure green.
4. **A test lives in Bazel.** No test is written in YAML or shell around Bazel.

## 3. The facts it rests on

Probed with throwaway Bazel packages in this repository (2026-12-10, Bazel 9.2.0; the packages deleted after), or read
from Bazel's sources:

| Fact | Evidence |
|---|---|
| Bazel exits 3 when a test failed, 1 when a test did not build or analyse, 4 when no test was left to run | probes |
| A test that fails analysis is absent from the console summary; the event log names it, `ANALYSIS_FAILURE` | probes |
| A test that fails to build is `FAILED TO BUILD` in the summary; in the event log, a target not completed | probes |
| Adding a custom tag to a test does not invalidate its cached result | probe: `(cached) PASSED` after tagging |
| `--test_tag_filters` that leaves no test makes Bazel exit 4 | probe |
| `bazel build --nobuild` with the test flags exits 0 when analysis succeeds; the test command after it loads no package again (it re-configured 3 of 4 targets) | probe |
| The remote cache, unreachable or losing a blob, under `--remote_download_minimal` | section 3a, from Bazel 9.2.0's source |
| A test that failed, then passed on its retry, is `FLAKY`, and Bazel exits 0; the event log has one result per attempt | Bazel 9.2.0's source |
| `--test_tag_filters` given twice: the last one wins, the values never add up | Bazel 9.2.0's source (`LoadingOptions`: no `allowMultiple`) |

### 3a. When BuildBuddy fails

Read from Bazel's own source at tag `9.2.0` (research of 2026-12-10). Each claim was quoted from
`src/main/java/com/google/devtools/build/lib/remote/`, `.../exec/`, `.../skyframe/rewinding/` and
`failure_details.proto`.

| Case | What Bazel 9.2.0 does | Exit | Prevention |
|---|---|---|---|
| Unreachable at the start | its first cache call asks the server's capabilities; that failing is a hard error | 34 `REMOTE_ERROR` (most likely the night of 2026-12-09) | `--remote_local_fallback` with `--incompatible_remote_local_fallback_for_remote_cache`: the lookups fall back to building locally |
| A lookup or an upload fails mid-build | a warning; the action runs locally | none | already so |
| A cache hit's output, held only in the cache under `--remote_download_minimal`, cannot be fetched | the build fails ("also includes other remote cache errors, not just evictions") | 39 `REMOTE_CACHE_EVICTED` | no flag makes it a warning: it ends the job, and the job's rerun heals it (4.4) |
| A needed blob was evicted | "Lost inputs no longer available remotely", then Bazel reruns the whole command ("Found transient remote cache error, retrying the build...", up to 5 times: `--experimental_remote_cache_eviction_retries`) | 39 after the retries | `--rewind_lost_inputs` (off at 9.2.0, Bazel's default from 9.3.0): rebuilds just the lost input, in place |
| The event upload to BuildBuddy fails | `--bes_upload_mode=fully_async`: never fails the build (measured 2026-10-07, in `.bazelrc`) | none | already so |
| A download host is down | BuildBuddy's remote downloader, with its local fallback | none | already so |

Two consequences for the design:
1. **Bazel's own retry of the whole command overwrites the event-log file,** as our wrapper overwrites its output: each
   attempt is a new invocation, and the file is opened afresh. A test that failed in an attempt ending in exit 39 would
   vanish if the retry passed. So:
   - evictions are healed by rewinding;
   - `--experimental_remote_cache_eviction_retries=0`, so any cache failure left ends the job with exit 39 and a
     complete event log;
   - the job's rerun decides by the "no failed test" rule (4.4).

   The cost: a cache outage mid-build reruns the whole job, not just the command. Open decision 5.
2. **A connection that hangs rather than refusing waits `--remote_timeout`** (600 s here) per attempt, for up to 6
   attempts: an hour. Bazel has a circuit breaker (`--experimental_circuit_breaker_strategy=failure`); it is measured
   before anyone adopts it, outside this plan.

**Not confirmed, and settled by the probes of section 7:**
- whether the two fallback flags avoid exit 34 on every path (only the lookup path is confirmed);
- what the event log holds after a runner is killed (inferred: whatever was flushed, with no "build finished" event).

## 4. The design

### 4.1 Gating: Bazel's exit code
- Every test step runs `bazel test ...` and exits with Bazel's code. On every job: PR lanes, labelled heavy and cloud,
  the nightly.
- **Deleted:** `tools/ci/nightly_verdict.py`, the `nothing_here` exit-4 check, and the `known-red` input of
  `gates-run.yml` with its fetch of main's list.

### 4.2 Known reds: a tag at the test, never in a gating job
- A test that is known red carries `tags = ["known-red"]` in its BUILD file, with a dated comment naming the incident:
  the guard-files rule, as for the list today. People put it on and take it off (the user, 2026-12-09: "go on and come
  off are both human").
- **The packer leaves tagged tests out of every gating map** (`tools/ci/shards.py`, which reads the tags from
  `bazel query`). `//tools/ci:shards_test` holds that no tagged test is in a gating job, so tagging without repacking
  fails loudly.
- **One report-only job a night** runs every tagged test: `bazel test --test_tag_filters=known-red` over the night's
  suites. It never gates. Its event log says which passed: "ready to come off".
- **Deleted:** `tools/ci/nightly_known_red.txt`. It moves to tags in the same PR, each entry's dated note going with it.
- **Most of today's known reds should never be tagged.** The reference lane, the warehouse roster, the census and the
  PCT ledgers have their own baseline of expected failures. They are being fixed, or re-recorded with their cause, by
  the heavy failures' session (`docs/records/heavy-failures-2026-12-10/ORCHESTRATE.md` on
  `claude/heavy-failures-brief`).
  The tag is for what is left.

### 4.3 Reporting: Bazel's event log
- Every Bazel step writes `--build_event_json_file`.
- **One small reader,** `tools/ci/bep.py`, turns it into the job's `results.json`: Bazel's exit code and failure
  category, each test's status (passed, failed, flaky, timed out, not built, analysis failed), each test's duration.
  The job uploads it under a name that carries the run's attempt, so a rerun's upload never collides with the first's.
- **Who reads it:**
  - the job's summary (its failed and flaky tests);
  - `tools/ci/night_report.py` (every attempt of every job, so a failure on attempt 1 stays recorded);
  - the rerun rule (4.4);
  - later, the packer's test times.
- **Deleted:** `tools/ci/failures_by_lane.py`, `tools/ci/flaky-report.sh`, and the failed and known artifacts.

### 4.4 Infrastructure: prevent first, then rerun automatically
- **Prevent with Bazel's own flags** (section 3a):
  - `--remote_local_fallback` with `--incompatible_remote_local_fallback_for_remote_cache`;
  - `--rewind_lost_inputs`;
  - `--experimental_remote_cache_eviction_retries=0`.
- **Rerun automatically:** `auto-rerun.yml` reruns a run's failed jobs once, when every failed job is infrastructure by
  structured facts:
  - its `results.json` shows no FAILED test, and Bazel's exit code or failure category is an infrastructure one; or
  - it failed outside its Bazel step, by GitHub's own job and step results: no runner, the runner lost, a setup step,
    a step timeout.
- **Never rerun:** a job whose event log shows a test that FAILED, and a cloud job cut by its timeout (a second billed
  hour for the same answer, as today).
- `tools/ci/rerun.py` reads the jobs' `results.json` and GitHub's job and step results, never log text.
- **Deleted:** `tools/ci/bazel-retry.sh`.
- **The one blind spot:** a runner that dies mid-test may upload no event log. Its job is rerun, as infrastructure.
  BuildBuddy receives the event stream live, so its results could be recovered from there if this ever matters.

### 4.5 Flaky tests
- PRs keep `--flaky_test_attempts=2` (the user's "retry once", 2026-12-07). A FLAKY test now goes into `results.json`,
  the job's summary and the night's report, counted, so a test that keeps going FLAKY is seen without anyone watching.
- **The nightly:** today 1 attempt, so a flake turns the night red. **Proposed:** 2, with FLAKY reported, so a flake no
  longer needs a person to clear the night. Open decision 1.

### 4.6 Scheduling without interpreting
- **Linux-only tests are packed only into Linux maps,** so no macOS or Windows shard is ever empty, and Bazel never
  exits 4 there.
  - **Deleted:** `nothing_here`, and the platform branch of `tools/ci/lane-flags.sh`.
  - The `linux-only-tests: everywhere` mode (a throwaway that ran browser tests on macOS and Windows) goes. Open
    decision 3.
- **The late shards' head start** becomes `bazel build --nobuild` with the test flags: exit 0 on success, with no grep
  for "Couldn't start the build". Its reuse by the test step is measured in the first trial (section 7).
- **The warehouse launch check** (`bazel run //warehouse:serve -- --port 'x&y z'` and a grep, in YAML) becomes a Bazel
  test beside the warehouse's others.

### 4.7 Deleted once measured
- **The download cache's actions/cache** (the product job's restore and save, and the pins' hash) is measured with and
  without on one PR run, and deleted if BuildBuddy's remote downloader alone is as fast. Test jobs already skip it,
  because they measured faster without it (2026-12-07).
- **The diagnostics** (network bytes, the CPU line, `du -sh`) are deleted. BuildBuddy's page for each invocation shows
  timings and bytes.

### 4.8 Not in this plan: remote execution
Splitting work across runners is the largest compensation left: shard maps, early and late stages, waiting for the
build stage. It exists because one `bazel test` cannot spread across machines. BuildBuddy's remote execution would let
it. That deserves its own measurement and ruling, after this plan. Tests that start database servers, and macOS and
Windows, make it a real question, not a switch.

## 5. What stays, and why

| Piece | Why it stays |
|---|---|
| checkout, line endings and long paths, the MSYS label fix, bazelisk on the arm image, the Bazel binary's cache | machine setup Bazel cannot do |
| the BuildBuddy key into `~/.bazelrc`; `tools/cloud-lane-credentials.sh` | secrets reach Bazel only this way |
| `tools/ci/pr_plan.py`; `gate.yml`'s and `nightly.yml`'s `green` jobs | which jobs run, and one required check: GitHub policy |
| `tools/ci/nights.py`, `tools/ci/night_caps.py` | GitHub's late cron and the runner cap: GitHub policy |
| `tools/ci/night_report.py`, `tools/ci/night_tell.py` | the issue and the PR comments; their input becomes `results.json` |
| the shard machinery (`shards.py`, the maps, `builds.json`, `stage_wait.py`) | until remote execution is decided (4.8) |
| the product job's checks (Bazel 10 flags, A25, the lane guard), `shrink_only.py`, zizmor | they need `bazel query` or git history, which a test's sandbox cannot run |
| `pages.yml`, `engine-verdict.yml` | deploying the site; a by-hand measurement |

## 6. File by file

| File | Change |
|---|---|
| `.github/workflows/gates-run.yml` | the test step: `bazel test`, its exit code, `--build_event_json_file`, `bep.py`, upload `results.json`; the head start by `bazel build --nobuild`; the warehouse check, the diagnostics, the download cache (once measured), `known-red` and `nothing_here` removed |
| `.github/workflows/nightly.yml` | the report-only known-red job; the report reads `results.json` |
| `.github/workflows/gate.yml` | labelled heavy and cloud jobs judged as every job: Bazel's exit code |
| `.github/workflows/auto-rerun.yml` | reads the `results.json` artifacts (its token's `actions: write` already reads them) |
| `.bazelrc` | `common:remote`: the fallback flags, rewinding, no whole-command retries (3a); the nightly's flaky attempts (open decision 1) |
| `tools/ci/bep.py` (new), with its test | the event log to `results.json` |
| `tools/ci/rerun.py` | the rule from `results.json` and GitHub's job results; no regexes |
| `tools/ci/night_report.py` | reads `results.json` of every attempt; a skipped test job is "no result", never fine |
| `tools/ci/shards.py`, `tools/ci/repack.sh`, the maps | known-red tests left out; Linux-only tests in Linux maps only; repacked |
| `tools/ci/lane-flags.sh` | the platform branch gone |
| `warehouse/BUILD.bazel` | the launch check as a test |
| the BUILD files of whatever is still known red | `tags = ["known-red"]` with the list's dated notes |
| deleted | `nightly_verdict.py`, `bazel-retry.sh`, `failures_by_lane.py`, `flaky-report.sh`, `nightly_known_red.txt`, `net-bytes.sh` |
| `tools/ci/night_test.py`, `tools/ci/testdata/` | tests for `bep.py`, the rerun rule and the report, over real event logs (section 7) |
| `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md`, `AGENTS.md`, `docs/decisions/dev-loop-and-landing-2026-12-09.md` | the design of record and the briefing say what is true |

## 7. How it is proven

- **Real event logs as test data, not invented ones.** Each is a probe's own `--build_event_json_file`:
  - a pass, a fail, a flaky test;
  - a test that fails to build, and one that fails analysis;
  - a timeout;
  - **an unreachable cache**: Bazel pointed at a dead address, so the infrastructure case is Bazel's real output too.
- **Tests,** kept to what earns its keep: `bep.py` over each file; the rerun rule (never rerun across a FAILED test;
  infrastructure by structured facts only); the report reading two attempts.
- **Trials before landing:**
  - a draft PR's own CI;
  - `run-heavy` once on the final commit;
  - one nightly trial by hand (`night` off, so it tells nobody), checking the report and the known-red job;
  - the download-cache measurement;
  - the head start's reuse, read from the event log's analysis timing.
- **An independent audit** per PR (xhigh before landing), given the diff and this plan, never my conclusions.

## 8. The order: four PRs, each merged on the user's word

1. **Bazel judges:** the exit code gates; `bep.py` and `results.json`; known reds as tags, the packer and the
   report-only job; the report reads `results.json`. Deletes the verdict, the list and the console parsers.
2. **Infrastructure:** the flags of 3a, `rerun.py` from facts, `bazel-retry.sh` deleted, the nightly's flaky attempts.
3. **Scheduling:** Linux-only tests in Linux maps only, the head start without a grep, the warehouse check as a test.
4. **Measured deletions:** the download cache and the diagnostics.

Then remote execution, as its own question (4.8).

## 9. Open decisions for the user

1. **The nightly's flaky attempts:** 1 (a flake turns the night red) or 2 (a flake is reported, never red).
2. **A PR that tags its own failing test** would pass. The list had the same hole until 2026-12-09, when PRs were judged
   by main's copy. Choose: a guard that a new `known-red` tag needs a dated note (as a ledger's ceiling does), or
   review alone.
3. **The `everywhere` mode** for Linux-only tests on macOS and Windows: drop it (proposed), or keep it, which keeps
   one exit-4 check.
4. **Remote execution:** measure it after this plan, or not at all.
5. **A cache outage mid-build:** end the job and rerun it whole (proposed: a complete event log, the "no failed test"
   rule kept), or let Bazel retry the command in place (faster, but its retry can lose a failure, as the wrapper's
   did).
