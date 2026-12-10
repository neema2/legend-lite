# CI, clean sheet: measured, then redesigned (2026-12-07)

The user, 2026-12-07: "rethink our whole CI completely clean sheet from scratch, it's not working for us - need it to be
expert level fast ... Speed is really top priority - but we can't sacrifice safety". This page is the measurement and the
plan. It is a PROPOSAL: nothing is built, and section 11 lists what the user rules before anything lands. **Section 13
holds the user's first answers (2026-12-07) and supersedes the sections above where they differ.**

Everything below is measured from GitHub's API (read-only) unless it says "estimate". The raw data is in `evidence/`
(section 12): 32 recent runs for timing (1,760 jobs, 22,672 steps), and 21 days for failures (271 runs, 312 failed jobs
each classified from its log).

---

## 0. The answer on one screen

| | Today (measured) | After phase 1 (free runners, estimate) | After phase 2 (warm compute, estimate) |
|---|---|---|---|
| PR push to verdict, p50 | **75 min** (p90 98) | **10-15 min** | **5-8 min** |
| Red runs that were not real | **74%** (53 of 72) | under 5% | under 5% |
| Manual re-runs | 12 in 21 days, **19 hours** red to green | 0 (retries are automatic, capped, reported) | 0 |
| Required check passes a red run | **yes, 17 times** (3 hid real failures) | never (fails closed) | never |
| Runner jobs per PR run | 52 lane jobs | about 12 | 1-3 |
| Heavy tests (about 65 targets) | never run by CI | nightly on Linux | nightly; the embedded-database lanes per PR |
| macOS / Windows | every push, 5-slot queue | nightly + PRs touching platform paths; red blocks merges | same |

The five moves, in order of payoff:

1. **Linux per PR; macOS and Windows nightly, plus PRs that touch the platform-sensitive paths.** All 18 real red runs
   in 21 days were red on Linux too; none of the 35 runs that were red only on macOS or Windows was real.
2. **Kill the 4-5 minute cold start every job pays.** Bazel's analysis takes 190-335 s per Linux job (49-73 s on macOS
   for the same lane), most of it apparently unpacking the LLVM toolchain's sysroot. pct_duckdb runs 2.3 min of tests
   inside an 8.7 min job; the corpus runs 6 s to 1.5 min inside 5.5 min.
3. **Cache test results like every other Bazel action, with an uncached nightly as the auditor.** Today every test
   reruns on every push (`--nocache_test_results`), even when nothing it reads changed.
4. **Split work by measured time, not by topic.** core is one 28-minute job of 87 targets on 4 vCPUs; seven single
   targets run 5-9 minutes each and none is sharded.
5. **Retry infrastructure failures automatically, once, and report every retry.** No human clicks "re-run".

---

## 1. What the data says

### 1.1 Waiting, not working, is most of the 75 minutes

- The account is GitHub Free (a public repository owned by a user): **20 jobs at once, 5 on macOS**. The measured
  maximum was exactly 20; the account sat at 20/20 for about 220 minutes of the 32-run sample.
- One run asks for **52 lane jobs** (16 lanes on 3 platforms, plus linux-arm's warehouse lane), so even a single run
  queues; two sessions' PRs at once queue each other.
- Queue wait before a job starts: Linux p50 5.3 min (p90 21); **macOS p50 23 min (p90 59, max 93)**; Windows p50 9 min.
- **macOS finishes last in 13 of 16 runs.** Linux alone finishes at 34 min p50 (that already includes waiting behind
  the other platforms' jobs).
- 104 macOS jobs in 21 days were never started at all ("The job was not acquired by Runner of type hosted even after
  multiple attempts"), after a median 58 minutes in the queue.

### 1.2 Each job starts from nothing

A Linux lane's job, p50 (run 47784509679, every Linux lane; `evidence/lane_phases_and_parallelism_*.tsv`):

| lane | job | before Bazel | analysis | tests/build after analysis |
|---|---|---|---|---|
| corpus_duckdb | 290 s | 70 s | **205 s** | 6 s |
| pct_duckdb | 423 s | 74 s | **203 s** | 136 s |
| sdlc | 329 s | 32 s | **270 s** | 19 s |
| edge_net | 267 s | 36 s | **207 s** | 15 s |
| core | 1,826 s | 49 s | 267 s | 1,499 s |

- Analysis is **190-335 s on Linux, 49-73 s on macOS, 76-139 s on Windows**, for the same lanes. Linux configures about
  16,000 more targets (40,012 against 23,903 for corpus_duckdb), and the log stalls for 110-260 s just before the
  hermetic LLVM toolchain's sysroot (15,676 files) appears. The reading that the sysroot's unpacking and globbing is the
  stall is an inference; step 3's spike proves or refutes it.
- The downloads cache (3.07 GB on Linux) restores in about 32 s, but only the ARCHIVES are cached: every job unpacks
  about 13 GB of external repositories again.
- The product job adds a second, full analysis of `//...` under `--config=bazel10` (about 5 minutes).
- Bazel's remote cache WORKS: core had 1,452 remote hits and 87 local actions; the product job 1,224 hits and none
  local; the native image and WebAssembly came from the cache. **What runs locally is the tests**, because CI forces
  them to rerun.
- 16 Linux lanes × about 4-5 minutes of overhead = **65-80 runner-minutes of pure overhead per run**, against about
  54 runner-minutes of actual test execution (12,853 test-seconds at about 4× parallelism).

### 1.3 Three quarters of the red is noise, and humans clear it

21 days, 72 red run-attempts: **18 real (25%), 53 not real (74%)**. Nightly: 12 red of 20, **none real**. The 12 manual
re-runs: all 12 first failures were noise; 19.1 hours red to green, **815 minutes of it waiting for someone to click**.

| Cause of the 175 not-real failed jobs | Jobs | Gone with Linux-only PRs? | The fix in this plan |
|---|---|---|---|
| macOS runner never acquired | 104 | yes | moved off the PR path |
| Maven Central 404/429 (all before 2026-11-19's mirror) | 20 | already fixed | — |
| Test timeout ("TIMEOUT in 300.1s", mostly Windows) | 13 | mostly | timeouts from measurement; flaky attempts |
| archive.mariadb.org timeout/503 (no mirror) | 7 | no | a second URL (a mirror we own) |
| `//datacube:live_channel_test` flake | 6 | no | flaky attempts + the flaky ledger |
| Bazel hung after the last test, 70+ min to the 90-min limit | 4 | no | a step timeout, then an automatic retry |
| Runner lost (always the Linux datacube lane at 52-57 min) | 3 | no | short jobs; an automatic retry |
| macOS native image on the 7 GB runner; macOS roster quirk | 7 | yes | nightly platform run |
| others (bazelisk download, a corrupt lock file, single-platform flakes) | 11 | mostly | retries; bazelisk cached |

### 1.4 Safety holes today

- **The required check fails open.** A macOS job that is never acquired makes its result `abandoned`; `gates green`
  greps only for `failure|cancelled`, so **17 red runs had a green required check**, 3 of them hiding real macOS test
  failures (45788970603, 46762929697, 46904294108).
- **The nightly is created 8-13 hours late** (scheduled `23 6 * * *` UTC; created 14:44-19:32 UTC most days; none on
  2026-12-01). GitHub's scheduler delays and sometimes drops `schedule` events; nothing notices.
- archive.mariadb.org has no mirror.

### 1.5 Long poles nobody split

Slowest Linux test targets (in-JVM seconds, `evidence/test_times_*.tsv`): stress_suites_h2 516, cypher_parity_postgres
434, verify_flow 418, cypher_parity_native 401, equality_positions_pin 375, cypher_parity 368, iq_parity 344, the system
guardrails 337, parser_parity 311, stress_suites 310. Only the DataCube browser tests are sharded. core is CPU-bound
(5,343 test-seconds in 1,499 s: 3.6× on 4 vCPUs), so it is one long job by construction.

### 1.6 Waste

- Superseded PR runs (cancelled when a newer push arrives) used **27% of all runner-minutes**, after running a median
  30 minutes, and held slots under the 20-job cap meanwhile.
- The heavy suite (about 65 targets: six embedded-database PCT lanes, channel B on seven databases, the cloud lanes,
  the replays, the oracles, the measurements) runs only when a session remembers to.
- `diagnostics.yml` is a separate workflow for a target that is also in `//gates:heavy`; its two failures in 21 days
  were a compile error every lane would also have caught.

---

## 2. Principles

1. **One required check, fail-closed.** Anything but `success` (or a `skipped` the plan intended) is red.
2. **The PR path is everything a change can break that Linux can see; it is as fast as the hardware allows.**
   Other platforms are covered on a schedule and on the paths that are known to break them, and a red platform run
   blocks merges until fixed or waived (section 7).
3. **Never redo work whose inputs did not change** (Bazel's whole contract), and audit that contract every night with
   a run that caches nothing.
4. **Every job has a budget** (target: none over 10 minutes on a free runner), held by a guard that reads measured
   times, and long targets are sharded instead of tolerated.
5. **Infrastructure failures are retried by machines, once; test failures are never hidden.** A test that passes only
   on retry is reported as FLAKY on the run and in a ledger; it is not silent.
6. **The suites in `gates/BUILD.bazel` stay the one list of what is tested.** CI's jobs are a SCHEDULE of those suites
   (shards by time), not a second list. `//gates:local` and "tests in no lane" stay.

---

## 3. The new shape

| Workflow | When | What | Blocks |
|---|---|---|---|
| `ci.yml` | every PR push; every push to main; dispatch | Linux x86_64: about 10-12 balanced shards of `//gates:lanes` + the product build + shrink-only; `ci green` aggregates, fail-closed | the required check |
| `ci.yml` (platform leg) | PRs touching the platform-sensitive paths (`.github/CODEOWNERS`'s list: `.bazelrc`, `MODULE.bazel`, the workflows, `tools/junit`, `tools/postgres`, ...); a label `run-platforms` | the same suites on macOS + Windows (+ linux-arm warehouse) | the required check, on those PRs |
| `platforms.yml` | nightly on main (with a backup trigger, below); dispatch | macOS, Windows, linux-arm, uncached; red opens or updates an issue and sets the platform-health status | merges (section 7) |
| `nightly.yml` | nightly on main; dispatch | Linux, **uncached** (`--nocache_test_results`), the whole of `//gates:lanes` + the Linux heavy tests (embedded databases, oracles, replays) + the parser diagnostics + the `bazel10` analysis + measurements as artifacts; flaky detection | issue + the health status |
| `weekly.yml` | weekly; dispatch | the cloud lanes (Databricks, Snowflake, BigQuery) from a protected environment's secrets; `engine_stress` (6 runner-hours) stays dispatch-only | issue |
| `auto-rerun.yml` | `workflow_run` completed with failure, attempt 1 | reads the failed jobs; if every failure is an infrastructure signature, re-runs the failed jobs once | — |
| `pages.yml` | unchanged (after a green main) | | |
| `diagnostics.yml` | **deleted**: its battery moves into `nightly.yml` | | |

**Nightly reliability.** GitHub created the nightly 8-13 hours late most days. Move it off the busy :00-:30 band and
add a backup: a second schedule two hours later that exits at once if today's nightly already ran. Both runs are cheap
to skip.

**Concurrency.** PRs: cancel the superseded run (as today). main: a group per commit, so pushes never wait in one
queue (three of seven first pushes waited 30, 59 and 82 minutes) and GitHub's one-pending-run rule never drops a
commit's verdict. Platform and nightly runs get groups of their own, so they never wait behind pushes.

---

## 4. Making one job fast (why 2 minutes on a desk is 8-10 in CI)

A desk's run is fast because its Bazel server is WARM: the external repositories are unpacked, the analysis is in
memory, the outputs are on disk. A CI job pays all of that from zero. pct_duckdb's 8.7 minutes:

| Part | Today | After phase 1 (estimate) | How |
|---|---|---|---|
| Runner wait | 5-20 min | about 0 | Linux only; fewer jobs; Pro's 40 slots (11, D5) |
| Checkout + downloads cache | 40-75 s | 40-60 s | — |
| Bazelisk download | 4 s, sometimes fails | 0 | cache the Bazel binary |
| Unpack 13 GB of externals + analysis | 203 s | **about 60 s** | step 3: stop the Java lanes needing the LLVM sysroot, or serve unpacked repos from BuildBuddy |
| Tests | 136 s | 136 s, or **0 s** if nothing they read changed | test-result caching |
| **Total** | **8.7 min + wait** | **about 4 min, about 1.5 when cached** | |

The fixes, in order:

1. **The LLVM sysroot.** A spike runs `bazel cquery`/`aquery` on `//gates:pct_duckdb` to find which edges reach the
   C toolchain, and measures analysis with and without them. Candidate fixes, best first: (a) only the targets that
   compile C (the native image, the native library, the Python bindings) resolve the hermetic C toolchain, so the Java
   lanes never touch it; (b) the sysroot as one archive input instead of a 15,676-file glob; (c) Bazel 9's
   `--experimental_remote_repo_contents_cache`, which serves unpacked external repositories from the remote cache
   (BuildBuddy) instead of unpacking them in every job (experimental; needs reproducible repository rules). macOS,
   which has no such sysroot, analyses the same lanes in 49-73 s: that is the target.
2. **The `bazel10` analysis of `//...`** (about 5 minutes) moves to the nightly.
3. **Test-result caching** on PRs and main pushes (section 7.3 says why it is safe).
4. **Bazel itself cached** (the bazelisk binary), so no job downloads it.

**For a session or a desk (the user's question 4, "teach me"):**

- A warm Bazel server is the whole trick. Keep one server per tree; never `bazel clean`; run the narrow target
  (`bazel test //gates:pct_duckdb`, `--test_filter`, `bazel run //spec:corpus_one -- duckdb <test>`).
- A fresh cloud session pays CI's cold start and more (no BuildBuddy). Give sessions a READ-ONLY BuildBuddy key as an
  environment network secret and `--config=remote`: a new session then downloads what CI already built instead of
  building it (the native image, the planner, the bundles). The key never enters the repository.
- In CI, one lane or one target on demand: `ci.yml`'s dispatch takes `targets=` (any Bazel pattern) and `platform=`.
- With test-result caching, re-running a failed CI job reruns only the tests that failed; the rest answer from cache
  in seconds.

---

## 5. Rebalancing: shards by measured time (question 3)

Topic lanes stay as the suites; CI runs SHARDS, each a list of test targets packed by measured time.

- **Budget:** about 6-8 minutes of test execution per shard, so a shard's job is under about 10 minutes with phase
  1's overhead. Linux's total is about 54 runner-minutes of test execution, so about 8-10 test shards, plus the
  product build and the checks.
- **The packing is generated, not hand-kept**: a script reads the nightly's per-target times (the BEP or test.xml,
  already uploaded), packs targets into N shards (longest first), and writes `gates/shards.bzl`; a guard fails when a
  test is in no shard or a shard's measured time is over budget. The nightly proposes a repack when the times drift.
- **Long poles get `shard_count`** (JUnitMain already speaks Bazel's sharding protocol): stress_suites_h2 (516 s),
  the three cypher parity tests (368-434 s), equality_positions_pin (375 s), iq_parity (344 s), the system guardrails
  (337 s), parser_parity (311 s), stress_suites (310 s), verify_flow and verify_cubes (418 and 293 s). Target: no
  single target over about 3 minutes.
- **Memory**: each target's `memory_mb` already tells Bazel how many JVMs fit; a 4-vCPU/16 GB runner keeps the same
  packing it has today.

---

## 6. Never re-run by hand (question 5)

Four layers, each capped and each visible:

1. **Downloads.** Every external download has a second URL (`downloader.cfg`, or a mirror under this repository's own
   GitHub releases for archive.mariadb.org); Bazel's downloader retries are already on.
2. **Bazel's infrastructure exits.** `tools/ci/bazel.sh` wraps every CI Bazel call: on exit 36 (local environment),
   37 (internal error), 38 (build event upload) or 39 (remote cache lost inputs), it runs the same command
   once more and annotates the run. Exit 1 (build failed) and 3 (tests failed) are never retried here, except a
   build failure whose log names a download error.
3. **Tests.** `--flaky_test_attempts=2` on PR and main runs. A test that fails, then passes, is FLAKY: the run stays
   green, the job summary lists it, and a flaky ledger artifact records it. The nightly runs WITHOUT retries and with
   `--runs_per_test=3` on the ledger's recent flakes, so a flake is reproduced and fixed, not tolerated. A test that
   fails twice fails the run. (The user rules on this trade, D3.)
4. **Jobs.** `auto-rerun.yml` re-runs the failed jobs of a run ONCE when every failure carries an infrastructure
   signature measured in section 1.3: runner lost, never acquired, a step timeout with no test failure, a download
   error. Anything that looks like a test failure is left red for a human.

Plus **timeouts that fail fast**: the Bazel step gets a timeout well under the job's (a hang after the last test then
costs 25 minutes and is retried, not 90); each test's timeout comes from its measured time (the 300-s TIMEOUTs).

Expected: of the 53 not-real red runs measured, the PR path would have shown at most a handful, each retried by
machine.

---

## 7. Safety: what protects main, and what we trade

### 7.1 Platforms

- **Evidence for the trade:** in 21 days, all 18 real red runs were red on Linux; the platform-only reds were 35, none
  real. What Linux-only PRs would have missed: one macOS-only roster difference on one branch (which today's gate
  ALSO missed, through the `abandoned` hole), and three Windows-only failures the analysis could not judge.
- **Coverage kept:** PRs that touch the platform-sensitive paths (the CODEOWNERS list, which names the Windows
  contributor) run macOS and Windows before they merge; everything else is covered within 24 hours by `platforms.yml`.
- **"Can break the build if red"** (the user's words): the PR gate's last job reads the latest completed
  `platforms.yml` run on main. If it is red, every PR fails its required check unless it carries the label
  `platform-fix` (the fix itself) or `platform-waived` (the user's explicit waiver, named in the PR). So a platform
  regression stops new landings within a day, exactly as a red main would. (D1 offers a softer version.)
- **The architecture bug class that started three platforms** (DuckDB's `percentile_cont` differing on arm64): Linux
  arm64 runners are free for public repositories and their measured queue is 1.6 min p50. Running the numerics-
  sensitive lanes (corpus_duckdb, pct_duckdb, pct_h2) on linux-arm per PR catches that class without macOS's queue (D4).

### 7.2 The required check

`ci green` passes only when every job it needs is `success`, or `skipped` where the plan says so (a platform leg on a
PR that did not touch platform paths). `abandoned`, `cancelled`, `timed_out` and anything new are red. A guard test
reads the workflow and fails if the aggregator's rule loosens.

### 7.3 Test-result caching

Today's rule (`test:ci --nocache_test_results`, L1e, 2026-10-07) gives every push a verdict of its own and stops a
flake that passed once from staying passed. The trade proposed:

- A cached result is reused only when EVERY input of the test is byte-identical: its code, its data, its toolchain,
  its flags. That is the same contract under which CI already trusts cached compiles and the cached native image, and
  under which the corpus (a build action) is already cached today.
- Tests that read the world (the network, the wall clock, a cloud database) are tagged `external` and never cached.
  Step 5 lists them by running every test twice under the network sandbox.
- **The nightly caches nothing** and reruns everything, so a flake or a non-hermetic test is found within a day.
- What it buys: a change to the UI does not rerun the compiler's 5,343 test-seconds; a re-run of a failed job reruns
  only what failed; main's push after a PR (same tree) answers from cache in minutes.

### 7.4 Merges

Merge queues are for organization-owned repositories only; this one is user-owned. Today's practice stays (a PR merged
up to date with `[skip ci]`, main's push otherwise checked). With test caching, main's own run is cheap enough to always
run. Moving the repository into an organization (free for public repositories) would add a merge queue; that is a
separate decision (D6), not needed for this plan.

---

## 8. Heavy tests and diagnostics (questions 1 and 2)

The heavy suite, by what it needs:

| Group | Examples | Where |
|---|---|---|
| Embedded-database PCT and channel B (no credentials) | `pct_sqlite`, `_mariadb`, `_mysql`, `_trino`, `_clickhouse`, `_mongodb`, `pct_channel_b_{h2,postgres,sqlite,mariadb,mysql,trino,clickhouse}`, the ClickHouse and Postgres replays | **nightly Linux**, sharded; promoted to the PR path once phase 2's compute makes them cheap |
| Oracles, references, parity | the door-parity corpora, `reference_lane`, the engine-runner oracles, `iq_corpus_test`, `pg_regress_corpus_test`, `pct_channel_b_twice` | nightly Linux |
| Cloud (credentials) | Databricks, Snowflake, BigQuery lanes and probes | weekly + dispatch, secrets in a protected GitHub environment, never on a PR |
| Measurements and benchmarks | the `*_measure` targets, `seam_benchmark`, `answer_snapshot`, `manifest_world_census`, the parser diagnostics | nightly, as reports (artifacts), never a gate |
| Very long | `engine_stress` (about 6 runner-hours) | dispatch only, as today's `engine-verdict.yml` |

Step 6 classifies every heavy target by measured time and needs; a target that turns out not to run on a Linux runner
says why beside it. The parser diagnostics are measurements, not gates: they belong in the nightly's reports, and
`diagnostics.yml` goes.

---

## 9. Compute: free runners first, then warm compute

Phase 1 is designed for free GitHub runners and gets most of the gain. Phase 2 removes the cold start itself, and
needs money or a machine. Options to spike against the same suites:

| Option | Gain | Cost and risk |
|---|---|---|
| **GitHub Pro** for the account | 40 concurrent jobs instead of 20 (macOS stays 5) | a few dollars a month; nothing to build |
| **One warm self-hosted Linux runner** (for example 32-48 cores, 128 GB, NVMe; a cloud VM or a rented server) running `bazel test` on all suites in one invocation with a persistent Bazel server | no unpack, no analysis after the first run, all targets packed by Bazel at once; estimate **5-8 min** a PR | about $100-300 a month; one machine to keep healthy (the hosted path stays the fallback); a public repository: the runner takes only same-repository events, never a fork's PR (fork PRs already need approval) |
| **BuildBuddy Workflows** (CI on BuildBuddy's warm runners) or **remote execution** | warm Bazel or wide parallelism, managed | pricing to be checked; remote execution needs every test hermetic in BuildBuddy's executors (Postgres as non-root, the browsers), a larger migration |
| Third-party runners with persistent disks (Blacksmith, Namespace, RunsOn on our own AWS) | bigger machines and a warm Bazel cache per job | per-minute cost; account support to be checked |

Recommendation: Pro now (cheap, no work). Phase 1 on free runners. Then a one-week spike of the warm self-hosted runner
against BuildBuddy Workflows, judged by measured PR p50/p90 and noise rate, and the user picks.

---

## 10. Rollout, step by step

Each step lands on its own, is measured against the numbers in section 1, and is independently reviewed.

| Step | What | Size | Expected effect |
|---|---|---|---|
| 0 | **Safety now:** fail-closed aggregator (+ its guard); nightly time moved + backup trigger; MariaDB mirror; Bazel binary cached | hours | the 17 false greens become impossible |
| 1 | **Linux per PR**; `platforms.yml`; the platform leg on platform paths; the platform-health rule; AGENTS.md's CI sections updated | 1 day | PR p50 75 → about 30-35 min; 35 of 71 noise reds gone |
| 2 | **Never by hand:** `bazel.sh` retries, flaky attempts + report + ledger, `auto-rerun.yml`, step timeouts, measured test timeouts | 1 day | manual re-runs → 0 |
| 3 | **Cold start:** the LLVM sysroot spike and fix; `bazel10` to nightly | spike + 1-2 days | about 2-3 min off EVERY job |
| 4 | **Shards by time:** generated `gates/shards.bzl`, the budget guard, `shard_count` on the long poles | 1-2 days | longest job 28 → under 10 min; PR p50 about 15 min |
| 5 | **Test-result caching** + the `external` tags + the uncached nightly auditor | 1 day | unchanged tests 0 s; re-runs rerun only failures; PR p50 about 10 min for most changes |
| 6 | **Nightly Linux heavy** + measurements + the diagnostics battery; `diagnostics.yml` deleted; weekly cloud lanes | 1 day | the heavy tests run every day |
| 7 | **Compute spike** (warm runner vs BuildBuddy) and the user's choice | 1 week elapsed | PR p50 5-8 min |

Throughout, a small dashboard job (nightly) writes the numbers this page measured: PR p50/p90, queue wait, noise-red
rate, auto-retries, flaky ledger, per-shard time. "Is CI fast and safe?" is answered by those numbers.

---

## 11. Decisions for the user

- **D1 Platform red.** (a) blocks every PR's merge until fixed or waived by label (recommended, "can break the build");
  (b) an issue and a warning only.
- **D2 Test-result caching** on PRs and main, with the uncached nightly as auditor (recommended), replacing L1e's
  "every push reruns every test".
- **D3 Flakes.** Retry once and report as FLAKY, with a ledger and a nightly that reproduces them (recommended); or
  strict (any failure is red).
- **D4 linux-arm per PR** for corpus_duckdb, pct_duckdb and pct_h2 (recommended: free runners, short queue, the
  architecture bug class).
- **D5 Spend.** GitHub Pro now (recommended); a budget for phase 2's compute spike.
- **D6 Organization** for the repository (merge queue, larger runners later): optional, not needed by this plan.
- **D7 Cloud credentials as GitHub secrets** in a protected environment, for the weekly cloud lanes.

---

## 12. Evidence (`evidence/`)

Timing (32 runs, 2026-12-06 08:47 to 2026-12-07 11:43 UTC): `timing-SUMMARY.md`, `timing-summary_jobs.md`,
`lane_platform_durations.tsv` (p50/p90 per lane and platform), `step_breakdown_p50.tsv`, `run_wall.tsv`, `runs.tsv`,
`lane_phases_and_parallelism_run47784509679_linux.tsv` (analysis vs execution per lane), `test_times_run47784509679_linux.tsv`
(every Linux test target's time).

Failures (271 runs, 2026-11-16 to 2026-12-07): `failures-SUMMARY.md`, `gate_runs_window.tsv`, `red_runs.tsv` (72
red attempts, real or not, and whether the required check was green), `classified_jobs.tsv` (312 failed jobs, each with
its cause and decisive log line), `reruns.tsv` (the 12 manual re-runs).

Not measured: BuildBuddy's per-action timings (no API access), so the LLVM cause of the analysis stall is an inference;
test times on macOS and Windows; the logs of the 3 lost-runner jobs (expired). "Real" means the same target failed on
two or more platforms in one run, or failed again on a re-run.

---

## 13. Round 2: the user's answers (2026-12-07) and what they change

The user, 2026-12-07: "Don't worry about code owners, we can completely remove that is not a real thing"; "Yes retry
once"; "Linux arm yes"; "I do think we need to think about some of the heavy tests running regularly, right now have to
run them manually before commit which makes CI not really full gate"; "I really would like to run everything nightly
including cloud dbs"; "Definitely look at places where back up downloads help flakiness"; "Can I turn my repo into org
or no?"; and on caching: "Why do you think we were not reusing test results? Does that make things crazy unsafe?"

### 13.1 Ruled

- **D3: retry once.** `--flaky_test_attempts=2` on PR and main; a pass on the second try is reported FLAKY (summary +
  ledger); the nightly runs without retries.
- **D4: linux-arm per PR**, for the numerics-sensitive lanes and the heavy targets that are meaningful on arm64.
- **CODEOWNERS goes.** `.github/CODEOWNERS` is deleted with step 1, and AGENTS.md's "Windows-sensitive changes" rule
  with it. The platform leg on a PR is then triggered by a short path list kept IN the workflow (the build's own
  settings: `.bazelrc`, `.bazelversion`, `MODULE.bazel*`, `.github/workflows/**`, `tools/ci/**`) or by the label
  `run-platforms`; everything else gets macOS and Windows from the nightly.
- **Everything nightly, cloud databases included** (13.4).

### 13.2 Why test results were not reused, and whether reusing them is unsafe

The record (docs/REBUILD_PROGRAM_2026_10_06.md, L1e, 2026-10-07): when BuildBuddy was turned on, the user said "start
with running the tests every time and see what that looks like, then make a call", and the alternative was written down
beside it ("cached test results per push ... with the nightly run fresh"). The call was never made. It was a cautious
starting point, not a finding that caching is unsafe.

It is not unsafe; it is how Bazel is meant to run (Google's own presubmit works this way). A cached result is reused
only when every input of the test is byte-identical. The real risks, and what covers each:

| Risk | Covered by |
|---|---|
| A test reads something Bazel does not see (the network, a cloud database, the wall clock, a file outside its inputs) | the network/cloud tests are ALREADY tagged `external` (never cached; 8 targets); Linux's sandbox hides undeclared files; the uncached nightly |
| A flaky test passes once and is not rerun until its inputs change | the nightly reruns everything uncached and without retries; the flaky ledger |
| Someone plants a passing result in the cache | only CI writes to BuildBuddy (desks read only: `noremote_upload_local_results`, already so) |

And the biggest gate already works this way: the corpus's verdict is a build action, so it has been cached since L1e.
What it buys, honestly: a change to the compiler still reruns nearly everything (nearly everything depends on it); the
gain is for every other change, for re-runs (only the failed tests rerun), and for main's run after a merge (same tree,
answered from cache).

### 13.3 Heavy tests: which make CI the full gate

All 64 targets of `//gates:heavy` were read and classified (`evidence/heavy_classification.md`: kind, needs, measured
duration with its source, known state, placement). Proposed:

| Placement | Count | What |
|---|---|---|
| **Every PR (Linux x86)** | 24 | `pct_duckdb_lite`; SQLite channel A and B; channel B on H2 and Postgres; both door-parity corpora; `reference_lane` + its golden; `pure_v1_oracle_test`; `ts_replay_postgres_test`; and a new **servers** job: channel A on MariaDB, MySQL, ClickHouse, Trino, MongoDB, channel B on MySQL, Trino, ClickHouse, `mongodb_plan_test`, `data_source_servers_test`, the three ClickHouse tests |
| **Every PR (arm64)** | about 6 | the subset meaningful on arm64 (DuckDB lite, SQLite, H2/Postgres channel B, Trino, the Postgres replay); MariaDB, MySQL, ClickHouse and MongoDB are pinned x86-only |
| **Nightly** | everything else, the 24 above again uncached, and the cloud lanes | the rest of the suite, as below |
| **Retire?** (the user's word) | 9 | `phase3b_probes` (no asserts), `frame_offset_probe_test` (no asserts), `ts_line_spike_test` (spike evidence, red), the five `pct_bc_date_probe_*` ("measure only"), `update_ratchets_test` (gate 9 already holds its file) |

Cost of the PR set: about +40-50 runner-minutes and 1-2 more jobs a PR (estimate from recorded times); with Linux-only
PRs that is cheap. No heavy target needs Docker; GitHub's Linux runners are not root, so the embedded Postgres runs
(as `pct_postgres` already does per push).

**Before they gate, some must be made green** (red on main at the last heavy attribution, 2026-11-26, no later fix
found): `reference_lane` and its golden, `corpus_warehouse_verdict` (41 unlisted tests), `manifest_world_census`,
`requirements.test`; and two are known broken: `pct_channel_b_mariadb` (row order not deterministic: `ROW_NUMBER() OVER
()` in channel B's batch) and `pct_channel_b_bigquery` (19 unledgered UNION ALL type errors). Each joins its gate when
green; until then the nightly reports it without turning red, by an explicit list that only shrinks (the guard-file
rule: an entry moves only with a dated note).

`//gates:heavy` as one suite is red by construction (the licensed corpora, the probes that need a variable), so it is
split into suites by where they run: `heavy_pr`, `heavy_nightly`, `heavy_cloud`, `heavy_reports`, and a `dispatch`
remainder; "tests in no lane" keeps holding every test somewhere.

### 13.4 Everything nightly, cloud included

- **The cloud credentials, without a key in GitHub.** The cloud lanes read their database secrets from AWS Secrets
  Manager (`tools/cloud-lane-credentials.sh`) with an AWS key the sessions' environment holds. In GitHub the expert
  form is OIDC: an AWS role that trusts only this repository's nightly workflow on main (a protected environment
  `cloud`), allowed `GetSecretValue` on the three secrets and nothing else. No long-lived AWS key is stored in GitHub;
  a fork's PR can never reach it. (The role's trust names the repository's owner and name: set it up AFTER a move to an
  organization, 13.6.)
- **The long ones.** `engine_stress` (about 6 runner-hours) fits the night as 8 parallel jobs (about an hour of wall
  clock); `ts_replay_snowflake` (34 minutes) and `ts_island_snowflake` (past its one-hour timeout) cost Snowflake
  warehouse time every night: the user decides whether nightly or weekly for those two.
- **Two cannot run in public CI as they are:** `iq_corpus_test` and `pg_regress_corpus_test` need licensed corpora.
  They can join the nightly if those inputs are fetched from private storage under the same AWS role.
- **The nightly is several workflows' worth of jobs**: Linux uncached (all lanes, sharded), Linux heavy (sharded),
  arm64, macOS, Windows, cloud, engine_stress, reports. At night the 20-job cap is free, so it fits; it finishes in
  about 1-1.5 hours (estimate), and every red opens or updates one issue.

### 13.5 Backup downloads

What failed in 21 days: Maven Central (20 jobs; fixed 2026-11-19 by the Google mirror in `tools/ci/downloader.cfg`),
archive.mariadb.org (7 jobs; no mirror), the Bazel binary from GitHub (1). Every other download has ONE source today:
github.com (ClickHouse, Trino, rules_graalvm, actionlint, shellcheck, the legend-engine and legend-pure source tarballs,
the LLVM toolchain, Python), cdn.mysql.com, fastdl.mongodb.org, extensions.duckdb.org, registry.npmjs.org, gitlab.com,
the Chromium sysroot, snapshot.debian.org, cdn.playwright.dev.

The plan, in layers (each download is pinned by sha256, so any source serving those bytes is as good as the original):

1. **Hit the cache, not the internet.** The downloads cache (`actions/cache`, keyed by the pins) holds about 3 GB for
   Linux, and about 1 GB each for macOS and Windows, against GitHub's 10 GB per repository; every pin change adds a new
   set, so older ones are evicted and jobs download from scratch. Linux-only PRs make room; the key
   should hash every pin file (today only `tools/postgres/postgres.bzl` among the server pins).
2. **One mirror we own, for everything.** First choice, one flag to try: Bazel's remote downloader
   (`--experimental_remote_downloader`) pointed at BuildBuddy, which would fetch each pinned file once and serve it by
   checksum afterwards (whether BuildBuddy serves this API is not confirmed: the first spike). Fallback: a bucket (the
   AWS account the cloud lanes use) that a nightly job fills with every pinned file, listed as the second source for
   every host in `tools/ci/downloader.cfg`.
3. **A second URL in the pin itself** for the hosts that failed: MariaDB's mirror network or the bucket.
4. **The Bazel binary cached** (no bazelisk download per job), and Bazel's own download retries (already on, 3).

### 13.6 Can the repository move to an organization?

Yes. Make a free organization and transfer the repository into it (Settings, General, Transfer). Do not convert the
personal account itself: that turns the login into the organization.

What moves with it: the code and history, issues, pull requests, stars; git URLs and web links redirect (sessions' and
desks' remotes keep working). What to redo: the Pages site moves to `<org>.github.io/legend-lite` and the old URL does
NOT redirect; the Claude GitHub App must be installed on the organization and the sessions' repository setting changed;
the Actions secret (`BUILDBUDDY_API_KEY`) and the ruleset should be checked after the move and re-added if missing.

What it buys:

| | User account (today) | Free organization | Organization on Team (a few dollars a user a month) |
|---|---|---|---|
| Concurrent jobs | 20 (40 with Pro) | 20 | 60 |
| Merge queue | no | **yes** (public repository) | yes |
| Larger runners (more cores) | no | no | yes, billed per minute |

Note that Pro is a personal plan and does not apply to an organization's repositories. With several sessions landing at
once, the merge queue is the real prize: each PR is tested against main plus the PRs ahead of it, so main stays green
without the "merge up to date with [skip ci]" ritual. Recommendation: move to an organization on Team before step 1
(the workflows, the OIDC role and the Pages URL all name the owner, so moving first avoids doing them twice).

**Keeping the name `neema2` for the organization** (the user, 2026-12-07: "Can I reuse neema2 for org instead and
rename personal?"). Read from docs.github.com (username reference; converting a user into an organization):

- **Rename the personal account, then a new organization called `neema2`, then transfer: risky, probably blocked.**
  "GitHub permanently retires the old owner name and repository name combination (OLD-OWNER/REPOSITORY-NAME) when you
  rename your account", for public repositories "that had more than 100 clones or more than 100 uses of GitHub Actions
  in the week prior". CI alone checks this repository out thousands of times a week, so `neema2/legend-lite` would be
  retired ("has been retired and cannot be reused"). The docs do not say whether the same person, through a new
  organization, may transfer into a retired name, nor when a renamed username becomes free for anyone to take.
- **Convert the account `neema2` itself into an organization: works, in place, irreversibly.** Nothing moves (the
  repository, its URL and the Pages address keep the owner `neema2`). Before: a new personal account to sign in with;
  `neema2` must leave every organization. Lost: signing in as `neema2`, its SSH keys and OAuth tokens (the claude.ai and
  BuildBuddy logins are redone with the new account), its stars; installed GitHub Apps are uninstalled (the Claude App
  is installed again on the organization); commits stop being linked to the account (adding the commit email to the
  new account should link them again: to check); Actions must be re-enabled. "An organization cannot be converted back
  to a user."
- **A new organization with a new name, then transfer: the safest.** The personal account keeps its name, so
  `neema2/legend-lite` redirects to the new home; only the Pages address changes.

### 13.7 Still for the user

- D1 platform red: block merges (recommended) or an issue only.
- D2 test-result caching, given 13.2.
- The PR set of heavy targets (13.3), and the nine retire candidates.
- The two Snowflake TS tests: nightly or weekly (cost).
- The organization, and Team or Free (13.6); or Pro on the personal account.

---

## 14. Round 3: the user's rulings of 2026-12-07 (evening) and the build plan of record

The user, 2026-12-07: "Heavy tests nightly to start"; "Mac and Windows FAILS and blocks"; "Let's try regular CI WITH
test caching and see if it actually helps"; "Nightly run should do cloud dbs I think the repo already has the secrets
set up for that in git hub"; "Write out all the phases/steps". This section supersedes earlier sections where they
differ.

### 14.1 Ruled

- **Heavy tests: nightly only, to start.** A heavy target joins the PR path one at a time once it is green and the
  user says so (13.3's 24 candidates are the list).
- **macOS and Windows: a red nightly BLOCKS.** How (no merge is blocked that could fix it): while the latest nightly
  on main is red on macOS or Windows, every PR also runs that platform's lanes and `gates green` needs them; the PR
  that fixes the platform therefore proves its own fix, and once a nightly is green again PRs go back to Linux only.
  The label `run-platforms` adds them to any PR by hand.
- **Test-result caching ON for PRs and main pushes, as a measured experiment.** `--nocache_test_results` leaves CI's
  rc on the PR path; the nightly stays uncached and without retries. Judged by numbers: PR wall clock and runner
  minutes with and without, over the same kinds of change; kept if it helps, reverted (one line) if not.
- **The nightly runs the cloud databases** (Databricks, Snowflake, BigQuery) from GitHub's secrets. The repository's
  secret names are not readable from a session; the nightly's first run prints whether each expected secret is set
  (`DB_AWS_ACCESS_KEY_ID`, `DB_AWS_SECRET_ACCESS_KEY`, the names the cloud lanes read: tools/cloud-lane-credentials.sh),
  never a value. OIDC (13.4) stays the later hardening.

### 14.2 Measured so far (round 3)

| What | Number |
|---|---|
| Concurrency, the neems2 organization (80-job probe) | 5, 6, 9, 14 across four runs on 2026-12-07 (Enterprise lists 500; a support ticket is open) |
| Cold analysis of //pct:pct_duckdb (desk) | 217 s -> 13 s with --config=no-c |
| pct_duckdb / pct_h2 job on CI, Linux | 7m03 -> 4m05 / 8m24 -> 4m14 |
| core job on CI, Linux | 30m26 -> 31m57 (test-bound: 5,343 s of tests; needs shards) |
| The fail-closed check on CI | red, naming the skipped macos, windows, linux-arm |
| MariaDB through BuildBuddy, archive.mariadb.org blocked, empty caches | fetched, exit 0, 22 s |
| Modelled PR wall clock (evidence/parallelism_model.py) | 8-14 slots: ~12 shards, 12-18 min; ~30 slots: 24 shards, ~7 min; 60-500: ~6.5 min floor |

### 14.3 The phases, in order

Each phase is its own commit(s) on `claude/sleepy-gates-8ksrso`, tried on a scratch branch with a push trigger, and
reported with numbers (PR wall clock p50/p90, the longest job, per-job overhead, peak concurrency, BuildBuddy bytes per
job). Nothing lands on main without the user's word; a PR is opened when the user asks.

**Phase 0 — safety (DONE, proven on CI).** Fail-closed `gates green` + `//tools/guards:ci_policy_test`; nightly 06:41
with a 09:47 backup; the downloads-cache key over every pin; the Bazel binary cached; BuildBuddy's remote downloader
as every download's second source.

**Phase 1 — the fast Linux PR workflow.**
1. `plan` job (no Bazel): reads the committed shard map and the shard count (one setting), and whether the latest
   nightly is red on a platform; emits the job matrix.
2. Linux x86 test shards packed by measured time (a generator writes the map from a run's test.xml; the nightly
   proposes a repack when times drift). Start at 12 shards (14 slots today); raise to 24 when concurrency allows.
3. `--config=no-c` on every shard whose targets build no C; the targets that reach a native image grouped so only their
   shards pay the C toolchain.
4. The product build, without the `--config=bazel10` analysis of `//...` (moved nightly).
5. arm64 shards for corpus_duckdb, pct_duckdb, pct_h2.
6. Test-result caching ON (14.1), measured.
7. shrink-only, and the one fail-closed `gates green` (needs everything the plan emitted).
8. The macOS/Windows block of 14.1.
9. Guard: every test of the PR lanes is in exactly one shard (a committed list held equal to the suite's tests by the
   repository's diff-test idiom), and every shard is in the matrix.
10. Delete `.github/CODEOWNERS`; AGENTS.md's CI and push-to-main sections rewritten to match.

**Phase 1b — the nightly workflow.** 06:41 + backup, on main, uncached, no retries: every lane on Linux x86, arm64,
macOS and Windows; `//gates:heavy` split into suites by where they run (`heavy_nightly`, `heavy_cloud`,
`heavy_reports`, `dispatch`), with an explicit shrink-only list of known-red targets that report without turning red;
the cloud lanes (Databricks, Snowflake, BigQuery: channels A and B) from the repository's secrets; `diagnostics.yml`'s
battery folded in and that file deleted; the `--config=bazel10` analysis; the repack proposal; a red nightly opens or
updates one issue.

**Phase 2 — never re-run by hand.** A bazel wrapper retrying once on exit 36/37/38/39 or a download error;
`--flaky_test_attempts=2` on PRs and main, a second-try pass reported FLAKY in the summary and a ledger artifact; an
auto-rerun workflow that re-runs failed jobs once when every failure matches an infrastructure signature (section 1.3's
list); the Bazel step's timeout well under the job's.

**Phase 3 — the cold start.** Part 1 DONE (`//tools/platforms:hermetic_c`, `--config=no-c`, eleven lanes). Left: the
four lanes that reach a native image (checks, warehouse, datacube, ui) analyse its rule and so resolve the C
toolchain -- consume the image as a prebuilt artifact or move the C requirement behind a transition; find what makes
pct_h2 configure 23k targets with no C; measure BuildBuddy's transfer per job.

**Phase 4 — the long poles.** `shard_count` on the targets over ~3 minutes (stress_suites_h2 516 s,
cypher_parity_postgres 434, verify_flow 418, cypher_parity_native 401, equality_positions_pin 375, cypher_parity 368,
iq_parity 344, the system guardrails 337, parser_parity 311, stress_suites 310); JUnitMain speaks Bazel's sharding.
Then raise the shard count to the concurrency the organization has.

**Phase 5 — heavy tests onto the PR path,** one by one, as each is green and the user rules (13.3's list; the nine
retire candidates by the user's word).

**Phase 6 — hardening.** The cloud credentials through OIDC (13.4) in place of stored keys; the licensed corpora
fetched from private storage; the result-caching experiment's verdict written here.

### 14.3a Ruled later the same evening

The user, 2026-12-07: "Snowflake nightly"; "9 look okay to delete too".
- Both Snowflake time-series replays run in the nightly (`ts_replay_snowflake_test`, about 34 minutes;
  `ts_island_snowflake_test`, past its one-hour timeout until it is split or its timeout raised: on the nightly's
  known-red list until then).
- The nine retire candidates are deleted: `//spec:phase3b_probes`, `//core:frame_offset_probe_test`,
  `//core:ts_line_spike_test`, the five `//pct:pct_bc_date_probe_*`, `//pct:update_ratchets_test`.

### 14.3b Ruled late evening (2026-12-07)

The user: "Yes to both" (the shards' names and the failure summary by lane; the slim LLVM spike); "try your idea of
grouping too as later step please - might be worth extra min to have sane names for developers"; "add a step to test
using our 300$ credit on larger machines for nightly builds too - see how much costs and if can majorly speed up the
whole nightly". Measured: 26 jobs at once (probe run 47931689697, 22:14), up from 20.

Added to the phases:
- **Phase 1c (now): names and failures by lane.** Each shard's job is named by the lanes it holds; each job's summary
  lists its failing tests grouped by lane.
- **Phase 3b (spike): a slim LLVM.** LLVM's release archive unpacks to 11 GB (274 s of every cold C job, measured);
  dzbarsky/static-clang v20.1.1-4's minimal archive is 418 MB unpacked, static (no libxml2). Passes only if both native
  images build and their tests pass on x86 and arm64.
- **Phase 4b (later): lane-shaped shards.** Shards packed within a lane (core-2/4, datacube-1/5), for names developers
  read; worth about a minute of wall clock and 3-5 more jobs.
- **Phase 7: larger runners for the nightly,** on the organization's credit: the nightly's jobs on 8- and 16-core
  runners, cost and wall clock measured against the standard runners. Needs the user to create the runner labels in the
  organization's settings.

### 14.4 Open for the user

- Concurrency: the support ticket (re-measured with the probe branch on request).
- (Ruled in 14.3a: the nine deleted; Snowflake nightly.)

---

## 15. Further ideas, with every resource the organization has (2026-12-07, late)

The user: "think of other possible ideas/tweaks/optimizations we can try/test - really interesting with enterprise we
have more resources like larger file storage - let's think about all available resources". Ranked by expected value
for the effort; each is a spike with a pass/fail before it is built. Facts marked (check) are to be confirmed against
the organization's settings or the vendor's current docs before relying on them.

| # | Idea | Resource | Expected gain | Cost / risk |
|---|---|---|---|---|
| 1 | **Merge queue** on main: a PR is tested once more on top of main just before it merges, in a batch; main is never red from two green PRs that conflict, and [skip ci] merges and revert-on-red go away | organization repositories have merge queues (check: a ruleset setting) | safety; fewer red mains; batches cut runs | the queue's run is one more run per batch |
| 2 | **A bigger Actions cache** for the downloads and the Bazel binary (and possibly the unpacked repositories, ~1.4 GB, and a disk cache of test outputs) | paid accounts can raise the cache's size above 10 GB (check: the organization's cache storage limit and its price) | 30-60 s per job; nothing evicts main's entry | storage cost |
| 3 | **Larger runners for the jobs that are throughput-bound** (the nightly first, as ruled; then the PR's C shards and the warehouse): 8-16 cores run more tests at once in one job | the credit; larger runners (check: labels the organization creates) | the nightly from hours to tens of minutes; fewer, wider PR jobs | per-minute price; measured in phase 7 |
| 4 | **A custom runner image** with the JDK, the jar pools, the slim LLVM and Bazel's install base already on disk: a job starts warm | custom images for GitHub-hosted larger runners (check: availability) | most of the remaining per-job start (checkout aside) | the image must be rebuilt on a pin change |
| 5 | **BuildBuddy remote execution**: tests run on BuildBuddy's workers; one GitHub job fans out to as many as the plan allows, and analysis happens once | BuildBuddy plan (check: remote execution in the plan, its price) | the biggest leap: no per-job start for each shard, no GitHub job limit | embedded servers (Postgres, MariaDB...) must run in the remote sandbox; a design change |
| 6 | **Remote repository contents** (Bazel 9's remote repo contents cache): unpacked external repositories served by BuildBuddy | BuildBuddy cache | the remaining ~1.4 GB unpack per job | experimental flag |
| 7 | **Per-job transfer cut**: `--remote_download_minimal` where a job keeps nothing; trim the downloads cache now LLVM is 50 MB | BuildBuddy | measured first (each job now reports its MB) | a test needing an output locally must still get it |
| 8 | **Lane-shaped shards** (phase 4b, ruled for later) | slots above ~30 | names developers read | about a minute, 3-5 more jobs |
| 9 | **Second-database twins to the nightly** (stress on H2, cypher/iq/ts on Postgres and native) | — | about 1,600 s of test time a PR; the uncached floor from ~12-13 to ~8-9 min | a database-only regression is seen the next morning (the user's ruling) |
| 10 | **Fix the hotspots the profiles find** (sessions A, B, C) | — | at the source, for desks too | per finding |
| 11 | **Required-workflow and ruleset at the organization**: `gates green` required on main by an organization ruleset, the bypass list explicit | Enterprise rulesets | safety (no direct push that skips CI) | the user's word on who may bypass |
| 12 | **Static IPs / private networking** for the cloud lanes, so Databricks, Snowflake and BigQuery can allow-list CI | larger runners with static IPs (check) | the cloud lanes on a locked-down network | price |
| 13 | **A self-hosted fallback** (one beefy machine, or the cloud's spot instances) as a second runner pool when GitHub queues | Enterprise runner groups | resilience against GitHub's capacity | upkeep |

Order proposed: 9 and 10 (cheap, large), 7 and 2 (measure, then cut), 1 and 11 (safety for the landing), 3 (phase 7),
then 4, 5 and 6 as spikes.

---

## 16. Measured, 2026-12-07 (every number from a real run; scratch branch claude/ci-phase1-trial)

| Run | What changed | Wall | Notes |
|---|---|---|---|
| old CI | — | Linux lanes p50 32.7 / p90 48.4 min; whole run 72.9 / 98.4 | 52 jobs, 4 platforms |
| 47906939243 | phase 1, 12 shards, uncached, ~14 slots | 42.8 (red: 2 bugs) | waits up to 23 min |
| 47925988772 | 12 shards, uncached, 20 slots | 17.5 | |
| 47923131153 | 12 shards, cached | 13.6 | |
| 47933439463 | 18 shards, uncached | 13.5 | |
| 47936249241 | 18 shards, cached, slim LLVM | 9.6 | native images rebuilt with it, x86 and arm64 |
| 47941839925 | + download meter, no change | 4.3 | a cached no-change PR |
| 47948562692 | per-pool Actions caches | 5.1 | 89 GB a run; cache evicting |
| 47949496092 | **no Actions cache on test jobs** | **3.4** | 44 GB a run; C shards 2.2 / 3.0 min |

Profiling (sessions A, B, C) and what was done with it:
- DataCube: 2 s probes instead of Playwright's 30 s default on absent elements: verify_flow 398 -> 210 s,
  verify_cubes 244 -> 97 s (here). Done.
- python:engine_test in 4 shards (358 cases one after another, 242 s on CI). Done.
- The parity ledger's GONE check, a set instead of O(cases x ledger): iq_parity 100 -> 85 s (here). Done.
- Waiting on the user: the seed planned per test and the plan round trip carrying it (stress: test runner); the
  implementation table rebuilt per context view (product, PureModelContext); H2's 455 tables per test (a design call);
  the equality measure planning twice; the parity model recompiled per query; the round-trip check on twin lanes;
  memory_mb from measured peaks; the second-database twins to the nightly (the profiles found them 99.9% agreeing).

Concurrency: 5, 6, 9, 14, 20, 26 jobs at once across the evening (the 80-job probe).

## 17. 2026-12-08: the shape that lands (every number from a real run; scratch branches claude/ci-stage-trial, claude/ci-layered-trial)

### 17.1 Ruled by the user
- "We should turn on the shared loading for the h2 corpus too": the stress corpus's H2 lane shares its sessions as
  DuckDB's does (it superseded the ruling of 2026-09-16, fresh per test); `stress_tool --sessions fresh` keeps the
  engine's shape by hand.
- "Why do we need 3 workers?": the stress corpus runs one runner; the in-JVM workers spike was dropped.
- Fixes 1-2 (a suite's data loaded once, as a fixture), 3 (context views share their base's tables), 5 (the equality
  measure plans once), 6 (parity models held), the memory set from measured peaks, the plan round trip kept.
- "I wonder if we should just run the arm tests nightly": Linux ARM joins macOS and Windows -- nightly, on a PR while
  the last nightly is red on it, or by the run-platforms label.
- "I do really like the late shard idea"; "Def should trial knob 1"; "Yes let's trial both"; "Yes revert the warehouse
  split, then start landing" (its 0.2 min was within a run's noise, for two more jobs at the peak).
- "almost every PR touches core, so that's the typical PR": the number that matters is a core change's.

### 17.2 The shape
- **Build stage** (gate.yml `linux-build`, gates-run.yml mode `builds`, tools/ci/builds.json): the product job and ten
  groups -- three native images, the warehouse's judge, PCT's and the corpus's generator actions -- each built once on a
  job of its own. A "generator" is a test corpus run as a build action (java_run/JUnitAction): its verdict, outcomes and
  answers are files that small tests diff against committed goldens; one heavy run, several cheap checks, cached.
- **Early shards** (`linux-early`, needing only the plan): the 492 of 694 tests that read no piece of the stage.
- **Late shards** (`linux`): started with the stage too; each analyses its targets (`bazel test --nobuild`, its exit 1
  after a successful analysis taken as success), then waits for the build jobs its own tests read (`waits_for`, from a
  `bazel query rdeps` per group), and fails if one did not succeed. The warehouse lane is one late job.
- **Packing** (tools/ci/shards.py, repack.sh, run_times.py): by wall time from CI's per-test summary lines (in-JVM time
  read a core test 24% short and a PCT target 2.5 times short); 3.5 JVM tests at once, 2.5 browser tests; a `cpu:N` test
  counts N times; a `shard_count` target's time is its slowest shard's; a late test goes where its shard ends soonest, a
  shard starting when the slowest job it waits for is ready (builds.json `ready_s`).
- **Long tests**: ts_island in 3 shards, its Postgres twin 2, the system guards 2, verify_charts 2 (its chained checks
  on shard 0, its example pages on the others); cpu:4 on the equality pin (it runs four workers), cpu:2 on the four
  whose time swung 2-3 times between runs of one commit (parser_parity, round_trip_proof, both Cypher parity tests).
- The warehouse's `bazel run //warehouse:serve` check runs on PRs (the PR path exited before it: only the nightly ran it).
- Each Linux job writes its runner's CPU to its summary: x86 jobs ran on AMD EPYC 7763 and Intel Xeon Platinum 8573C in
  one run.

### 17.3 Measured
| Run | Shape | A core change? | Wall |
|---|---|---|---|
| main, 2026-12-07 | the lanes | varies | Linux 22-28 min (the core lane); 46-62 with macOS and Windows |
| 47960288113 | 18 shards, test results not reused | no | 13.7 |
| 47974625584 | + build stage, first cut | yes | 27.3 (the PCT generators on one job; 296 browser tests read as 0 s) |
| 47978610275 | + the stage split, generators spread | yes | 17.1 |
| 47989246155 | + cheap fixes, repacked | yes | 15.1 |
| 47991200909 | cached test results, nothing heavy changed (rerun) | no | 6.1 |
| 47995235404 | test results reused, the stage then every shard | yes | 14.2 |
| 47997140713 | early and late shards | yes | 12.3 |
| 48063178410 | late shards analyse during the stage, wait in-job; arm nightly; the judge apart | yes | 10.1 |
| 48065125893 | the same, a PUBLIC core API change | yes | 10.2 (one more jar compiled) |
| 48069006298 | each late shard waits for its own jobs | yes | **9.7** |
| 48073149388 | the warehouse's tests in late shards, verify_charts in 2 | yes | 9.5 (reverted: noise, 37 jobs) |

The stress corpus (local, every verdict and reason the same): H2 639 s -> 27 s, DuckDB 399 s -> 37 s.
Peak concurrency of a core PR: 35 jobs; the 80-job probe measured 50 at once (2026-12-08).

### 17.3a The landing audits' fixes (2026-12-08)
Two independent audits, one of the code and one of the workflows. Fixed:
- **The plan job and the pages read the nightly** (MUST-FIX): a skipped backup run read as green, and an API error let
  every platform off. The plan job reads up to 10 completed nightlies, skips the runs that ran nothing, and on an error
  every platform joins (fail closed); pages.yml publishes only after a run whose jobs ran.
- **The late shards' wait** (tools/ci/stage_wait.py, //tools/ci:stage_wait_test): go, wait or fail, closed. One read a
  poll every 30 s, a second page past 100 jobs, API errors retried and 10 in a row a failure ("could not be read"). A
  shard fails when its job failed, when the stage's matrix failed, when a job it waits for is missing once the matrix
  has ended (a renamed key used to hang the shard for 60 minutes), and when no job of the stage shows in 10 minutes.
  //tools/ci:shards_test holds every `waits_for` to a job the stage has.
- **auto-rerun.yml**: a job's log is written to a file and then read (grep -q on gh's pipe ended it early, and pipefail
  read the SIGPIPE as a failure, so a real infrastructure failure was left for a person); a download's signature only on
  Bazel's `ERROR:` line; a late shard that failed because the build stage did is a consequence, like the aggregators,
  and "the build stage could not be read" is infrastructure. So a build-stage job lost to the infrastructure is re-run
  (once), with the late shards that failed after it: until then the shards' own failures left the run red. A message the workflow raises is matched on its
  `##[error]` line, since the log prints the step's script too.
- **run_times.py** reads the early shards too (`linux-early /`), and the FLAKY and "FAILED in N out of M" lines.
- **The placement**: tools/ci/stage.bzl is the stage's pieces as Bazel reads them (held equal to builds.json); one
  genquery per build job lists the lane tests that read its pieces, and shards_test fails when one sits in an early
  shard or in a late shard that does not wait for that job.
- The code audit's two SHOULD-FIXes (a fixture's statements counted as seeding; the runner's javadocs). Its nit, a
  failing close replacing a failed seeding's error, is left as it was: keeping both needs a broad catch or a mutable
  field, and both of those guards are shrink-only.

Known and not fixed:
- **Runner starvation.** A late shard holds a runner while it analyses and waits (about 4 minutes on a core change).
  One core PR fits (35 jobs at its peak, 50 slots measured); a second at the same moment queues about 20 jobs, and a
  queued build-stage job delays every late shard waiting for it. It frees itself: the early shards wait on nothing and
  end in minutes, so the queued jobs start. It could stall only if every running slot were a late shard waiting for a
  queued build job, about five core PRs at once (10 late jobs each), and then the wait step's 60 minutes end it.

### 17.4 Left, beyond simple knobs
The floor is the pieces a late shard needs (ready at 3.9-4.6 min), its longest test (the system guards 3.5-4.5 min,
whose time is loading every class; browser walkthroughs 2.5-3), and about 30 s of download. Further: faster specific
tests from the inside (the guards' class loading, verify_cubes/verify_flow, the node:test files), larger runners for the
stage and the late shards, remote execution, GraalVM layered images (the engine library is a superset of the compiler
library and compiles it again).
