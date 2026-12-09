# The nightly, end to end: a design (2026-12-08)

A design for the user to rule on. Nothing here is built yet. It builds on the CI clean sheet (`PLAN.md`, §13, §14 and
§17) and on the nightly that landed with PR #166 (`nightly.yml`, merged as f671c5f2). The user's request:
"design the full end to end nightly build ... at least the Mac/windows and heavy lanes how we all want them to work ...
and then later optimize/fix all the design/jobs".

Every number is from a real run unless it is marked **est.** The main sources are run 48097695554 (PR #166 on every
platform), the per-lane p50/p90 in `evidence/lane_platform_durations.tsv` (the old lanes shape, 22-27 runs a lane),
`evidence/heavy_classification.md` (the heavy targets' durations and where each figure came from), and the gate.yml
runs since 2026-11-24, grouped by the hour they started. No CI was run for this design.

---

## 0. The answer on one screen

1. **One shape for every platform.** macOS, Windows and Linux ARM use the shape Linux x86's PR path already uses: a
   build stage, early shards that need nothing from it, and late shards. At night a late shard waits for the stage with
   a plain `needs:`, not by waiting inside its job, so a waiting shard never holds a runner (§3.2). The first map is
   the one Linux x86 uses (`shards.json`). The per-lane times are already close across platforms: core takes 28-29 min
   on all three. Each platform gets a map of its own once the first night has measured it.
2. **The heavy groups go from 7 jobs to 11.** Each job is held to about 25 minutes or less, except two long tests that
   are named. They start once the Linux x86 build stage is done, so they download what it built instead of building it
   again. The Snowflake island test, which is known red because it runs past its timeout, stops running every night
   (decision N3): each run spends an hour of Snowflake warehouse time on a result that is known to be red.
3. **A red night gates PRs by what failed, not by the whole platform.** The nightly uploads the list of targets that
   failed on each platform. While that platform's last night is red, a PR runs one more job holding just those targets
   (with the build pieces they need). The PR that fixes them proves the fix, and nobody else pays 38 minutes of macOS.
   If the night failed to build, so no targets are named, the whole platform joins, as it does today (decision N1).
4. **The nightly reports.** One job writes a table of every platform and group, uploads the failed-targets lists, and
   opens one GitHub issue when the night is red (or updates it, or closes it when the night is green again). This was
   in phase 1b of the plan and was never built.
5. **The night's budget is about 45 runner slots out of about 60.** 06:00-08:00 UTC is the quietest time for PRs
   (4 gate runs an hour, the fewest of any hour, measured over 14 days), so 06:41 stays. Each platform's matrix gets a
   `max-parallel`, which leaves about 15 slots free for PRs.
6. **Expected:** about 160 jobs and about 1,300 runner-minutes a night (**est.**). The platforms finish in 12-25
   minutes. The whole night is done in about 50-60 minutes, set by the longest heavy job (ts_replay_snowflake, 34
   minutes) plus the stage it waits for. Standard runners on this public repository cost nothing. Only the cloud
   databases and any larger runner cost money.
7. **First, before 06:41 tomorrow:** land the Windows fix (§6, decision N0). Without it the first night is red on
   Windows, and every PR then runs Windows for 37 minutes.

---

## 1. Where things stand (measured)

### 1.1 The nightly as it landed

`nightly.yml` runs `gates-run.yml` five times:
- in **lanes** mode on `linux` (x86), `linux-arm`, `macos` and `windows`: 16 lane jobs and a setup job each;
- in **suites** mode for the seven heavy groups on Linux x86.

That is about 75 jobs, all queued at 06:41. Then `nightly green` fails closed. It has never run; its first run is
06:41 UTC on 2026-12-09.

What that shape costs, from the PR #166 run (every platform, every lane) and the old lanes-shape history:

| Platform | Jobs | Longest job | Wall | Runner-min | Source |
|---|---|---|---|---|---|
| Linux x86, lanes shape | 17 | core, 28 p50 / 34 p90 | ~30 | ~165 | lane_platform_durations.tsv (uncached, old shape) |
| Linux x86, PR shape (stage + shards) | 37 | late shard ~10.5 | 10.8 (11.3 fully cold) | 202 | run 48097695554; orchestrator's cold run |
| Linux ARM, lanes shape | 17 | core (**est.** ~30) | **est.** ~30 | **est.** ~165 | as x86's lanes; the 4-lane PR set took 8.5 |
| macOS (macos-15, 3 vCPU / 7 GB, 1 test JVM at a time) | 17 | core 38.0; product 34.0; warehouse 33.6 | 38.4 | 244 | run 48097695554 |
| Windows (windows-2022) | 17 | core 36.9; checks 30 (timeout) | 37.5 | 180 | run 48097695554 |
| Heavy, 7 groups | 7 | **est.** 60-70 (snowflake: ts_island alone runs past 3,600 s) | **est.** 65+ | **est.** 250 | heavy_classification.md |

What the macOS and Windows logs show (per-test lines from `--test_summary=short`; every test ran fresh):

| Lane | macOS: test time / job elapsed | Windows: test time / job elapsed | Longest test |
|---|---|---|---|
| core | 30.7 min / 37.4 | 83.8 min (4 at once) / 36.4 | equality_positions_pin 149 s (mac); core_tests_integration 402 s (win) |
| checks | 15.6 / 24.3 | 48.0 / 29.5 | the system guardrails: 219 s (mac), 600 s (win) |
| datacube | 23.0 / 26.9 | 24.6 / 14.9 | timeseries_queries_test 179 s |
| product | build 32.8 min (critical path 30.5) | build 6.7 | the native images and TeaVM on 3 vCPU |
| warehouse | images 26.2 + tests 6.6 | 10.1 + 3.1 | |

So:
- **macOS is test-serial and build-bound.** Its 7 GB runs one test JVM at a time (`--config=ci-small`), yet its fast
  cores make a lane take about as long as Linux's lane does with 4 at once. Its product job and warehouse job spend
  26-33 minutes building native images on 3 vCPU.
- **Windows is like Linux, test for test**, and its product is cheap (no native-image work in the product job's
  critical path). Its red is one guard's timeout (§6).
- **Every platform's long pole is the same lane, core (about 30 minutes).** Splitting it is what makes the nightly fast,
  exactly as on Linux x86.

### 1.2 Concurrency and the clock

- About 60 jobs ran at once (PR #166's run: 35 Linux x86, 16 macOS, 4 ARM, Windows). After that, Windows jobs queued for
  up to 3.8 minutes. macOS ran 16 at once with no separate small cap.
- When PRs run (gate.yml runs since 2026-11-24, by the UTC hour they started): 06:00 and 07:00 had **4 each**, the
  fewest of any hour. 01:00 had 22, 15:00 and 20:00 had 15 each, and most other hours 7-13. So 06:41 is the right time:
  a PR started then finds the slots the nightly left free.
- The repository is **public**, so standard runners cost nothing. The night's limits are slots, the Snowflake,
  Databricks and BigQuery bills, and the $300 credit, which only pays for larger runners.

### 1.3 Gaps found reading the code

1. **The nightly does not re-run the corpus and PCT generators.** `--config=nightly` is `--nocache_test_results`. It
   does not reach BUILD actions, and the corpus's and PCT's verdicts are build actions (`java_run`: mnemonics
   `Generate` ×23, `EngineLaneTable`, `EdgeContractB`, `LiteBatteries`, ...). When their inputs have not changed, the
   nightly takes them from BuildBuddy like any PR does. If these actions are hermetic that is correct, but a
   nondeterministic generator is never caught (§4.3, trial T5).
2. **The Snowflake job can time out its step and then be re-run automatically.** `ts_island_snowflake_test` runs
   past its 3,600 s timeout and `ts_replay_snowflake_test` takes about 34 min, both in one job whose Bazel step is cut at
   70 minutes. A step cut by its timeout matches auto-rerun.yml's infrastructure signature ("has timed out"), so the job
   runs again: a second hour of Snowflake time for a test already known to be red.
3. **Shards on macOS and Windows have three traps** that the lanes shape avoids:
   - A shard whose every test is tagged `ci-linux-only` (the browser shards: shard-13 and shard-16 are one DataCube
     target each) runs no test there. `bazel test` then exits 4 ("no test targets"), which turns the shard red.
   - Windows' Eastern-time step fires on the lane keys `warehouse`, `datacube` and `ui`. A shard's key is `shard-NN`,
     so the zone would silently stop being exercised.
   - `gates green` accepts only `macos`, `windows` and `linux-arm` as intended skips. New job names (`macos-build`,
     `macos-early`) must be added to that list and to `ci_policy_test`.
4. **Nothing reports a red night** except the run's own page. Phase 1b's "a red nightly opens or updates one issue"
   was never built.
5. **pages.yml publishes after a nightly only when the WHOLE night is green.** A red Windows night therefore keeps a
   [skip ci] merge off the playground, even though the site is built on Linux alone.

---

## 2. The job graph

### 2.1 Per platform (Linux x86, Linux ARM, Windows, macOS)

```
when ──┬─> <p>-build   (mode builds: product, 3 native images, judge_warehouse, 6 generator groups = 11 jobs)
       │       │
       │       └──needs──> <p>        (mode shards, stage late: the shards that read a stage piece, and the warehouse lane)
       └─> <p>-early   (mode shards, stage early: product_checks + the shards that read no stage piece)
```

- **Linux x86** is the PR shape, run fresh: `shards.json` as it is. The in-job wait is replaced by `needs` at night
  (§3.2). That costs 1-3 minutes of analysis, and nobody is waiting for the result at 06:41.
- **Linux ARM, Windows and macOS** use the same three calls with `runs-on` and `platform` set. The first night's map
  is `shards.json` itself. After the first night, `shards.py` packs a map per platform from that platform's own times:
  `shards-<platform>.json`, with its own shard count and test parallelism (1 for macOS, from `ci-small`). The same
  `shards_test` holds every lane test in exactly one job of every map.
- **The stage per platform.** The native images build on macOS (warehouse 26 min for three; the product's critical
  path 30.5 min) and on Windows. Splitting them across jobs is what removes the 34-minute macOS product job. The
  genquery `waits_for` lists are the same on every platform (the targets are the same), so `builds.json` and
  `stage.bzl` need no copy.
- **Per-platform fixes** (§1.3 item 3): a non-Linux shard treats Bazel's exit 4 under the `ci-linux-only` filter as
  "nothing runs here" (or `setup` drops such shards; I recommend dropping them, because a job that only analyses
  wastes a slot); every Windows shard runs in Eastern time (trial T2 shows whether any other test minds); the product
  job's `--config=bazel10` analysis of `//...` runs once a night on every platform as part of `product_checks`, off
  the critical path.

Expected per platform at night, before platform maps (**est.**, built from the measured lane times):

| Platform | Jobs (build + early + late) | Wall | Runner-min | Reasoning |
|---|---|---|---|---|
| Linux x86 | 11 + 13 + 13 = 37 | 11-12 | ~210 | measured: 11.3 fully cold, 10.8 on a core change |
| Linux ARM | 37 | 12-14 | ~220 | the same runner size; the ARM PR lanes ran at 0.9-1.0× x86 |
| Windows | 37 | 14-16 | ~260 | tests like Linux; product 8.5 vs 3.9; more per-job start (checkout, Git Bash) |
| macOS | 37 | 20-25 | ~330 | images about 8-10 min each on 3 vCPU; a late shard about 1.2× Linux's (one JVM at a time, faster cores) |

With platform maps (step B6), Windows, ARM and macOS move to about 12-16 fatter shards each. Each job starts with
about 3-4 minutes of checkout, Bazel start and download, so 37 jobs carry about 2 runner-hours of start-up a platform.
At night slots are the limit, not wall time, so fewer, longer jobs (each about 15-20 min) are better there. Linux x86
keeps the PR map, because the night is also the check of what PRs answer from cache.

### 2.2 The heavy groups (Linux x86)

Today there are seven jobs, each `bazel test --keep_going //gates:<suite>`. Proposed: eleven jobs, each `needs:
linux-build` (it downloads the native server, the generators and the judge that the stage built), each with a step
timeout above its measured length, and each about 25 minutes or less except the two named.

| Job (suite) | Members | Measured / **est.** test time | Est. wall |
|---|---|---|---|
| heavy_servers_a | Trino ch A + ch B (4 GB JVM + 2 GB child each, so 2 at a time), data_source_servers_test, mongodb_plan, pct_mongodb | 260+220+?+?+137 s | ~20 |
| heavy_servers_b | MariaDB, MySQL, ClickHouse ch A + ch B, the three ClickHouse tests | 3×140 + 3×42 + 28+21+? s | ~15 |
| heavy_pct | as today (duckdb_lite, sqlite, ch B h2/postgres/sqlite, ch B twice, ts_replay_postgres) | ~12 min | ~12 |
| heavy_corpora_a | the two door-parity corpora, pure_v1_oracle, batteries_oracle, requirements | 430+237+16+? s | ~15 |
| heavy_corpora_b | reference_lane + its golden (an 8 GB java_run), corpus_warehouse_verdict (the native server and a corpus pass, ~609 s), manifest census, parser diagnostics | ~609 s + ? | ~20 |
| heavy_reports | 3 DataCube measures, tour, the two seam benchmarks | 314 s + ? | ~20 |
| heavy_scale (**named long**) | ts_scale_measure, ts_scale_measure_postgres (`enormous`, 10M rows) | ? (up to 2×3,600 s) | ≤60 |
| heavy_cloud_databricks | ch A + ch B | 4m45-5m31 + 3m26-4m06 | ~12 |
| heavy_cloud_snowflake | ch A, ch B, ts_documents | 264-309 + 128-350 s + ? | ~15 |
| heavy_cloud_snowflake_replay (**named long**) | ts_replay_snowflake_test | 2,017 s | ~40 |
| heavy_cloud_bigquery | ch A + ch B | 378 + 151 s | ~12 |

Each split needs a new `test_suite`. `//tools/ci:heavy_groups_test` already holds the groups to exactly
`//gates:heavy`'s members, so a split cannot drop a target. Where a member's time is "?", the first night measures it
(trial T1), and the split is fixed from those numbers before it lands. ts_island_snowflake goes to `heavy_dispatch`
until it is split or its timeout is raised (decision N3).

Heavy wall: the Linux x86 stage (~5 min) + the longest job (the Snowflake replay, ~40) ≈ **45 min**, or
heavy_scale's length if that is longer (T1 measures it).

### 2.3 The nightly's own jobs

```
when ─> linux-build ─> linux ─┐
      ├> linux-early ─────────┤
      ├> arm-build ─> arm ────┤
      ├> arm-early ───────────┤
      ├> windows-build ─> ... ┤
      ├> macos-build ─> ...   ┼─> report ─> nightly green
      └> (linux-build) ─> heavy_* (11) ┘
```

- **report** (new; `if: always()`) reads every job's result and each job's `failed-targets` artifact, and writes:
  - a table in the run's summary, one row per platform and group (jobs, red, known red, failed targets);
  - an artifact `night-verdict.json` that gate.yml's plan job reads (§4.1);
  - one GitHub issue titled "nightly red", which it opens, updates with a comment each night it stays red, and closes
    on a green night.
  It needs `issues: write` on this job alone.
- **nightly green** stays the fail-closed aggregator. It now also needs `report`.
- Each test job writes `failed-targets-<platform>.txt` from `nightly_verdict.py`: the unlisted failures, one target a
  line. If a job failed with no target named (a build or analysis error), the line is `BUILD`.

---

## 3. Concurrency budget and schedule

### 3.1 The budget

The ceiling is about 60 jobs, measured. The night's share is **45**, leaving about **15 for PRs**: one Linux x86 PR
peaks at 35, but at 06:00-08:00 the measured rate is 4 runs an hour, and early shards end within minutes. A matrix's
`max-parallel` is the knob, passed to `gates-run.yml` as a new input:

| Platform | max-parallel | Jobs | Wall at that cap (**est.**) |
|---|---|---|---|
| Linux x86 | 14 | 37 | ~16 (210 runner-min / 14, about 15, and the stage's critical path is ~5) |
| heavy | 6 | 11 | ~45 (the long jobs start first) |
| Linux ARM | 8 | 37 → ~14 with its own map | ~25 |
| Windows | 8 | → ~14 | ~30 |
| macOS | 9 | → ~14 | ~35 |

The sum is 45. The whole night is about **50-60 minutes**, set by the heavy long jobs. The platforms are done in
25-35. Without caps the night would take about 75 slots for 10-20 minutes, any PR started then would queue, and the
in-job waits would risk the starvation described in PLAN 17.3a. The `needs`-based late shards (below) remove that
risk at night whatever the caps are.

**Simpler alternative, if the user prefers fewer knobs:** no caps, and let GitHub queue the jobs. It works, because
late shards that wait with `needs` hold no slot. But a PR opened between 06:41 and about 07:10 waits behind the night.

### 3.2 Why late shards use `needs` at night

The PR path's late shard analyses its targets while the stage builds, then waits in its job (17.2), holding a runner
the whole time. With the night's 160 jobs queued at once, a late shard can take a slot while the build job it waits
for is still queued. That is the starvation PLAN 17.3a describes, which there needs about five core PRs at once to
happen. A `needs:` holds no runner, and costs the 1-3 minutes of analysis nobody is waiting for at night.
gates-run.yml already supports this: `wait-for` empty, `needs` in the caller.

For the same reason, the **red-night PR jobs** (§4.1) also use `needs`, never the in-job wait. They are added to a
PR that already peaks at 35 Linux jobs.

### 3.3 Schedule

- 06:41 UTC, with 09:47 as the backup, as it landed. The backup's `when` job, the plan job's skip of a run that ran
  nothing, and pages' `ran` check all stay.
- One addition: **if the 06:41 run is cancelled or never started any job past `when`**, the backup runs. Today the
  backup skips whenever any 06:41 run exists today, even one GitHub left queued and then cancelled. The `when` job
  should count only runs that got past `when`, using the same jobs read the plan job already does.
- Weekly (Sunday 05:41, **est.** about 6 runner-hours, the user's word needed): `engine_stress` (8 shards) and
  ts_island_snowflake once it is split. Today both are dispatch-only.

---

## 4. Failure handling, and how a red night gates PRs

### 4.1 A red night, by family

| Night red on | What happens on PRs until a green night | Why |
|---|---|---|
| macOS / Windows / Linux ARM, **tests** | the plan job reads `night-verdict.json`; the PR gets one job per red platform, `bazel test <the failed targets>` (with that platform's needed stage pieces built in the same job, or a small stage of the pieces those targets read); `gates green` needs it | the fix PR proves its own fix; every other PR pays one job, not 37 |
| macOS / Windows / Linux ARM, **build** (`BUILD` in the list) | the whole platform joins, as today | no target list to narrow to |
| Linux x86 (fresh) | an issue. The PR also gets one job running the failed targets **with `--nocache_test_results`** | a test that fails fresh but passes from cache would otherwise keep passing on every PR |
| heavy (not cloud) | an issue. The PR also gets one job of the failed heavy targets | the same rule, so heavy red cannot stay red unseen; it is cheap because it is narrowed to the failures |
| heavy cloud | an issue only | each PR run would spend cloud money, and vendor outages are not the code's |
| known red (`nightly_known_red.txt`) | reported, not red; a listed target that passes is named, so the list shrinks | as built |

This replaces today's rule: "any `macos*` job red → the whole platform on every PR". `run-platforms` still adds every
platform in full. If the verdict cannot be read, every platform still joins in full (fail closed, as built).

### 4.2 Re-runs

- **auto-rerun.yml** re-runs once, on the first attempt only, when every failure matches an infrastructure signature.
  It needs two changes for the nightly:
  - (a) the `report` job's failure, like `nightly green`'s, is a consequence, not a failure of its own;
  - (b) a heavy **cloud** job whose step hit its timeout is not infrastructure. It should get a step timeout above its
    measured length, and if it still times out, that is a finding. With item 1.3.2 fixed (the split), this does not
    happen in a normal night.
- **No retries at night** (D3, ruled). Every flake makes a red night. Under §4.1 that costs PRs one narrow job until
  the next green night, which is the price the ruling accepts. The flaky ledger (`flaky-report.sh`) runs at night too
  and lists targets that are red at night but FLAKY on PRs.
- A night that auto-rerun re-ran to green counts as green (the plan job reads the latest attempt, as it does today).

### 4.3 The generators at night (§1.3.1)

Proposed: the nightly re-runs the corpus and PCT generator actions instead of taking them from cache. Use
`--modify_execution_info=<mnemonic regex>=+no-remote-cache` under `--config=nightly`, with the mnemonics listed in
one place and held by a guard to every `java_run` in a lane. Cost: the generators' build time, which is already the
stage's (about 3-6 minutes a job, measured). It also writes nothing back to the PR cache, so it cannot change what PRs
answer. Trial T5 measures both the cost and whether two fresh runs agree byte for byte.

### 4.4 pages.yml

pages.yml publishes after a nightly whose **Linux x86 jobs** are green, not the whole run: the site is
`//site:dist`, built and tested on Linux. A red Windows night then no longer keeps the playground stale (§1.3.5).

---

## 5. Trials: what each measures

No trial runs before the orchestrator says the timing matrix is done (about 21:30 UTC 2026-12-08). Each trial runs on
a scratch branch by `workflow_dispatch` of `nightly.yml`. A trial of a platform that needs only one part of the
nightly runs with its `platforms` input (new; step B1).

| # | Trial | Measures | Pass |
|---|---|---|---|
| T1 | **The first real night** (06:41 2026-12-09, the lanes shape as it landed) | per-test times on every platform (`run_times.py` given each platform's job prefix); every heavy group's length and peak memory; the "?" rows of §2.2; whether each cloud secret is set; peak concurrency; whether a PR started during it queued | the numbers are recorded in §7; the red list is known |
| T2 | Windows on stage + shards (`shards.json`) | wall, runner-min, the exit-4 shards, Eastern time on every shard | every lane test runs or is filtered by its tag; no new red |
| T3 | macOS on stage + shards | the same, and whether the native images fit 7 GB one per job | wall ≤ 25 |
| T4 | ARM on stage + shards | the same | wall ≤ 15 |
| T5 | generators fresh (§4.3) | the added minutes; two fresh runs byte-equal | ≤ +5 runner-min a generator job; equal |
| T6 | the heavy split, `needs: linux-build` | each job's wall; nothing built twice (BuildBuddy hit rate) | every job ≤ its §2.2 bound |
| T7 | the budget: the whole night with the caps, and a PR pushed at +5 min | the night's wall; the PR's wall against the 10.8-min baseline | the night ≤ 60; the PR ≤ 13 |
| T8 | a red night (a planted failure on macOS on a scratch branch's nightly) and a PR after it | the narrow job; `gates green`; the issue opened and then closed | the PR runs exactly the planted target; the fix PR goes green |
| T9 | platform maps (`shards.py --platform`) | the platforms' walls and jobs with about 14 shards each | the job counts fall about 60%; wall within §3.1 |

---

## 6. The Windows red: `//tools/guards:workflows_test`

It runs actionlint plus shellcheck over every workflow's `run:` scripts. It is declared `small` (60 s). It took 0.4 s
on Linux, passed on macOS, and timed out on Windows 4 times out of 4. Main's workflows grew from 18 scripts and 176
lines to 32 scripts and 472 lines with the clean sheet.

**Recommendation: the orchestrator's held fix as it stands.** Tag it `ci-linux-only` and declare it `medium`. The
workflow text is the same on every platform, so a run on Linux judges it fully. `ci-linux-only` is gates/BUILD.bazel's
existing tag for exactly this ("Linux only in CI as a matter of cost; a desk runs it anywhere"), and `medium` is for a
Windows desk. It should land **before 06:41 2026-12-09**, otherwise the first night is red on Windows and every PR then
runs Windows (37 min) until the next green night. That is decision N0.

---

## 7. The build plan, in order

Each step is its own commit on a scratch branch, tried with its trial, and reported with numbers. Nothing lands on
main without the user's word.

| Step | What | Trial | Depends on |
|---|---|---|---|
| B0 | the workflows_test fix (§6) | — (the first night) | N0 |
| B1 | harvest the first night: `run_times.py --prefix <platform>`, the heavy groups' times, recorded here; a `platforms` input on nightly.yml for one-platform trials | T1 | the night |
| B2 | the `report` job, `failed-targets` artifacts, `night-verdict.json`, the issue | T8 (the report half) | — |
| B3 | the heavy split (§2.2), `needs: linux-build`, the step timeouts, ts_island per N3, auto-rerun's two changes | T6 | B1's numbers |
| B4 | platforms on stage + shards with `needs` (§2.1); exit-4 / dropped shards; Eastern time on Windows shards; `gates green` and `ci_policy_test` for the new job names | T2, T3, T4 | B1 |
| B5 | the red-night PR rule (§4.1) in gate.yml's plan job; the narrow jobs | T8 | B2, N1 |
| B6 | per-platform maps (`shards.py --platform --shards N --parallel P`); shards_test over every map; the nightly proposes a repack when a platform's times drift by more than 20% | T9 | B4 |
| B7 | the concurrency caps (`max-parallel` input), the backup's "started" check | T7 | B4 |
| B8 | the generators fresh at night (§4.3) | T5 | N4 |
| B9 | pages after a Linux-green night (§4.4) | — | — |
| B10 | weekly: engine_stress, ts_island once split | — | N3, N5 |

B2 and B9 are independent of everything else and can go first. B3 and B4 use the first night's numbers.

---

## 8. Decisions for the user (each with my recommendation)

- **N0. The Windows guard:** tag `workflows_test` `ci-linux-only`, declare it `medium`, and land it before 06:41
  tomorrow. **Recommend yes.**
- **N1. How a red macOS, Windows or ARM night gates PRs:** (a) the failed targets only, in one narrow job, with the
  whole platform when the build failed; or (b) the whole platform, as built today. **Recommend (a):** the same safety
  (the fixing PR proves its fix, and no PR merges past a red target) at about 1/37th of the cost.
- **N2. Heavy (non-cloud) and Linux x86 reds:** run their failed targets on PRs too (x86 fresh, without the cache), or
  report them in the issue only. **Recommend running them:** it makes "the nightly is part of the gate" true for
  every family but the cloud.
- **N3. ts_island_snowflake_test:** it is known red because it runs past its timeout, and each night spends about an
  hour of Snowflake time to confirm that. Options: dispatch-only until it is split, weekly, or nightly as ruled.
  **Recommend dispatch-only until split**, then nightly.
- **N4. The generators fresh at night (§4.3):** **recommend yes, after T5 shows the cost.**
- **N5. A weekly run** for engine_stress (about 6 runner-hours) and the other heavy_dispatch members that can run
  without a person. **Recommend yes, Sunday 05:41 UTC.**
- **N6. The concurrency caps (§3.1)** versus letting GitHub queue the jobs. **Recommend the caps** (night 45, PRs 15).
- **N7. Larger runners for the nightly (phase 7):** no longer needed for speed once the platforms are sharded. macOS
  larger runners cost about 10× a standard minute (check the price list). **Recommend: try only the macOS build stage
  on a larger runner once, after T3,** and only if macOS still sets the night's length.

---

## 9. Ruled, and built the same evening (2026-12-08)

The user, asked N0-N3 in this session:
- N0: "Let's try to actually get the nightly CI the way we want it before the next run!" So the redesign itself, not
  only the Windows fix, is built before 06:41 UTC 2026-12-09.
- N1: "Only the failed targets (Recommended)".
- N2: "Yes, failed targets on PRs (Recommended)".
- N3: "Let's fix it as part of our nightly redesign". ts_island_snowflake_test now runs as six `enormous` shards. Each
  shard is a JVM with its own Snowflake workspaces, so they run at the same time, and the warehouse runs for about one
  shard's length rather than the sum of six. It stays on the known-red list until a night passes it.

Built on `claude/nightly-design`. Steps B0-B5, B7 and B9 of §7, and N3:

| Piece | Where |
|---|---|
| The Windows guard (N0, §6) | `tools/guards/BUILD.bazel`: workflows_test `medium`, tagged `ci-linux-only` |
| Every platform as a build stage, early shards, and late shards that wait by `needs` (§2.1) | nightly.yml: `<p>-build`, `<p>-early`, `<p>`, for linux, linux-arm, macos, windows |
| The shard traps (§1.3.3) | gates-run.yml: Bazel's exit 4 under the Linux-only filter is "nothing runs here"; each shard gets a `tz` flag (it holds a datacube, ui or warehouse test), which sets Windows' Eastern time on that shard; the stage builds with the build flags (the test flags carry `--build_tests_only`, under which `bazel build` of an image or a generator builds nothing on macOS and Windows) |
| The caps (§3.1) | `max-parallel` input; each stage starts at most 42 jobs at once, and the late jobs 47 |
| The heavy split (§2.2) | gates/BUILD.bazel: 11 groups (`heavy_servers_a/b`, `heavy_corpora_a/b`, `heavy_scale`, `heavy_cloud_snowflake_replay`, ...), held by heavy_groups_test; the `heavy` and `heavy-cloud` callers need `linux-build` |
| ts_island (N3) | core/BUILD.bazel: `shard_count = 6`, `size = "enormous"` |
| The report and the verdict (§2.3) | nightly.yml `report`; tools/ci/night_report.py; nightly_verdict.py writes `$FAILED_OUT`; gates-run.yml uploads `failed=<platform>=<key>`; one issue, `nightly: red` |
| The red-night PR rule (§4.1, N1, N2) | gate.yml's plan job; tools/ci/night_plan.py; the jobs `macos-reds`, `windows-reds`, `linux-arm-reds`, `linux-reds` (gates-run.yml mode `targets`; the Linux one runs afresh, `--config=fresh`); `gates green` treats a skipped red-night job as an intended skip only when the plan said "false" for it |
| A trial's night is not a night | `nightly.yml` input `platforms`; the verdict records its scope; the plan job reads only a whole night's verdict |
| The backup's check (§3.3) | nightly.yml `when`: it skips only for a run of the 06:41 schedule that started a job |
| auto-rerun (§4.2) | `nightly report` counted as an aggregator; a cloud group cut by its step timeout is left for a person |
| pages (§4.4) | a night publishes when its Linux x86 jobs are all green |
| Tests | //tools/ci:night_test (24 cases: the verdict, the plan, the failed list), in the checks lane and in shard-11 of shards.json (unmeasured until the next repack) |

Not built tonight, and why:
- B6, per-platform shard maps: they need the first night's per-platform times (T1).
- B8, the generators run fresh: N4 has not been ruled.
- B10, the weekly run: N5 has not been ruled.
- In gate.yml, a whole platform on a PR still runs the lanes shape (17 jobs). Only the nightly moved to the stage
  shape.

### 9.1 The independent audit's fixes (2026-12-08, evening)

An audit was given the diff and the intent, not the author's conclusions. It found 3 MUST-FIX, 3 SHOULD-FIX and
3 NIT. Every MUST-FIX and SHOULD-FIX is fixed, along with NIT 8:

| Finding | What it was | The fix |
|---|---|---|
| MUST-FIX 1 | The `failed=` artifact was never uploaded. `hashFiles` reads only files under the workspace, and the list was written under `runner.temp`. So no red job ever had a list. | The upload step uses `if-no-files-found: ignore` instead of `hashFiles`. |
| MUST-FIX 2 | A heavy group with no list put its whole suite on every PR. That suite holds known-red members and hour-long measures, and no PR can fix those, so every PR would stay red. | A heavy group with no list goes to the issue only. |
| MUST-FIX 3 | When the red-targets job's query failed, the job read an empty list and passed green. | Only exit 0 or exit 3 (a partial answer) is read; any other exit fails the job. |
| SHOULD-FIX 4 | Only the Linux red-targets job ran its targets afresh. | `fresh: true` on all four red-targets jobs. |
| SHOULD-FIX 5 | The Snowflake island's six one-hour shards would run past the job's 70-minute step. | The island is a group of its own (`heavy_cloud_snowflake_island`); the cloud and heavy callers get a 100-minute step and a 120-minute job through two new inputs, `step-timeout` and `job-timeout`. |
| SHOULD-FIX 6 | A red Linux stage skipped the heavy groups, and the verdict read them as green. | In a whole night, a skipped caller makes its family whole. In a trial, a skipped caller is the trial's choice of platforms. |
| NIT 8 | The plan job read the verdict artifact in no defined order. | It reads the newest. |

NIT 7 (`builds` cannot reach a PR) is documented as kept for the record. NIT 9 needs no change.

### 9.2 The trial nights (2026-12-08, runs 48150849246 and 48151257590; dispatched on the branch, `all-but-cloud`)

**First trial (48150849246).** Every build job failed at once with "Config value 'nightly' is not defined in any .rc
file". `--config=nightly` had only `test:` lines, so `bazel build` refused it. This bug came from main: the nightly as
it landed would have failed every product job at 06:41. Fixed: `common:nightly` and `common:fresh` (build metadata
only).

**Second trial (48151257590).** It ran 147 jobs over 61.9 minutes, with at most 45 running at once.

| Family | Jobs | Runner-minutes | Ends at |
|---|---|---|---|
| Linux x86 | 37 | 138 | +15.0 min |
| Linux ARM | 37 | 133 | +30.9 min |
| macOS | 26 | 172 | +53.6 min |
| Windows | 37 | 220 | +61.5 min |
| heavy (non-cloud) | 8 | 87 | +29.4 min |

- Linux x86 and Windows are all green. ARM is green except one test.
- The report wrote a correct verdict, scoped `all-but-cloud`:
  - heavy: 7 named targets;
  - linux-arm: 1 named target;
  - macos: whole, because a stage job failed with no list.

Found and fixed during or after this run:
- **The known-red list named suites; Bazel reports their member tests.** `//pct:pct_channel_b_mariadb` never matched
  `..._mariadb_essential`, so a listed known red turned `heavy_servers_b` red. The nightly now expands the list with
  `bazel query 'tests(set(...))'` before the verdict.
- **The early shards' cap of 2 set the night's length.** Windows' last early shard started 49 minutes in. The caps are
  rebalanced (§3.1, nightly.yml's comment).
- **macOS `image_engine` lost its runner after 45 minutes**, building cold on the 7 GB runner ("starves it for
  CPU/Memory"). The cause is not certain. A build-stage job on the low-memory runner now runs `--jobs=2`. Because a
  failed stage job skips every late shard of its platform, macOS's late phase did not run in this trial.

Red on main, already red before this redesign, and found by the night:

| Target | Family | Result |
|---|---|---|
| `//core:seam_benchmark` | heavy | failed, 494 s |
| `//core:seam_benchmark_small_heap` | heavy | failed, 384 s |
| `//core:ts_scale_measure` | heavy | failed, 74 s |
| `//core:ts_replay_postgres_test` | heavy | failed, 213 s |
| `//datacube:timeseries_sql_measure` | heavy | failed |
| `//datacube:ts_examples_measure` | heavy | failed |
| `//pct:pct_channel_b_lite_postgres_standard` | Linux ARM | failed; this lane had not run on ARM before |

Under N2, until a green night, every PR would run these targets and stay red. So before landing, the user rules on
each: fix it first, or add it to the known-red list with a dated note, which only shrinks.

### 9.3 Sized for 150 jobs, run at 75; the larger runners (2026-12-08, late)

The user ruled: "design it for 150 and then we scale it down to 75 for now until we get to 150 ramp".

**The night's size.**
- A 200-job probe measured how many jobs the account runs at once: 87, flat (run 48169512281, cancelled after four
  minutes).
- The night is about 141 jobs. Its share of the runners is one repository variable, `NIGHT_SLOTS` (75 when unset), split
  over the callers by `tools/ci/night_caps.py`.

**Each platform's own shard map**, `tools/ci/shards-<platform>.json`, packed from the trial night's per-test times:

| Platform | Jobs | Note |
|---|---|---|
| Linux ARM | 16 | |
| Windows | 17 | |
| macOS | 25 | macOS runs one test at a time on its standard runner |

`shards_test` holds every map to the PR map's rules.

**Two long jobs split.**
- `heavy_scale` became two jobs.
- The Snowflake replay became four parts (`-Dts.replay.part=i/n`); its suite keeps the old name.

**The larger runners.** The user made them, all in the Default runner group:

| Runner | Platform |
|---|---|
| `nightly-linux-x86-8core` | Linux x86, and the heavy groups |
| `nightly-linux-arm-8core` | Linux arm64 |
| `nightly-windows-x86-8core` | Windows |
| `nightly-mac-arm-5core` | macOS |

The nightly takes each platform's runner from a dispatch input or a repository variable (`NIGHT_RUNNER_LINUX`, `_ARM`,
`_WINDOWS`, `_MACOS`), and from the standard runner when neither is set. The plan: one confirming night on the
standard runners, then one trial night on the larger runners to measure what it costs, platform by platform.

### 9.4 Follow-up, not ruled: heavy tests onto the PR path (2026-12-08)

The user: "lets not do it yet, but write it down for potential follow up so we dont lose it".

Every candidate below passed in the trial night (run 48151257590); the times are from that run. Each would join PRs
only after a week of green nights, one group at a time, and only on the user's word (PLAN.md 14.1: "a heavy target
joins the PR path one at a time once it is green and the user says so"). In order:

1. **legend-engine's oracles and the two door-parity corpora.**
   - Targets: `pure_v1_oracle_test` and `batteries_oracle_test` (seconds); `door_parity_corpus_duckdb` (428 s) and
     `door_parity_corpus_h2` (396 s).
   - Why: a planner change moves the door-parity pins, and today they are re-pinned the next morning; on the PR, the
     author re-pins in the same change.
2. **The embedded servers' channels A and B: MariaDB, MySQL, ClickHouse**, with ClickHouse's own three tests.
   - Time: about 12 minutes as one job. Packed as two late shards, PR wall time stays about 10 minutes.
   - Why: the dialect regressions a lowering change makes.
3. **The PCT extras** (`heavy_pct`), without `ts_replay_postgres_test`, which is known red.
   - Time: about 11 minutes.
4. **Later, or nightly only: Trino and MongoDB** (`heavy_servers_a`).
   - Time: about 15 minutes.
   - Cost: each Trino target needs about 6 GB of memory.

Never on PRs:
- the measures, the benchmarks and the scale measures (they print numbers, are noisy on shared runners, and the scale
  measures take an hour);
- the DataCube tour;
- `heavy_corpora_b`, mostly known red;
- the cloud databases, which cost money on every run.

Estimated cost: 4-6 more late jobs and about 30-40 more runner-minutes on a core change. A change outside the core
gets most of them answered from the test-result cache.

### 9.5 "A heavy test is just a test" (2026-12-08, late; the user: "lets do it")

The heavy family is gone. What replaced it:

- **The night's extra lanes.** `//gates:nightly_extra` holds five lanes: `nightly_servers`, `nightly_pct`,
  `nightly_corpora`, `nightly_reports` and `nightly_scale`.
  - They are the tests the PRs do not run.
  - `tools/ci/repack.sh` packs them into Linux x86's nightly map, `tools/ci/shards-linux-nightly.json`, by the same rule
    as the PR lanes: early shards start with the stage, and late ones wait for the stage jobs they read.
  - Measured on the two trial nights: 12 jobs. Most take about 8 minutes; the scale measure on Postgres takes about
    20 minutes and has a shard of its own. Three late shards wait for the product, the corpus generators, or the
    warehouse server and judge.
  - A test joins the PRs by moving from one of these suites into a lane of `//gates:lanes`, then a repack of both
    maps (§9.4's list).
- **The cloud.** Four jobs: `cloud_databricks`, `cloud_bigquery` and `cloud_snowflake` (each database's PCT, channels A
  and B), and `cloud_snowflake_ts` (the documents, the island in six shards and the replay in four parts, all at once:
  `--local_test_jobs=12`, because the runner waits on Snowflake's compiler).
  - The cloud starts at once; it no longer waits for the Linux build stage.
  - It has a fixed cap of 4 jobs, outside `NIGHT_SLOTS`.
  - Its reds go to the issue alone.
- **The verdict.** It now has five families: the four platforms (an extra-lane red is Linux x86's) and the cloud.
- **Guards.** `shards_test` holds the extra map to every rule the PR map is held to, against its own lanes
  (`NightlyMap`). `heavy_groups_test` holds the new suites to exactly `//gates:heavy`.

### 9.6 The cap raised to 150 (2026-12-09; the user: "Yeah let's make it 150")

The confirming nights showed that the caps, not the account's limit, made the night wait:

| Run | Shape | Night | Most jobs at once | Longest queue |
|---|---|---|---|---|
| 48177988665 | before §9.5 | 32.1 min | 44 | Windows' early shards, 16.9 min behind a cap of 4 |
| 48186162394 | after §9.5 | 28.4 min | 45 | |

In both, the account's limit was 87, so the caps had held the night to about half of it.

A cap protects nothing at night: a late shard waits with `needs` and holds no runner while it waits, and few PRs run at
06:41. So `NIGHT_SLOTS` now defaults to 150, every caller runs all its jobs, and the account's limit does the queuing.
The night opens with about 85 jobs (the build stages and the early shards), just under 87. Expected: about 22-25
minutes.

### 9.7 The cloud on the new grouping (run 48187298691, 2026-12-09)

Every cloud test passed, the known-red BigQuery suite aside.

| Job | Wall time |
|---|---|
| `cloud_databricks` | 10.5 min |
| `cloud_bigquery` | 8.5 min |
| `cloud_snowflake` | 12.6 min |
| `cloud_snowflake_ts` | 27.8 min |

Inside `cloud_snowflake_ts`:
- the documents: 660 s;
- the replay's four parts: 431, 233, 346 and 719 s;
- the island's slowest shard: 1,227 s.

**`ts_island_snowflake_test` passed for the first time since 2026-11-09**, and leaves the known-red list.

Follow-up, not done: the time-series job is now the night's longest piece, set by the island's slowest shard. More
island shards, and replay parts balanced by measured time instead of every n-th statement (part 3 takes three times
part 1), would bring it to about 12-15 minutes.

### 9.8 The night at 150 (run 48196181897, 2026-12-09, everything but the cloud)

Every test job passed. `nightly green` reds by design on a trial, because the cloud was skipped.

| Part | Finished at |
|---|---|
| Linux x86 | 8.8 min |
| Linux ARM | 9.3 min |
| macOS | 15.2 min |
| Windows | 17.6 min |
| The night's extra lanes | 20.1 min (the scale measure on Postgres) |
| **The whole night** | **20.5 min** |

Up to 94 jobs ran at once, more than the 87 measured the evening before. No job waited more than 2.8 minutes to start.
The night was 32.1 minutes in the shape before §9.5, and 28.4 at 75 slots.

With the cloud, the night's length is the Snowflake time-series job: 27.8 minutes in run 48187298691 (§9.7's
follow-up).

### 9.9 The second independent audit (2026-12-09, `d861c2e8..HEAD`)

It found 1 MUST-FIX, 5 SHOULD-FIX and 3 NIT. Fixed:

| Finding | What it was | The fix |
|---|---|---|
| MUST-FIX 1 | On a larger macOS runner, the build stage expanded an empty array under bash 3.2's `set -u`: every macOS build job red. | `${jobs[@]+"${jobs[@]}"}` |
| SHOULD-FIX 2 | `product_checks` ran a second time with the extra lanes' map. | It runs once per platform, with the PR map. |
| SHOULD-FIX 3 | An empty known-red list (the list's goal) would have failed the expansion step. | `grep \|\| true`, and the query only runs when the list holds something; its error output is kept. |
| SHOULD-FIX 4 | `repack.sh` expanded an empty array under bash 3.2. | The same form as MUST-FIX 1. |
| SHOULD-FIX 6 | Naming `macos-15` explicitly turned off low-memory. | Decided by the runner's label, not by whether a runner was named. |
| NIT 8 | Stale "heavy" wording. | Reworded. |

Not changed:
- **SHOULD-FIX 5** (do nested manual suites expand?): checked by running `//tools/ci:shards_test`, whose `NightlyMap`
  compares the extra map against `tests(//gates:nightly_extra)`, and `//tools/ci:heavy_groups_test`. Both pass locally.
- **NIT 7** (failures labelled by the PR map's lanes): cosmetic, left as is.
- **NIT 9** (the cloud outside the caps): harmless while `NIGHT_SLOTS` is at least 150, left as is.

---

## 10. The known reds, one by one (from 2026-12-09; branch `claude/nightly-reds`, for the next PR)

The inventory, built from the list and from the trial nights' logs (runs 48196181897 and 48187298691). **The list's
rule since then** (the user: "Is one pass a flake though?"): an entry leaves after three passing nights in a row, and
one that both passes and fails is FLAKY. The night's report says which.

### Batch 1, done

1. **The rule itself** (a07c53b7). `//spec:reference_lane` left the list: it passed four nights in a row.
2. **`//spec:update_reference_lane_test` is a regression, not an improvement to re-bless.** Two bodies newly fail to
   type: `meta::pure::functions::boolean::tests::is::testIsEnum` and `testIsPrimitive`. AGREE fell by 28, and the
   failed bodies rose from 960 to 962. Parked for the debugging pass.
   - The user's note: lite stopped allowing `is` on primitives entirely, but enums should still be checked.
   - So the primitive case may be lite's intended refusal, and the enum case a real regression.
   - To decide when it is debugged: keep refusing, or match Pure.
   - First suspect: 25d2c75c ("instanceOf typed").
3. **`//tools/python:requirements.test`** (e48d6483). The red was not PyPI drift; every version matched. It was
   `appnope`, which `ipykernel` needs on macOS only: the lock was resolved on macOS, and the check re-resolves on
   Linux. Fixed by pinning `appnope` in `requirements.in`, as `colorama` already is. Both lock checks pass.
   - The lock already pins every indirect dependency with hashes, so the builds are hermetic.
   - pip-compile keeps the lock's versions when it regenerates, so the check does not drift with PyPI.
4. **`//core:ts_scale_measure`** (ee352e48).
   - Three SQL pins moved for the time model's D8 tie check, each to its measure plus 5%: sampled 1w 4,171, sampled
     1mo 4,174, intraday by day 1,147. The check came 2026-11-09/10; the pins date from 2026-11-07.
   - The measure is tagged `exclusive`. On the trial night it shared its job and planned in 2,108 ms; alone it plans
     in 997-1,473 ms against its 2,000.
   - The user: "okay SQL pins and exclusive". It passes locally, 7 of 7.

### Batch 2, next: flakes and root causes

5. **`//pct:pct_channel_b_mariadb`, FLAKY. Confirmed 2026-12-09: the test runner's batch scrambles the order, the
   product does not.** The user's question was "why is the test not using the product?" The statements were dumped
   from a channel B run (`LEGEND_LITE_DUMP_SQL`; the run failed only the three `zip` tests), then each was run 20 times
   on the embedded MariaDB 11.4.13:

   | Statement | Every one of 20 runs |
   |---|---|
   | The product's statement for a list of four Pairs, alone | `(1,a), (2,b), (3,c), (4,d)`: correct |
   | Wrapped as the host judge's batch wraps it (`testplan.HostSideBatch`: `ROW_NUMBER() OVER ()` over the side read as a derived table) | `(4,d), (3,c), (2,b), (1,a)`: reversed |
   | `range(5)`'s rows, numbered the same way | `3, 4, 0, 1, 2`: rotated |

   Where a side's plan defines no ordinal (`SideOrdinal.defined` is null), the batch numbers the side "by its rows'
   arrival", through a window that MariaDB evaluates with a sort. The test then judges that renumbering, not the
   product's answer.
   - **The fix (1), in the test runner:** never number a side by arrival. Read such a side as the product delivers
     it, in its own statement.
   - **The latent risk (2), in the product:** a list returned as rows is in order only because MariaDB happens to
     stream a `UNION ALL` in the order it is written. It should carry its position and `ORDER BY` it.
   - The user: "That's a big change I think". It waits for its own design step, together with items 10 and 11 below,
     which may share the batch's cause. Channel B's batch numbers a list's elements with `ROW_NUMBER() OVER ()`
   over a `UNION ALL`. MariaDB's filesort rotates them. The fix, from the 2026-11-25 lane record: an explicit ordinal
   on each arm of the union, and `OVER (ORDER BY ord)`.
6. **`//datacube:timeseries_sql_measure` and `//datacube:ts_examples_measure`.** "DuckDB's connection was sent a
   statement outside a run (inRun, G4)". Route the measurements through a run.
7. **`//spec:manifest_world_census`.** Load walls 28, against a pin of 27: find the module that newly walls.
8. **`//core:ts_replay_postgres_test`, FLAKY.** A statement sits near its two-minute bound.
9. **`//core:seam_benchmark`, FLAKY, and `//core:seam_benchmark_small_heap`.** A timing assertion on a shared runner;
   and an out-of-memory error at 256 MB ("5 csv whole text in one value").

### Batch 3, deeper

10. **`//pct:pct_channel_b_lite_postgres_standard`.** Red on Linux ARM only: `in compares Integer with Firm`;
    `max`/`min` compare a DateTime with a StrictDate; a date-time's spelling.
11. **`//pct:pct_channel_b_bigquery` (unclassified).** "UNION ALL has incompatible types: STRING, INT64" in the
    `coalesce_AllEmpty` tests: the empty side needs a typed NULL.
12. **`//spec:corpus_warehouse_verdict`.** 41 tests fail that are not in the roster; red since 2026-11-26.

### Then: the long tests

The nightly's longest pieces, to profile for low-hanging fixes:

| Test | Time |
|---|---|
| Snowflake's #TS job | 27.8 min |
| The #TS scale measure on Postgres | 19 min |
| The seam benchmark | 9 min |
| The door-parity corpora | 7 min each |
| The longest MongoDB and Trino PCT suites | 3-4 min each |
