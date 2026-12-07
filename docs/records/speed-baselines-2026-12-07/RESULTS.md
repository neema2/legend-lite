# Speed baselines and budget guards: SQL size, typing time, plan and run time (2026-12-07)

*Measure only. Orchestrator's job for goal 2 of the user's (2026-12-07): "I would like editions to be mostly wrappers
around the core product, so the product is mostly lean, returns lean and fast sql quickly and typed results fast and
optimized". Measured on `main` at `3b336f7c`, B1b's head `92848ae6` (branch `claude/build-theme-e-b-f4703r`) and
B1b's base B1a `3e634e78`. A 4-core cloud container with 15 GB of memory. Nothing else ran beside a timed run, and no
Bazel ran during any timed run outside Bazel. No tracked file was changed. The timing tool was given the edge on its
classpath for each build, as B1b's own run did, and the change was reverted. The probe described in section 6 lived in
the scratchpad and is not committed.*

## 0. The numbers

| Budget | Measure today on `main` | Stable enough to guard? | Recommendation |
|---|---|---|---|
| SQL size | Already pinned, with no slack for growth. 3,768 core and PCT pins plus 624 corpus pins (section 1) | Yes: deterministic | Keep as it is |
| Typing (G) | Stress corpus, 5,798 cases: **~325 ms wall** (CV 7.7% across runs); **~307 MB allocated** (CV 1-2%) | Allocated bytes yes; wall clock no | **Guard now**, on allocated bytes |
| G½ with H ("prepare") | 3.9 s CPU, 4.48 GB allocated (CV 0.3%) | Yes, on bytes | **Guard now**, with typing |
| Planning, A to J | Stress: ~6.9 s wall over 5,798 cases (p50 0.96 ms per case). Relational corpus, planning only: **91.4 s** for the whole DuckDB pass (88.7-93.4 s) | Bytes yes; wall no | Guard on bytes; leave the corpus planning wall time unguarded |
| Run, K, on DuckDB | Corpus run **90.7 s wall** (91.7 and 89.6 s); about 40 s inside DuckDB's native code | No, as a time | Record only |
| Statements sent per corpus run | **110,430**, identical in three runs: 19,768 on DuckDB, plus 89,000 + 1,662 from the referee's H2 | Yes: deterministic | **Guard now**, as an exact pin |

**B1b, confirmed: typing is about 13% slower against its own base, B1a.**
- Thread CPU in typing: +13.5%.
- Typing's allocated bytes: +14.5%.
- The in-run ratio type ÷ names: +13.1% on CPU and +13.8% on bytes, with a spread under 1.2%.
- Every one of the 5,798 common cases allocates more in typing.

**B1b's own record understates two things:**
- "Prepare" (G½ inlining with store resolution) is also +8.0% CPU and +7.6% bytes.
- Lowering is +3.5%.
- So planning in all is about **+7%** against B1a, not the 2.6% the record gives.

Against `main` (which is not B1b's base: `main` has 34 commits B1b lacks), B1b is +6.7 to +12.6% in typing, depending on the measure (section 2).

**The existing wall-clock tool could not have caught it.** In six interleaved paired runs of `//core:compile_latency`, the
B1b ÷ `main` typing ratio ranged from **0.94 to 1.25** in a single pair. A one-run wall-clock guard with any useful
threshold either flakes or misses 13%. Allocated bytes measured beside the same cases did not have that problem.

## 1. SQL size: where each pin lives, what it pins, its value today

The pins are shrink-only, by `leansql/LeanSqlBaseline.drift`:
- any growth fails, with zero slack;
- a shrink of more than 1% (`RESHRINK = 0.01`) asks for a re-pin (`bazel run //core:update_lean_sql_baseline`, dated in its commit).

Each pin is a row per (set, database, family) with seven measures: `statements chars plan subselects repeated refused`.
`plan` is the plan's JSON size in characters.

| Pin file | Test (CI lane) | Rows | What is planned |
|---|---|---|---|
| `core/src/test/resources/lean-sql/baseline.tsv` | `//core:lean_sql_baseline_test` (lane `checks` and `//gates:local`) | 3,768 | sets `core` (core's captured queries) and `channel_a` (PCT channel A's cases), on 11 databases |
| `spec/src/test/resources/rcorpus/lean-sql-baseline.tsv` | `//spec:lean_sql_corpus_duckdb`, `_h2` (`//gates:local`) | 624 | every corpus body planned whole; product statements only, per test package |

The totals today, summed from the pin files:

| Set / database | statements | chars | plan JSON chars | refused |
|---|---|---|---|---|
| channel_a / DuckDB | 2,278 | 473,649 | 9,232,300 | 54 |
| channel_a / H2 | 1,733 | 438,661 | 7,644,763 | 599 |
| channel_a / Postgres | 2,202 | 895,260 | 9,409,754 | 130 |
| channel_a / MySQL (the largest) | 2,203 | 2,003,898 | 11,521,669 | 129 |
| core / DuckDB | 2,922 | 622,953 | 24,386,353 | 0 |
| core / H2 | 427 | 77,472 | 3,644,691 | 0 |
| corpus / DuckDB | 2,301 | 2,264,587 | 23,938,533 | 167 |
| corpus / H2 | 2,211 | 2,288,675 | 24,471,812 | 306 |

The other channel_a databases are BigQuery, ClickHouse, Databricks, MariaDB, SQLite, Snowflake and Trino. They hold
0.6 to 1.7 M chars each. The pin file has every row.

Also in `checks`: `//core:cast_case_census_test` and `//core:query_capture_test`. The timeseries SQL measurement is
manual, not a guard.

**Nothing to add for SQL size.** It is the one budget already held. Two things it does not hold:
- the statements actually SENT at run time, which are not the planned product statements (section 3 adds that);
- the time to make the SQL.

## 2. Typing time: G (and G½), over a fixed set

### The set

The stress corpus's service tests: 6,087 cases, each built as the service test runner builds it (`//core:compile_latency
-- --corpus stress`). On every commit measured:
- 5,798 cases are ok;
- 2 are skipped;
- 287 are refused, all in lowering, typing or names;
- the same 5,798 cases are ok on all three commits.

Every comparison below sums those 5,798 cases. The relational corpus's bodies are timed as a whole in section 3; the
tool has no per-stage split for them.

### Run 1: the existing tool, wall clock

Six process runs per commit, `main` and B1b interleaved, `--passes 4`, the last (warm) pass's sums. Stage sums in ms:

| Stage | main median (min-max) | CV | B1b median | CV | B1b ÷ main |
|---|---|---|---|---|---|
| names | 372 (348-398) | 5.0% | 371 | 5.9% | 0.996 |
| **type (G)** | **325 (304-372)** | **7.7%** | **360** | 6.9% | **1.108** |
| lower (G½ + H + I) | 5,930 | 4.9% | 5,955 | 4.4% | 1.004 |
| render (J) | 315 | 4.7% | 301 | 4.0% | 0.953 |
| total | 6,941 | 4.9% | 6,995 | 4.5% | 1.008 |
| type ÷ names (in-run ratio) | 0.882 | 3.0% | 0.959 | 2.3% | 1.087 |
| type ÷ (names + render) | 0.480 | 3.3% | 0.531 | 2.4% | 1.106 |

Paired per round, B1b ÷ main typing: 1.040, 1.031, 1.250, 1.124, 0.943, 1.039.

The per-case median of typing is 0.05 ms. That is at the timer's resolution, so the percentiles of typing are not usable.

### Run 2: a probe, per stage, three clocks

What the probe records for each stage (source in section 6):
- wall clock;
- thread CPU time (`ThreadMXBean.getCurrentThreadCpuTime`);
- allocated bytes (`getCurrentThreadAllocatedBytes`).

How it is set up:
- the tool's lowering stage is split into "prepare" (`ProductStatements.prepare`: G½ inlining and store resolution together) and "lower" (I);
- `planned` measured ~0, so H sits inside prepare;
- for each case, the MIN over passes 2-4 is kept;
- four process runs per commit, interleaved.

The probe's two extra clock calls per stage add a fixed cost, roughly 20-30 µs a stage-call. So its absolute ms are
higher than the tool's (names 512 against 372), and its ratios are diluted toward 1. Its byte counts carry no such cost.

**B1a (`3e634e78`) against B1b (`92848ae6`), the comparison B1b's record made:**

| Stage | B1a CPU ms (CV) | B1b CPU ms (CV) | ratio | B1a bytes (CV) | B1b bytes (CV) | ratio |
|---|---|---|---|---|---|---|
| names | 508 (2.2%) | 514 (2.9%) | 1.012 | 419.5 M (0.02%) | 422.4 M (0.09%) | 1.007 |
| **type (G)** | **529 (2.2%)** | **601 (2.1%)** | **1.135** | **302.5 M (1.1%)** | **346.4 M (1.1%)** | **1.145** |
| prepare (G½ + H) | 3,889 (1.6%) | 4,199 (2.7%) | 1.080 | 4,451 M (0.2%) | 4,789 M (0.2%) | 1.076 |
| lower (I) | 1,007 (1.6%) | 1,043 (3.4%) | 1.035 | 901 M (1.9%) | 938 M (1.9%) | 1.041 |
| render (J) | 257 (2.5%) | 256 (3.6%) | 0.995 | 112.1 M (3.0%) | 112.6 M (0.3%) | 1.004 |
| type ÷ names | 1.031 (0.9%) | 1.166 (1.0%) | **1.131** | 0.721 (1.1%) | 0.821 (1.2%) | **1.138** |

**`main` (`3b336f7c`) against B1b:**

| Stage | main CPU ms (CV) | B1b CPU ms (CV) | ratio | main bytes (CV) | B1b bytes (CV) | ratio |
|---|---|---|---|---|---|---|
| names | 514 (1.9%) | 502 (4.5%) | 0.978 | 419.0 M (0.13%) | 423.0 M (0.23%) | 1.010 |
| type (G) | 526 (1.3%) | 561 (6.3%) | 1.067 | 307.3 M (1.9%) | 345.9 M (1.1%) | 1.126 |
| prepare (G½ + H) | 3,931 (1.4%) | 4,110 (3.6%) | 1.046 | 4,484 M (0.3%) | 4,787 M (0.3%) | 1.068 |
| lower (I) | 1,027 (1.0%) | 1,014 (3.1%) | 0.987 | 921 M (2.0%) | 943 M (2.1%) | 1.024 |
| render (J) | 257 (2.2%) | 249 (5.2%) | 0.970 | 112.4 M (0.15%) | 112.4 M (0.35%) | 1.000 |
| all stages | 6,262 (1.3%) | 6,437 (3.9%) | 1.028 | 6,243 M (0.6%) | 6,612 M (0.5%) | 1.059 |
| type ÷ names | 1.030 (1.6%) | 1.124 (2.0%) | 1.092 | 0.733 (2.0%) | 0.817 (0.9%) | 1.114 |

### Findings

- **"About 13%" is confirmed against B1a**, by every measure: CPU +13.5%, bytes +14.5%, and both in-run ratios +13%.
  Against `main` it is +7 to +13%, depending on the clock. `main` carries 34 other commits; this does not say whether
  any of them changed typing.
- **B1b's cost is not only in typing.** Prepare (G½ and H) is +8% and lowering +3.5% against B1a. B1b's record gives
  2.6% for the whole; the probe gives about +7%, CPU and bytes alike. That record compared one run per commit, with
  12% drift between runs, which its own text notes.
- **Which number is stable enough to guard:**
  - Allocated bytes per stage: CV 0.02-0.3% for names, prepare and render; 1-2% for type and lower. The higher spread
    is JIT-dependent: C2's escape analysis varies the allocations it removes.
  - CPU time with min-of-passes: CV 1-3% on a quiet machine.
  - The in-run ratio type ÷ names: CV about 1% on both clocks.
  - Wall clock, last pass only, as the tool reports today: CV 5-8%. Not guardable.
- **Where planning time goes, stress corpus, warm** (probe CPU): prepare (G½ + H) 63%, lower 16%, type 8%, names 8%,
  render 4%. Typing is a small share of planning here. It is a quarter of lite's Java time in the relational corpus run
  (section 3), where function bodies are typed per query.

## 3. Plan time and run time on DuckDB, the relational corpus

| What | Value |
|---|---|
| Corpus pass, planning only (`//spec:lean_sql_corpus_duckdb`: every body planned, no database), 3 runs | **91.4 s** mean (88.7 / 91.2 / 93.4 s; spread 2.0 s). It includes the JVM and the corpus model's build |
| Corpus, planned and run (`//spec:corpus_one -- duckdb`, the lane's pass: MinimalCorpusTest), 2 runs | **91.7 s and 89.6 s** process wall clock; 82.1 s and 79.6 s summed over the tests (`corpus2-elapsed.txt`) |
| Its results | the pass's own line: `pass=2206 unwitnessed=75 fail=277 skipped=5 of 2613`; the rosters EXACT |
| **Statements sent per corpus run** (`corpus2-statement-origins.tsv`, StatementOrigin's census) | **110,430**, identical in all three runs |
| of which to DuckDB | 19,768: OTHER 8,638 · SESSION 5,169 · SEED 3,701 · LET 1,939 · BODY 302 · STATEMENT 19 · SYSTEM 0 |
| of which to the replay referee's H2 | 90,662: MIRROR_SEED 89,000 · REFEREE_GOLDEN 1,662 |

**Where the 87 s of a run go.** One run under Flight Recorder (`settings=profile`): 4,712 Java samples at 10 ms and
2,008 native samples at 20 ms. Each sample is classed by its innermost legend frame.

| Seconds (about) | What |
|---|---|
| **40** | inside DuckDB's native code (99% of the native samples) |
| 1.9 | DuckDB's driver, Java side |
| **11.3** | type-checking (G) |
| 5.0 | plan JSON: written and read back, as every test plan runs from its JSON copy since step 9 |
| 4.9 | the model: element compile and names (D-F), the corpus model's build included |
| 4.3 | store resolution (H) |
| 3.1 | inlining (G½) |
| 3.0 | SQL text (J) |
| 2.0 | lowering (I) |
| 1.9 + 1.4 | the test planner; the planner's own steps |
| 0.6 | parsing (A-C) |
| 1.3 | exec, Java side (exec + the test run) |
| 1.2 | the compatibility harness (the referee) |
| 5.2 | other legend code |

So a corpus run is about **34 s of lite planning and 42 s of database**, with lite's exec under 2 s.

The planning-only measure (91 s) is not cheaper than the full run (90 s). LeanSqlCorpusTest admits each body through
the corpus's door and plans it under the host judge, as the run does, with no catalog preload. Why it costs as much
was not looked into; it is noted here as a lead.

## 4. A guard for each budget

What they share:
- a fixed workload in the run;
- a measure that does not depend on the machine's speed, wherever one exists;
- a pin file read by a test in a lane that already exists, on the LeanSqlBaseline pattern.

The pin pattern: growth beyond the threshold fails; a shrink beyond the re-pin band asks for a re-pin; the pin moves
up only with a dated justification (the guard-file rule in AGENTS.md).

| Budget | Measure | Where it lives (no new CI job) | Threshold | Noise measured | Cost | Catches B1b? |
|---|---|---|---|---|---|---|
| **SQL size** | as today: 7 measures per family | `checks`, `//gates:local` | growth > 0 fails; shrink > 1% re-pins | none: deterministic | as today | n/a |
| **Typing (G)** | **allocated bytes of the type stage**, summed over the stress corpus's fixed ok cases, last of 3 passes | a new `junit_test` in the `stress` lane (already Linux-only in CI, `ci-linux-only`), or a second `--select-class` in `//core:lean_sql_baseline_test` (`checks`) | **+5%** fails; −3% re-pins | CV 1.1-1.9% | ~35 s: model build 3 s and three passes of ~9-14 s | **yes**: +14.5% (+12.6% against main) |
| **G½ + H, I, J** | allocated bytes of prepare, of lower and of render, the same run | the same test | prepare **+3%**; lower and render **+5%**; their sum **+3%** | prepare CV 0.2%; lower 1.9%; render 0.15-3%; sum 0.5% | the same 35 s | **yes**: prepare +7.6%, sum +5.9% |
| **Typing, CPU (second signal)** | thread-CPU ratio type ÷ names, per case min of passes 2-3 | the same test, **report only** | none: printed beside the pins | CV ~1% here; CI runners are noisier | the same | it would show +13% |
| **Run, statements sent** | the corpus run's statement census per label (the 9 labels above) | the corpus lanes (`corpus_duckdb`, `corpus_h2`): the pass already writes `corpus2-statement-origins.tsv`; add its per-label totals to the pass's MEASURED outputs, diffed against a committed copy as the rosters are | **any growth fails**; a shrink re-pins (the roster's "EXACT" discipline) | none: deterministic, identical in 3 runs | ~0: the file is already written | n/a |
| **Run, wall time** | the pass's wall and the summed test time | the same pass, **report only** | none | 89.6-91.7 s on a quiet container; CI unknown | 0 | n/a |
| **Planning, corpus wall time** | `lean_sql_corpus_duckdb`'s duration | **report only** | none | 88.7-93.4 s here | 0 | no |

Why bytes and not milliseconds:
- **Allocated bytes do not depend on the machine's speed, its load or the runner's neighbours.** On CI's shared
  runners those dominate wall clock.
- They depend on the JDK and on the JIT. Bazel pins the JDK (remotejdk25), so the pin is per toolchain: a JDK bump
  re-pins, dated.
- The JIT's escape analysis is the 1-2% noise above. Taking the median of three passes, or the min, rather than the
  last pass would cut it further. Not measured.
- On macOS arm and Windows, object layout and JIT decisions may differ. So the guard runs on Linux x86 alone, which
  the `stress` lane already is in CI.

Why not a ratio against a fixed in-run baseline:
- For TIME, it is the right idea, and type ÷ names held a CV of about 1%.
- But a ratio moves when its denominator moves: a change that speeds up names reads as typing slowing down.
- A fixed JDK-only calibration workload in the same JVM was tried. A hash-and-sort loop varied **103-182 ms** within
  one run (GC and JIT dominated), so it is not usable as written.
- Bytes need no denominator. So the CPU ratio is kept as a printed second signal, not a gate.

What a byte guard does not see:
- a change that makes the same allocations slower (a worse algorithm over the same objects);
- a change that allocates less but computes more.

The CPU ratio printed beside the pins is there for those, for a reviewer.

## 5. Recommendation

1. **Guard now: typing, prepare (G½ + H), and lower and render, on allocated bytes.**
   - One new test target over the stress corpus, in the `stress` lane (Linux, already in CI).
   - Pins for 4 stage measures plus their sum.
   - Thresholds +5% for type, lower and render; +3% for prepare and the sum.
   - About 35 s of CPU.
   - It would have stopped B1b at typing (+14.5%) and at prepare (+7.6%).
   - The probe's per-stage split needs `ProductStatements.prepare` from a test in package `com.legend.planner`, as
     `planner.Lowered` already does.
2. **Guard now: statements sent per corpus run, exactly.**
   - Per label, both corpus lanes, as a measured output of the pass beside its rosters.
   - It is free, and it is the one run-time number that is deterministic.
3. **Keep the SQL-size pins as they are.**
4. **Do not guard any wall-clock time yet.**
   - Print typing's CPU ratio, the corpus run's wall time and the planning-only wall time in their logs.
   - If a CI-side history is wanted, a later step can read them across runs.
   - A threshold on one run's milliseconds would need ±20-25% to hold on this container alone (paired typing ratios
     ranged 0.94-1.25), which is above the regression it is meant to catch.

## 6. How it was measured, to repeat it

- **Tools.**
  - `//core:compile_latency` was built at each commit with `":edge"` added to its `runtime_deps` (B1b commits that
    line; for `main` and B1a it was a local, reverted edit). The tool's runfiles were copied out of `bazel-bin`, so the
    timed runs are plain `java` with no Bazel running.
  - The run: `compile_latency --corpus stress --passes 4 --out DIR`, six times per commit, alternating commits.
  - Analysis: sum over the cases ok in every run.
- **The probe** (not committed):
  - `com.legend.integration.SpeedProbe` and `com.legend.planner.StageClock`, compiled with `javac` against each
    commit's copied runfiles jars.
  - `StageClock` is `Lowered.lower` split into `ProductStatements.prepare` / `.planned` / `.lower`. `prepare`'s
    signature differs on B1b: it has no `features` parameter.
  - Per case and stage it reads `System.nanoTime`, `ThreadMXBean.getCurrentThreadCpuTime` and
    `getCurrentThreadAllocatedBytes` around: names (`Compiler.resolveQuery` + `queryResolved`), type (`TypedQuery.body`),
    prepare, planned, lower, render (`Databases.dialect(...).render`).
  - Cases are built exactly as `CompileLatency.stressCases` builds them.
  - Four passes; for each case, the min of passes 2-4 for the clocks and pass 4 for bytes.
  - Four runs per commit, alternating.
- **Corpus planning:** `bazel test //spec:lean_sql_corpus_duckdb --cache_test_results=no --runs_per_test=3
  --local_test_jobs=1`.
- **Corpus run:** `TEST_UNDECLARED_OUTPUTS_DIR=DIR bazel-bin/spec/corpus_one duckdb`, timed by the shell. The
  statement totals were summed from `DIR/corpus2-statement-origins.tsv`.
- **The profile:** the same, with `JAVA_TOOL_OPTIONS=-XX:StartFlightRecording=filename=c.jfr,settings=profile`.
  `jfr print --events jdk.ExecutionSample,jdk.NativeMethodSample --stack-depth 64`, each sample classed by its
  innermost `com.legend` frame.
- **The machine:** 4 cores, 15 GB, the container idle apart from the run.
