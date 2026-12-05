# PCT on Snowflake: timing and SQL, against DuckDB's baseline (2026-12-05)

Measured on `claude/pct-duckdb-baseline-f4703r` (ab5b03f39f, code = `main` 987bd963), on the user's word of 2026-12-05
("Run the Snowflake timing pass now, before the DuckDB fixes ... I want Snowflake's costs before we pick which timing
and lean-SQL fixes to make"). Measure only: no product, test or guard file was touched. A 4-core cloud container, the
Snowflake account the cloud lane uses (`tools/cloud-lane-credentials.sh snowflake`), one Bazel at a time,
`--cache_test_results=no --local_test_jobs=2`. One pass of each. Raw tables beside this file:

| File | What |
|---|---|
| `snowflake-timings-raw.txt` | the build's time, and each target's wall time and Bazel's "PASSED in" |
| `snowflake-channel-b-profile.txt` | channel B's JFR profile, attributed by stack |
| `snowflake-vs-duckdb-per-case.tsv` | every channel A case, Snowflake against DuckDB, in statements and characters, plus each Snowflake case's time |
| `snowflake-sql-causes.tsv` | each test name's extra characters on Snowflake, split into quoting and a cause |

**A correction to `BASELINE.md` section 4.** The baseline's character counts read only the first line of each statement.
DuckDB writes many statements over several lines, so its 685,566 characters undercount. The product's own
`[sql-size]` line, rerun on DuckDB in this container the same day, gives **915,100 characters** in legend-pure's edition:
550,092 for the tests' own statements plus 365,008 for the metamodel seed. The seed is therefore **40%** of the SQL, not
53%. The statement counts were right: 2,599, of which 115 are the seed. Every comparison below uses `[sql-size]` on
both databases. The DuckDB rerun's suites took 54.5 / 44.9 / 74.7 / 48.3 / 23.8 s, inside the baseline's range.

## 1. Timings

The build of the two targets took **84 s** (DuckDB's three targets: 64 s).

| | Essential | Grammar | Relation | Standard | Unclassified | Summed | Wall time of the label |
|---|---|---|---|---|---|---|---|
| Channel A, `//pct:pct_snowflake` (Bazel's "PASSED in") | 135.5 | 90.7 | 121.4 | 126.0 | 50.7 | **524 s** | **309 s** (DuckDB 123-137 s) |
| Channel A, the cases alone (sum of test.xml times) | 118.1 | 65.1 | 101.5 | 105.9 | 24.0 | 415 s | (DuckDB 140 s) |
| Channel B, `pct_channel_b_snowflake_<suite>`, outside the sandbox | 139.8 | 45.3 | 95.1 | 99.1 | 22.9 | **402 s** | 142 / 47 / 97 / 100 / 24 s, one at a time (DuckDB 45.5 s outside the sandbox, 63 s inside) |

- **Channel A cases:** median 0.19 s, p90 0.70 s, max 7.6 s. The five slowest are `testBetween_DateTime` 7.6 s,
  `testEqualNonPrimitive` 7.3 s, `testBasicAnd` 7.2 s, `coalesce2_AllEmpty` 7.1 s and `testAddWithOffset` 5.8 s.
  Channel A's startup (interpreter and suite building) is the 524 s less the 415 s, about 110 s. That is about what
  it is on DuckDB (95 s), so on Snowflake it is no longer the big lever.
- **Channel B** reports one JUnit case per suite, so its per-test times are only averages: 402 s over 1,249 tests is
  0.32 s a test (DuckDB 0.036 s).
- **Per statement:** channel A's cases send 2,484 statements plus the seed's 115 in 415 s, about 160 ms a statement.
  On DuckDB they take a few milliseconds each.

## 2. Channel B: where the time goes (JFR, `settings=profile`, run with `--strategy=TestRunner=local`)

These are main-thread samples over all five suites. The two sample rates differ: Java every 10 ms, native every 20 ms.
`jdk.SocketRead` records every read of 10 ms or longer.

| Where | Measure | Share of 402 s |
|---|---|---|
| **Snowflake round trips**: waiting on the socket under `JdbcStatements.send` < `JdbcStatements.rows` < `PlanRunner.result` < `ProgramRunner$Open.read` | 2,562 reads ≥ 10 ms, **345 s** (about 135 ms each, about 2 a test) | **~86%** |
| Opening the session: `CloudBackend.open`, ONE session a suite held for every test (`CloudBackend.java:77-108`), so not per test | 5 opens, 15 reads, ~4.3 s (~0.9 s each) | ~1% |
| Lite's own work per test: typer, test planner, planner, lowering, render, the plan's JSON, the judge (plus the Snowflake driver's own Java under `send`, ~7 s) | ~10 s Java + ~7 s driver Java | ~4% |
| JVM warm-up: class loading and lambdas | ~5 s | ~1% |
| Compiling legend-pure's platform sources | ~2 s | <1% |

- **Statement rows.** Nearly every round trip reads a planned statement's rows (`ProgramRunner$Open.read`). One read in
  the 2,562 is a setup statement (`PlanRunner.opened`).
- **Where the rest of the time goes.** The remaining ~30 s is JVM start before the recording, the JIT and GC threads,
  and the driver's `telemetry-uploader` threads. Those threads run beside the main thread, not on it.

**The top five hot spots:**
1. The round-trip wait in `JdbcStatements.send`: 345 s.
2. The Snowflake driver's Java around each statement (request building, result parsing, `SessionUtil.updateSfDriverParamValues`): ~7 s.
3. `CloudBackend.open`: 4.3 s for 5 sessions.
4. Class loading: ~5 s.
5. Name resolution while compiling the platform (`NameResolver.addKnown`, `BareNames.tiered`/`catalogTiered`): ~1 s.

**Where channel B's time goes on Snowflake is the network, not lite.** Lite's own Java is about the same on both
databases (DuckDB's per-test planning was ~4 s and its whole suite 45 s). On DuckDB the largest cost was opening a fresh
database per test (24%); on Snowflake the session is opened once a suite, and the cost is one or two ~135 ms round trips
per test. The levers are fewer statements per test (fusing a test's statements into one) and running suites or tests in
parallel, since the time is spent waiting.

## 3. Channel A: per-test SQL, against DuckDB's (legend-pure's edition, `[sql-size]` on both)

| | Statements | Characters | Session statements |
|---|---|---|---|
| DuckDB | 2,599 (2,484 + 115 seed) | 915,100 (550,092 + 365,008) | 2,484: `SET TimeZone='UTC'` once a case, 18 characters each |
| Snowflake | 2,599 (2,484 + 115 seed) | **1,236,017** (871,009 + 365,008) | 6: once a suite's session (`[sql:session]`), 1,158 characters |
| Difference | 0 | **+320,917 (+35%; +58% leaving out the seed)** | -2,478 |

Each case sends a median of 1 statement (max 116, Grammar `testBasic`, the seed). Snowflake writes a median of 325
characters a case where DuckDB writes 242. Of the 1,165 test names, Snowflake writes more for 1,063, the same for 73,
and less for 29. Statements are the same in number for every case; the four that seem to differ are the twin
`testTimeBucket*` names, run in a different order, which cancel by name as in the baseline.

**The costliest Snowflake cases:**

| Case | Snowflake | DuckDB |
|---|---|---|
| `testBasic` (the seed) | 365,083 | 365,008 |
| `testEqualNonPrimitive` | 105,078 | 95,020 |
| `testRemoveDuplicatesPrimitiveStandardFunctionExplicit` | 38,362 | 4,912 |
| `testRemoveDuplicatesPrimitiveNonStandardFunction` | 28,608 | 3,732 |
| `testRemoveDuplicatesByPrimitive` | 19,048 | 2,864 |
| `testExistsInSelect` | 12,369 | 4,727 |
| `testRemoveDuplicatesPrimitiveStandardFunctionMixedTypes` | 11,374 | 1,383 |
| `testPercentile` | 9,019 | 1,718 |

**Where Snowflake's SQL is larger, by cause** (from `snowflake-sql-causes.tsv`). Each name's extra characters are split
two ways. The quotes Snowflake adds are counted first. The rest goes to one cause, read from the statement texts, with
the first rule that matches winning: a `REDUCE` lambda where DuckDB has none, else a `VARIANT` construct, else more
casts, else other spellings.

| Cause | Extra characters | Names | Three examples (DuckDB → Snowflake characters) |
|---|---|---|---|
| **B. Lists and instances as `VARIANT`.** Every literal list is `ARRAY_CONSTRUCT(...)`, every instance `OBJECT_CONSTRUCT_KEEP_NULL(...)`. Every element or property read is `CAST(GET(<the whole literal>, i) AS T)`, and the 0-based index needs `ARRAY_GENERATE_RANGE`/`TRANSFORM`/`FILTER`. `testRemoveDuplicatesByPrimitive` has 80 such reads where DuckDB has 11 `list_extract` | **189,009 (59%)** | 205 | `testRemoveDuplicatesPrimitiveStandardFunctionExplicit` 4,912 → 38,362; `testRemoveDuplicatesPrimitiveNonStandardFunction` 3,732 → 28,608; `testRemoveDuplicatesByPrimitive` 2,864 → 19,048 |
| **A. A list function Snowflake has no native for**, written as a `REDUCE` over the list with every subexpression repeated: mode, variance, standard deviation, percentile, median, Jaro-Winkler, max/min-by. DuckDB writes `list_aggregate([..], 'mode')` | **68,216 (21%)** | 29 | `testMode_Float` 178 → 5,410; `testMode_Integer` 142 → 5,081; `testVariancePopulation` 98 → 4,092 (`jaroWinklerSimilarity` 67 → 4,580) |
| **Quoting.** Snowflake folds unquoted names to upper case, so every identifier is quoted (`AS "value"` where DuckDB writes `AS value`): 2 characters an identifier, in 1,111 names | **39,684 (12%)** | 413 quoting alone | `testDateCompare` 2,132 → 2,246; `testSimpleJoin_MultipleExpressions` 661 → 765; `testSimpleJoinShared` 661 → 765 |
| **C. Casts that pin a result's type, and longer native spellings**: `CAST(SUM(..) OVER (..) AS NUMBER(38,0))`, `CAST(ROUND(17.3, 0, 'HALF_TO_EVEN') AS DOUBLE)` where DuckDB writes `ROUND_EVEN(17.3E0, 0)`, `CAST(CAST(DATEADD(MONTH, n, d) AS TIMESTAMP_NTZ) AS DATE)` where DuckDB writes `d + to_months(n)` | **33,962 (11%)** | 283 | `testDateDiffWeeks` 5,306 → 7,616; `testFormatFloatWithRounding` 1,203 → 2,871; `testFormatDate` 1,911 → 3,085 |
| D. Other spellings (window frames, pivot) | 6,342 (2%) | 133 | `testOLAPWithPartitionAndOrderCummulativeDistribution` 329 → 879; `test_Pivot_Filter` 600 → 941; `testOLAPWithPartitionAndOrderNthWindow2` 326 → 581 |
| **Smaller on Snowflake**: flattening a variant or a nested list, which Snowflake does natively (`LATERAL FLATTEN`) and DuckDB through list functions | **-16,296** | 29 | `testFlatten_LateralJoin_Nested_Extend` 7,728 → 2,326; `testFlatten_LateralJoin_Nested` 5,406 → 1,691; `testFlatten_Variant_Map` 3,166 → 271 |

Causes A, B and C sum to 291,187 characters. With quoting, D and the smaller cases the total is +320,917. B and A are
the lean-SQL targets. B is the dialect's list encoding: an element read restates its literal, and nothing names it
once. A is functions written as accumulators with their state recomputed in every branch. Quoting and C are each
database's own spelling and are cheap (a cast or a native function a value).

## 4. Outcomes (a side note, not classified)

- **Channel A:** all 1,249 JUnit cases pass. That includes 23 expected failures, matched by `one(...)` rows in
  `Test_LegendLite_Snowflake_{Essential,Grammar,Relation}Functions_PCT` (17, 5 and 1; DuckDB has 22).
- **Channel B:** all five suites pass against the ledger:
  - Essential: AGREE-PASS 328, AGREE-FAIL 5, B-FIXES-A 12.
  - Grammar: AGREE-PASS 128, WIRE-BUG 4, B-FIXES-A 5.
  - Relation: AGREE-PASS 468, B-FIXES-A 1.
  - Standard: AGREE-PASS 205.
  - Unclassified: AGREE-PASS 93.
  - No DECLINED tests.
- These are the same outcomes as the piece-1 lane's base and head runs of 2026-12-04.
