# PCT on DuckDB: the baseline (2026-12-05)

Measured on `claude/c07-wip-z7trsb` = `main` 987bd963 in code (the record's branch: `claude/pct-duckdb-baseline-f4703r`),
for the goal in `GOAL.md`. Measure only: no product, test or guard file was touched. A 4-core, 15 GB cloud container;
Bazel with `--cache_test_results=no --local_test_jobs=2` (five 4 GB JVMs at once do not fit 15 GB). Raw tables beside
this file:

| File | What |
|---|---|
| `timings-raw.txt` | every target's time, two runs of each lane |
| `channel-a-nonpass.tsv` | channel A's 22 expected failures: class, cause, channel B's outcome for the same test, the pinned message |
| `channel-b-nonpass.tsv` | channel B's 4 failures, classified |
| `lean-sql-per-case.tsv` | every channel A case: statements and characters in legend-pure's edition and in lite's |
| `lean-sql-differences.tsv` | the cases whose SQL differs between the two editions, with the cause |

## 1. Timings

The build is measured on its own: a cold `bazel build` of the three targets took **64 s** (most actions came from the
disk cache). Each test time below is the test alone (Bazel's "PASSED in"). Wall time is for the whole label at two tests
at a time.

| Lane | Essential | Grammar | Relation | Standard | Unclassified | Suites summed | Wall time (run 1 / run 2) |
|---|---|---|---|---|---|---|---|
| Channel A, legend-pure's edition, `//pct:pct_duckdb` | 49.8 / 54.0 | 40.0 / 34.4 | 71.3 / 78.1 | 49.1 / 47.8 | 24.9 / 30.8 | 235 / 245 s | 123 / 137 s |
| Channel B, legend-pure's edition, `pct_channel_b_<suite>` | 14.3 / 13.0 | 10.8 / 9.2 | 18.3 / 21.0 | 11.4 / 12.6 | 7.9 / 7.4 | **63 / 63 s** | (below) |
| Lite's own channel A, `//pct:pct_duckdb_lite` | 50.7 / 51.2 | 45.1 / 35.7 | 81.8 / 54.1 | 59.4 / 46.5 | 27.2 / 32.4 | 264 / 220 s | 139 / 134 s |

- **`//pct:pct_channel_b` is not channel B alone.** It is 16 targets: the five suites above, the five of lite's own
  edition (`pct_channel_b_lite_*`, 96 s summed), and four unit tests (9 s). The label's wall time was **90 / 91 s**.
  Run on their own, the goal's five suites take 63 s one after another, about 30 s two at a time.
- **Where channel A's time goes.** The cases themselves sum to 140 s (test.xml, the Essential suite's 345 cases 32 s,
  Grammar's 137 cases 15 s, Relation's 469 cases 57 s, Standard's 205 cases 27 s, Unclassified's 93 cases 9 s). The
  other ~95 s of the 235 s is five JVMs each starting legend-pure's interpreter and building its PCT suite. The slowest
  single cases are about 2 s each (`testSimpleAggregate_AggColSpecArray` 2.6 s, `testBetween_DateTime` 2.4 s,
  `coalesce2_AllEmpty` 2.2 s, `testAddWithOffset` 2.2 s).
- **Channel B is about 4x faster** for the same 1,249 tests: it never starts the interpreter, and each suite is one
  JVM, one compile of legend-pure's sources, one test body after another.
- Against the goal's aim of "a couple of minutes", channel A is already at 2 minutes and channel B at 1. The
  remaining big lever in channel A is the 95 s of startup.

## 2. Every non-pass, classified

Both channels discover the same 1,249 tests (345 + 137 + 469 + 205 + 93).

| Channel | Pass | (S) | (D) | OTHER |
|---|---|---|---|---|
| A, legend-pure's edition | 1,227 | 0 | 5 | 17 |
| B, legend-pure's edition | 1,245 | 0 | 4 | 0 |

Channel A passes every test but its 22 expected failures, and none fails unexpectedly. The expected failures are
`one(...)` rows in `Test_LegendLite_{Essential,Grammar,Relation}Functions_PCT` (16, 5 and 1; Standard and Unclassified
have none). Channel B has 4 rows in `channelb/ledger.tsv` (lane `duckdb`). It has no DECLINED tests, and every channel B
counter is zero: WIRE-BUG, TRUE-WIRE-BUG and ENGINE-FRONTIER.

### (D): the database cannot

- **`testAdjustBy{Days,Hours,Months,Weeks}BigNumber`, in both channels.** The answer is a date in the years 1.4
  million to 800 million, past DuckDB's DATE and TIMESTAMP range. Channel B reports
  `DataError: Conversion Error: date field value out of range: "800002016-02-29"`. Channel A reports DuckDB's own
  INT32 or interval overflow on the way there.
- **`testBigFloatAbs`, in channel A only.** It expects `123456789123456789.99`, and lite's Float is a DuckDB DOUBLE
  (register S120). Channel B passes it, because there both sides are lite's double. Strictly, then, this is a
  difference between legend-pure's BigDecimal Float and the database's double that only channel A's interpreter sees.

### OTHER: 17, all in channel A, and channel B passes every one

Every OTHER case passes in channel B, where the product runs the whole test. So all 17 are produced by channel A's
route: the adapter, the wire, and the model the harness rebuilds. None of them is a product defect shown by the test.

| Group | Count | Cases (three named) | Cause |
|---|---|---|---|
| Instance identity | 8 | `find::testFindInstance`, `head::testHeadComplex`, `map::testMapRelationshipFromManyToMany` | legend-pure's `assertIs` wants the interpreter's ORIGINAL instance back; lite's answer crosses as values and is rebuilt as a new instance. A candidate for (S), held OTHER because the product answers it in channel B |
| Error source column | 6 | `at::testAtError`, `testHourError`, `testNewDateError` | the raised message matches but its source column differs (expected 36 or 37, actual 23): the error is raised in the SQL, and the harness re-addresses its source information to the test's call site (`PctExecuteNative.java:169-179`) |
| Harness model rebuild | 1 | `toString::testComplexClassToString` | `ModelPacker` rebuilds classes property by property and drops the class's own `toString()` qualifier, so the default `@_o1` prints |
| Planner refusal on the adapter's text | 1 | `match::testMatchWithMixedReturnType` | `scalar lowering not yet implemented for TypedDeactivate`: the adapter's text runs the `let` holding `deactivate` eagerly; channel B folds it at type time |
| Empty string against null | 1 | `composition::testVariantArrayColumn_joinStrings` | the expected cell is empty and the actual is `null`. The adapter's TDS text round trip (`engineTDS`, `pct_adapter.pure:540-562`) spells the cell; channel B passes. This is the user's own example of (S), held OTHER because the product's answer is right |

**(S) in channel B: none.**

## 3. Harness deviations

An independent read of each channel's path, from the PCT runner to the product and back, found 58 sites. Its findings
were spot-checked against the code (`PctPlanRoute.java:80-175`, `ValueBridge.java:360-366`, `ChannelBLedger.java:88-95`).
Strictly, anything that is not one of the ruled seams is a DEVIATION.

| | Ruled seam | DEVIATION | of which off by default |
|---|---|---|---|
| Channel A | 5 | 23 | 2 |
| Channel B | 2 | 14 | 2 |
| The Pure adapter (`pct/src/main/resources/core_legend_lite_pct/pct_adapter.pure`) | 0 | 12 | 0 |
| **Total** | **9** | **49** | **4** |

**Ruled seams.**
- **Channel A:** the door's admit (`PureComparisons.asPures`, at `PctPlanRoute.java:94`); the print strip and the Java
  print (`PrintedRelations.lift`, `:112`, `:130-140`); the error's legend-pure wording (`PureMessages`,
  `PctExecuteNative.java:187`); typed values made into the interpreter's instances (`ValueBridge.java:399-426`).
- **Channel B:** the door's admit of a test body (`UpstreamTestBodies.admittedForPure`); the run's one conversation at
  an assert (`EdgeHearing#printed` reaching `PrintedSides.answer`, `compat/Appeals.java:41-45`).

**Channel A deviations (active):**
- **The model and planning options.**
  - The harness's storeless runtime is added to the model (`PctPlanRoute.java:84`), with `DETERMINISTIC_AS_OF`, a
    planning option the product leaves off (`:85`).
  - The model is rebuilt from legend-pure's M3 graph by `ModelPacker` (`PctExecuteNative.java:123-137`). It drops
    qualified properties, constraints, defaults and stereotypes.
- **The session.** It is the harness's (`PctBackend`, `InProcessBackend.java:33-47`), not the server's project databases,
  and its plan style is `EDGE_CONNECTION`: legend-engine's H2 connection settings.
- **The answer's route back.**
  - The rows are collected whole into the test runner's `Collector` (`:157-158`).
  - A relation is rewritten after the run into legend-engine's JSON (`EngineAnswers.engine`, `:160-174`), which is
    legend-engine's presenter at legend-pure's door.
  - It is then re-read by json-simple's rules (`ValueBridge.java:550-597`), where any number with `.` or `e` becomes a
    Float, so a Decimal is lost.
- **Values changed by the bridge.** A timestamp's trailing zero fraction is trimmed (`ValueBridge.java:68`, `337-351`,
  S118). A NULL element is dropped from a collection, and a NULL to-one becomes empty (`:75-83`, `364-366`).
- **Printing and source information.**
  - A print of a literal is written at the door with nothing run (`PrintedRelations.java:84-86`, `269-286`).
  - An error's source information is re-addressed to the test's call site (`PctExecuteNative.java:169-179`).
- **The verdict layer.** 22 expected failures are matched by "message contains".

**Channel B deviations (active):**
- **The model.**
  - It is legend-pure's whole platform tree, parsed at the platform grammar level, with parsed native declarations
    dropped (`ChannelB.java:115-175`).
  - A source file whose model does not compile is dropped, up to ≤20 files a suite. Measured: 2 dropped files, neither
    holding a PCT test (`essential/lang/cast/cast.pure`, `grammar/m3.pure`; 0 `PCT.test` each).
  - The storeless runtime is added (`:126`).
- **The body and the run.**
  - The identity adapter rewrites `$f->eval(|e)` to `e` and hoists the lambda's statements (`:245-254`, `602-789`;
    0 DECLINED on DuckDB).
  - The session is the harness's (`:271`, `287`), and `DETERMINISTIC_AS_OF` is among the run's options
    (`HarnessDoor.java:361-365`).
- **What the door admits.** The admit itself is the ruled seam, but it carries order leniency: an `assertEquals` over
  sides with no defined order becomes a same-elements compare (`UpstreamTestBodies.java:70`, `103-131`, `278`), plus
  S137's relation-as-one-value and S144's JSON golden clean-up.
- **Comparisons that re-sort or relax.**
  - Rows a sort ties are re-ordered to the golden's order (`PrintedSides.Ties`, S131).
  - A grid with no defined order is compared as a multiset (`TdsCompare.java:72-82`).
- **The judging.**
  - `EdgeHearing#caught` words a caught error for `assertError`, and it is not a listed seam.
  - The judge is the host's alone, judging in Java.
  - The ledger is matched by contains, after flattening (`ChannelBLedger.java:92`).
- **Assert sides are planned by the test planner's own path, not as product statements.**
  - `AssertLift` and its refusals (`TestPlanner.java:255-258`).
  - `ScanOrder.stabilize` adds an ORDER BY (`JudgePlans.java:422`).
  - The fused verdict statement (`HostSideBatching:95`).

**The adapter's deviations, changing the program lite receives.** Lite receives the grammar printer's text, not the
test's source (`:472`), and it differs from that source in these ways:
- **Values become literals.** Captured variables and named functions are inlined as literals and lambdas
  (`:235-388`, `342-358`), and captured objects become leading `let`s (`:252-279`, `466-476`).
- **Values are printed by the adapter's own rules.**
  - `^$x(k=v)` is printed by the adapter (`:19-41`).
  - A TDS becomes a `#TDS…#` literal (`:32`).
  - Instances become `^Class(...)`, empty properties are dropped, and a cyclic graph fails (`:52-88`).
- **Answers come back through text.** A returned relation is round-tripped as text (`:540-562`), and Varchar is
  relabelled as String (`:548`).

**Off by default:** the one-plan comparison (`-Dlegend.edge.oneplan`), the twice guard (`-Dpct.channelb.twice`), the
judge-SQL measure, and the case recorders.

**research-A-sides §2 (24 differences between a product statement and an assert's side): channel B's bodies hit 14
of them.** 1 to 4, 6, 12 (a few metamodel tests), 13 to 15, 17, 18 and 21 to 24 are hit; 7 to 11, 16, 19 and 20 are
not (no frames, no stores, no feature flags, no prints or writes, and the shared-relation staging is ClickHouse's);
5 is unsure. Eleven of them reach every PCT body: 1 to 4, 13 to 15, 17, 18, 22 and 23. Channel B's bodies are
storeless `assertEquals`, `assertEq`, `assert`, 105 `assertError` and 83 `assertEqWithinTolerance`, plus 92
`assertTdsEquivalent` in Relation.

## 4. Lean SQL: channel A, legend-pure's edition against lite's

**How it was captured.** Each statement sent was printed with `-Dlegend.diagnostics=sql-sizes,dump-sql`, passed as
`--test_env=JAVA_TOOL_OPTIONS=...`, and JUnit's own stderr capture (`junit.platform.output.capture.stderr=true`) put
each case's statements in its `<system-err>` in test.xml. So every statement is attributed to its case, with nothing
edited. The counts leave out the per-case session statement (`SET TimeZone='UTC'`, 2,484 of them, 18 characters each).

| | Statements | Characters |
|---|---|---|
| legend-pure's edition | 2,599 | 915,100 |
| lite's edition | 2,547 | 882,430 |
| difference | +52 | +32,670 (+3.7%) |

*Corrected 2026-12-05: the first count read only the first line of each statement, and 622 statements span several
lines (a relation's `FROM (VALUES ...)` and its `CROSS JOIN LATERAL`s). It read 685,566 and 668,629 (+2.5%). The
characters are now each statement's full length as the executor counts it (the `[sql-size]` line); the causes did not
change.*

**About 733 characters a case.** 29 test names differ between the two editions: in 17 legend-pure's edition sends more,
in 7 lite's does (`testMixedSortNoComparator` is the one the full count adds: lite's statement is 137 characters longer). Five more names (the `testTimeBucket*` tests, `testParseZero`, `testSimple`) occur twice in their
suite; the two runs ordered the twins differently, so their pairs cancel exactly. `lean-sql-per-case.tsv` pairs them as
run; `lean-sql-differences.tsv` sums by name.

**No case sends the same statements written larger.** In every case where legend-pure's edition sends more, it is
asking a different question: lite's edition refuses the program (or a part of it), and legend-pure's edition plans what
legend-pure means. The extra, by cause:

| Cause | Extra characters | Cases (three named) |
|---|---|---|
| Instances compared across unrelated classes: lite's strict equality refuses, legend-pure plans the comparison | 27,966 | `testEqualNonPrimitive` (+25,586; 48 statements against 34), `testContainsNonPrimitive` (+1,307), `testInNonPrimitive` (+965), and `testEqNonPrimitive` (+108) |
| Cross-type comparisons and mixed lists (a day against a date-time, an exact number against a Float): lite refuses, legend-pure answers | 5,225 | `testMax_Numbers` (+1,032), `testMax_Date` (+902), `testDateCompare` (+658), `testCompareMixedTypes` (+405) |
| legend-pure-only text functions (an instance's `toString`, `format`'s `%r` and zero padding, a date-time's `toString`): legend-pure's edition writes them in SQL (`lowering/PureTexts`), lite's refuses | 1,757 | `testComplexClassToString` (+679), `testFormatIntegerWithZeroPadding` (+391), `testFormatRepr` (+289) |

**Where legend-pure's edition is smaller** (2,141 characters, 6 cases): the print rule. legend-pure's door strips a
final Float or date `toString()` and prints it in Java, so no SQL is sent (`testFloatToString` and four siblings,
`testSimpleDateToString`). Lite's edition computes the text in SQL.

The causes were read from each case's first differing statement for three cases a group (for example `testDateCompare`'s
`CASE WHEN CAST(DATE '2014-02-16' AS TIMESTAMP) < TIMESTAMP ...` sent in legend-pure's edition and absent in lite's),
and from the test names for the rest.

**The waste is in both editions, not between them.** The largest cost by far is one case: Grammar `testBasic`
(`getAll` over the metamodel) sends **115 statements and 365,008 characters (40% of all channel A SQL)** to seed the
system metamodel, then one 75-character query (`SELECT NOT EXISTS (SELECT 1 AS c FROM "metamodel"."classes" ...)`).
That matches the finding of `docs/CORE_SQL_SIZE_2026_11_04.md`. After it come the instance literals
(`testEqualNonPrimitive`'s 61K: every instance a struct literal with typed NULL casts per property) and a session
`SET` per case.

## What this says against the finish line

1. **Channel A: not there yet.** It has 5 (D) and 17 OTHER, and the 17 OTHER are all made by channel A's own route,
   not by the product.
2. **Channel B: there on outcomes.** It has 4 failures, all (D), and no (S).
3. **No harness deviation: not there.** 49 deviation sites (45 active) against 9 seam sites.
   - In channel A the heaviest are the adapter's text, `ModelPacker`'s rebuilt model, and the answer's round trip
     through legend-engine's JSON and json-simple.
   - In channel B they are the assert side's own planning path (14 of research-A's 24 hit) and the comparisons that
     re-sort or relax.
4. **Fast: already near the aim.** Channel A takes 2 minutes and channel B 1 minute (63 s summed, about 30 s two at a
   time). Channel A's biggest lever is its ~95 s of interpreter startup.
5. **Lean SQL: legend-pure's edition is +3.7% over lite's, all of it meaning, none of it waste.** The waste is shared by
   both editions: the metamodel seed is 40% of channel A's SQL.

## Addendum: lite's own edition, both channels (the same runs)

`//pct:pct_duckdb_lite` (channel A under `-Dlegend.harness.door=lite`) and `pct_channel_b_lite_<suite>` (part of
`//pct:pct_channel_b`) ran in the timings above. Both are green against their own ledgers. Their raw outcomes:

| Channel, lite's edition | Pass | (D) | (S): lite's date-time spelling | Lite's meaning (refused by design) | Defect |
|---|---|---|---|---|---|
| A (`//pct:pct_duckdb_lite`, its effective ledger, `LiteRulesLedger.under`) | 1,205 (96.5%) | 5 | 4 | 18 | 16 harness OTHER + 1 |
| B (`pct_channel_b_lite_*`, from the `[chB]` lines; `lite-nonpass.tsv`) | 1,190 (95.3%) | 4 | 37 | 17 | 1 |

**Channel A (44 non-pass).**
- 21 are the legend-pure edition's rows carried over unchanged: the 5 (D) and 16 of the 17 harness OTHER.
- 23 are lite's own rows:
  - 15 strict-equality refusals: the `NonPrimitive` comparisons, enums, mixed types, a day against a date-time, an
    integer against a Float in `max`, `min` and `compare`.
  - 3 legend-pure-only texts refused: `format`'s `%r` and `%05d`, and an instance's `toString`.
  - 4 date-time spellings: lite writes `2014-01-01T00:00:00.000000000Z` where legend-pure writes
    `2014-01-01T00:00:00.000+0000`.
  - 1 defect, below.

**Channel B (59 non-pass, all ERROR).**
- 4 (D).
- 37 spelling: 33 relation goldens print lite's date-time `2024-01-29 00:32:34` against legend-pure's
  `2024-01-29T00:32:34.000+0000`, with every number equal. They are 26 `over::testRangeInterval_*`, 4 `asOfJoin`,
  `testExtendMax/MinDate` and `testDayOfWeek_Relation`. The other 4 are the scalar date-time `toString` and `format`
  tests. Channel A passes all 33 relation ones, because there legend-pure's interpreter prints the relation from typed
  values.
- 17 lite's meaning: 13 strict-equality refusals; 3 legend-pure-only texts; `hashCode::testHashCodeAggregate`, an
  `assertEquals` whose side has no defined order.
- 1 defect.

**The one defect (both channels):** `toString::testFloatToStringWithNegativeExponent`. In lite's edition
`134.21e-10->toString()` answers `'0.0'`, where Pure answers `'0.000000013421'`. legend-pure's edition passes it,
because its door strips the final `toString` and prints the Float in Java (the print rule), so lite's SQL `toString` of
a Float is never exercised there. The defect is lite's product spelling of a small Float.

## Addendum 2: channel B's time, profiled (JFR, `settings=profile`, run outside the sandbox: `--strategy=TestRunner=local`)

The five suites ran in 10.5 / 6.4 / 15.0 / 9.4 / 4.2 s, **45.5 s summed, against 63 s inside Bazel's sandbox**: the
sandbox alone costs about 17 s (not explained further here). Main-thread samples over all five (Java every 10 ms,
native every 20 ms):

| Where | Samples | Time (approx.) | Share of 45.5 s |
|---|---|---|---|
| **Opening a new in-memory DuckDB per test** (`duckdb_jdbc_startup` under `DuckDbConnector.openPrivate`) and closing it (`duckdb_jdbc_disconnect`, `ChannelB.runOneInner`'s try-with-resources) | 454 + 81 native | **~10.7 s** | **~24%** |
| DuckDB running the statements (`prepare`, `execute`, `execute_pending`, `pending_query` under `JdbcStatements.send`; the session's `SET TimeZone` under `InProcessBackend.open`) | 290 native | ~5.8 s | ~13% |
| Class loading, reflection, method handles (the JVM warming up, once a suite) | 321 Java + 38 native | ~3.9 s | ~9% |
| Compiling legend-pure's platform sources (lexer, parser, normalizer, model build) | ~270 Java | ~2.7 s | ~6% |
| Per test: typer, test planner, planner, lowering, SQL render, the plan's JSON written and read back, the JSON library | ~410 Java | ~4.1 s | ~9% |
| Other lite code, harness, JDK | ~200 Java | ~2 s | ~4% |

The rest (~16 s) is outside these samples: JVM start before the recording, the JIT's compiler threads, GC (young
pauses ~7 ms each) and time the main thread waits.

**The largest single cost is a fresh DuckDB per test**: 1,249 opens at ~8.6 ms each. The product's server holds its
databases open (`PlanSessions.PROJECT_DATABASES`); the harness opening its own session per test is the deviation of
section 3. One database for a suite (each test in its own schema or transaction) would remove most of it.

## Addendum 3: the SQL without `testBasic`, full statements (corrected count)

Without `testBasic`, channel A's legend-pure edition sends 2,483 statements and **550,493 characters** (the first,
first-line-only count read 320,483). Where it goes:

| What | Characters | Share | Waste? |
|---|---|---|---|
| The tests' own tables (`FROM (VALUES ...) AS _tds0(...)`, the `#TDS` literals), in 525 statements | 129,970 | 23.6% | no: the test's input |
| Text inside a 100-character window repeated in the same statement | 87,650 | 15.9% | **yes**: one expression written several times |
| Instance tags (`'__id': 'o1'`, `'__type': '...'`) | 35,749 | 6.5% | partly: carried even where no property is read |
| The `SELECT ... AS value` shell | 34,616 | 6.3% | no |
| `list_filter(..., x -> x IS NOT NULL)` wrappers | 6,219 | 1.1% | mostly |
| Raise texts (`error(chr(31) ...)`) | 5,073 | 0.9% | no |
| Typed NULL casts in instance literals | 5,121 | 0.9% | partly |

The biggest statements, with their full text:

| Test | Characters | What makes it big |
|---|---|---|
| `testFlatten_LateralJoin_Nested_Extend` | 7,736 | the variant ARRAY check (`DuckDb.variantElements`) nested in each `CROSS JOIN LATERAL`, and `toOne()` writing its whole filter pipeline twice |
| `testFlatten_LateralJoin_Nested` | 5,406 | the variant ARRAY check nested in each `CROSS JOIN LATERAL` |
| `testFlatten_Variant_Map` | 3,166 | the variant ARRAY check nested twice: its input 16 times |
| `testEqualNonPrimitive` | 3,141 (48 such statements, 95,020 in all) | two instances printed to JSON text and compared as strings |
| `testFlatten_Variant_Array` | 2,766 | the variant ARRAY check nested twice |
| `testRemoveDuplicates*` | ~1,486 | (not read further) |
| `testAsOfJoinWithKeyMatch*` | 1,316 | (not read further) |

The variant ARRAY check is in 4 statements that hold 19,074 characters. Binding its input once removes most of them, and
the larger statements are where the fix pays: each nesting multiplies the check by five.
