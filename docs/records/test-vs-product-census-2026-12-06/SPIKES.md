# Spikes from the test-vs-product census (2026-12-06)

*The user, 2026-12-06: start the real spikes for test against product. Both spikes are measure only. Each change
lives only as a patch beside this file and was never committed as code. The census is on
`claude/census-test-product-f4703r` (`CENSUS.md`).*

## A1. Both judges for lite's own tests

**The change** (`spike-a1-both-judges.patch.txt`):
- `ExecuteOptions.NONE` judges with BOTH (`test-runner/src/main/java/com/legend/testdoor/ExecuteOptions.java:32`,
  `JudgeMode.HOST` changed to `JudgeMode.BOTH`);
- the test door's helper defaults to BOTH (`test-runner/src/test/java/com/legend/testing/Program.java:71`,
  `legend.test.judge` defaults to `"BOTH"`). Without this, the helper would put HOST back on every lite test that
  goes through it.

**Run on `88ad08d1`:** `bazel test //test-runner:runner_tests //compatibility/test-runner:{tests,tests_as_legend_engine,tests_integration_h2,tests_integration_sqlite}`.

**The core's tests were not run, and need not be.** The core's test targets cannot reach the test runner
(`tools/deps/CoreTestsReachNoTestMachineryTest`), so `ExecuteOptions` does not exist for them. A1 cannot change one
of their answers.

### The result

**No lite-door test has two judges that disagree.**
- 10 of the test runner's 11 package targets pass whole under BOTH; only `testplan` fails, below.
- That includes the 6 methods the census's M2 found host-alone everywhere.

The failures, classed:

| Target | Failed | Class | Count | Tests |
|---|---|---|---|---|
| `//test-runner:runner_tests_testplan` | 2 | **The test reads one judge's plan** (not a disagreement) | 1 | `AssertBarTest#aComparedJoinIsTheDatabasesAndAMessageKeepsItsJoin`: it reads the plan's JSON for the host's `"folded":true`; under BOTH the plan is the AGREEMENT plan |
| | | **A ruled refusal** (tenet 5: a compatibility door's judge is the host alone) | 1 | `HostOnlyCompatibilityTest#theOptionsHoldTheJudgesTheirDoorAllows`, which tests exactly that refusal |
| `//compatibility/test-runner:tests` (and `:tests_as_legend_engine`, the same 105) | 105 | **A ruled refusal: the compatibility door allows only the host judge** (`PlanningOptions.withJudges` `:125`, "the host judge is compatibility's only judge, rule 4"; or `compat.AppealRun` refusing a DATABASE plan) | 86 | 82 tests by the refusal's own words; `ServiceTestProvisionKeyTest` ×2 ("control: B alone failed: ... allows [HOST]"); `NumberKindsEdgeTest#anEqOverADeclaredDecimalIsOneVerdictUnderEveryJudgeOnTheEdge`; `DataDeliveryMatrixTest#theMatrix` (its SERVICE cells) |
| | | **A ruled refusal: the print rule** (a side a compatibility door took a print off is the host judge's, from typed rows) | 13 | the `TypedPrinted` refusals ("a side a compatibility door took a print off ... is never lowered") |
| | | **A harness limit:** isolated BOTH needs a session per judge, and the test hands one session | 4 | `CatalogTurnFailureTest#aFailedGuardedCatalogReadBesideTheBodysOwnLeavesTheNextOneAnswered` ×3; `DataDeliveryMatrixTest#theFailureCases` (its TEST_BODY cells) |
| | | **The test reads one judge's plan** | 2 | `BodyRouterParityTest#seedFormEffectMapPrograms` ×2 ("the form's insert in a script": it reads the host plan's script steps) |
| `:tests_integration_h2`, `:tests_integration_sqlite` | 16 each | ruled refusal at the compatibility door: 12 (9 + 2 service + the matrix's SERVICE cells); harness session: 4 (3 + the matrix's TEST_BODY cells) | 16 | — |

**Against the classes asked for:**

| Class | Count |
|---|---|
| A product bug (the database judge wrong) | **0** |
| A host bug | **0** |
| An unruled difference | **0** |
| A database lite cannot judge on yet | **0** (only the targets' own databases ran: DuckDB, plus H2 and SQLite in the two compatibility lanes) |

Everything else falls in three classes:
- a ruled refusal at a compatibility door (tenet 5, and the print rule);
- a test written against one judge's plan;
- a harness limit (one session handed to two isolated judges).

**Pass:** every failure is classed.

**What it means for H2 of the census.** Making BOTH the default on lite's door moves no answer. It costs three things:
- three test fixes: `AssertBarTest` and `BodyRouterParityTest` should read the host's half of the plan;
  `CatalogTurnFailureTest` should take a Fresh source;
- the compatibility tests stating their judge (HOST) instead of relying on `NONE`;
- the data-delivery matrix's TEST_BODY cells taking a Fresh source.

**Not run:**
- the test runner's integration lanes on H2 and SQLite (`runner_tests_integration_{h2,sqlite}`);
- database lanes other than these.

PCT channel B in lite's edition already plans every body under BOTH (census M2) and passes on DuckDB.

The classification script is `classify.py`, run over each target's `test.log`. It keys on the refusal's own words.

### A1, revised (the orchestrator, 2026-12-06): the judge matrix's lanes, the default unchanged

**(a) The matrix's lanes, run locally as CI runs them on Linux,** on `88ad08d1` with no code change:
- the 7 `//test-runner:runner_tests_*_judge_database` lanes: **7 of 7 pass** (the census's M2 run);
- their 7 `_judge_both` twins: **7 of 7 pass** (`exec` 8.5 s, `integration` 8.0 s, `planner` 8.2 s, `resolver` 3.6 s,
  `root` 23.4 s, `testexec` 5.7 s, `testplan` 74.8 s).

Under BOTH, `IsolatedRun` raises `JudgesDisagree` on any difference in verdict, message or ending
(`testexec/IsolatedRun.java:111-130`). So **no test of these lanes has two judges that disagree**:
- 0 product bugs, 0 host bugs, 0 unruled differences;
- 0 databases lite cannot judge on (these lanes run DuckDB only).

**(b) The 6 host-alone methods and the 4 packages with no judge lane.** These ran under BOTH in the first A1 run (the
default flipped; see above):
- **`catalogpreload`, `test`, `ladder`, `executionplan` pass whole under BOTH.**
- **5 of the 6 methods pass:** both `CatalogOnEveryDatabaseProgramTest` methods, the `CatalogPreloadTest` one,
  `PureTestRunnerTest#discoversAndRunsAUsersTests` and `WeekStartTest#firstDayOfWeekIsTheMondayOnEveryDatabase`.
- **`TestDoorTest#aTestPlanCarriesTheBodysFactsAsTheDoorStatesThem` passes too:** `runner_tests_testplan`'s only
  failures were `AssertBarTest` and `HostOnlyCompatibilityTest`, above.
- No disagreement.

**What a lane would cost them.** Their BOTH run times on this 4-core container:
- `catalogpreload` 5.1 s, `test` 3.7 s, `ladder` 4.6 s, `executionplan` 1.9 s: about 15 s of test time;
- 4 more Bazel test targets: `runner_tests_<pkg>_judge_{database,both}` from the same `judged_packages()` list, so 8
  targets with the DATABASE twins;
- no new test code. The 6 methods sit in packages that already have lanes (`root`, `testplan`) or in these four.
  Those that pass `ExecuteOptions.NONE` directly, not `Program.laneJudge()`, need one line each to read the lane's judge.

## A2. The seven defaulting fallbacks as refusals by name

**The change** (`spike-a2-fallback-probes.patch.txt`):
- Each fallback prints its tag, its cause and the test (`legend.test.current`).
- Under `NotImplementedException.SPIKE_REFUSE` each throws `NotImplementedException("[spike-F#] refused by name: ...")`;
  F14 instead turns its SKIPPED into FAILED.
- The sites, on `88ad08d1`:

| Tag | Site |
|---|---|
| F1 | `HostSides.writable`'s default: every cause that keeps a written side on the judge's road |
| F2 | `TestPlanner.java:177`: a frame program judged by nothing, planned by the host under another judge |
| F7 | `HostAsserts.java:327-340`: an `assertIs`/`assertInstanceOf` whose arm declines |
| F9a | `BodyClass.java:376` (a callee that cannot be typed reads no store) |
| F9b | `SeededStores.java:92` (... seeds nothing) |
| F9c | `ElementConsumption.java:251` (... consumes nothing) |
| F10a | `OpSeeds.java:241-248`: a class that does not compile is left out of the seed |
| F11a | `UpstreamPrints.java:188-192`: the inliner refuses, so the print is not stripped |
| F11b | `UpstreamPrints.java:226-230`: the same, in `holdsAPrintAsPlanned` |
| F14 | `ServiceTestRunner.java:210-212`: an assertion kind not judged is SKIPPED |

**Two runs, on `88ad08d1`:**
1. **Log only (the reach).** `//core:core_tests //test-runner:runner_tests //compatibility/test-runner:tests //pct:pct_duckdb //pct:pct_channel_b //spec:corpus_duckdb //spec:corpus_h2`: **65 of 65 targets pass**, with every hit logged.
2. **Refused** (every fallback but F10a, which is refused in no run: below). `//test-runner:runner_tests //compatibility/test-runner:tests //pct:pct_channel_b //spec:corpus_duckdb //spec:corpus_h2`.
   - The corpus moves from 2,207 passes to **995 on DuckDB** (fail 276 to 1,525) and **913 on H2** (fail to 1,609).
   - PCT channel B: every suite red.
   - The test runner: 5 of 11 targets red; the compatibility tests red.

A refusal stops a body at its first refused fallback, so the refused counts mask one fallback behind another. The
log-only reach is the measure of each fallback; the refused counts say which tests a refusal FAILS.

The lists are beside this file:
- `spike-a2-reach-log-only.tsv`: lane, fallback, cause, test, every hit;
- `spike-a2-refused-by-fallback.json`: each refused test, by fallback, lane, and whether it was failing before.

### The reach, fallback by fallback

| Fallback | Reach, log only (tests) | Refused, the tests it newly FAILS | What each needs instead |
|---|---|---|---|
| **F1 `writable`, all causes** | Corpus 1,305 bodies on each lane; PCT B legend-pure's edition 595, lite's 172; the test runner's own 37 methods; compatibility tests 42 | Corpus DuckDB 1,219 (H2 1,190); PCT B pure 595, lite 172 | By cause, below |
| — a print or a graph | Corpus 788; PCT B pure 423; compat 17 | Corpus 747; PCT B pure 423; compat 18 | **The print half: a ruled refusal is wrong**, because the print rule RULES the host's road for a print (keep it, named as the print rule's seam). **The graph half (cause G): a product meaning** (a graph answered as one value). The two are not split in the probe; a follow-up split is S |
| — instances, and identity (instances) | Corpus 447; PCT B 172 in each edition; runner tests 38; compat 19 | Corpus 416; PCT B 172 each; runner 37; compat 27 | **A product meaning:** instance identity and keys as a product answer (H6). The largest cause the rules do not cover, on every door, lite's own included |
| — a message's literals joined | Corpus 78; runner 5; compat 7 | Corpus 53; runner 4; compat 17 | **A ruled refusal is wrong here too:** Q-D (2026-11-21) rules the join. Keep it, as a named seam, or give the product the join (the fold rule allows a String's) |
| — at, effect, a frame run | Corpus 3, 3 and 1; runner 1 frame; compat 4 frames and 1 effect | Corpus `at` 3 (newly), effect 3 (already failing); compat frames 5, effect 3; runner frame 1 | **A product meaning:** `at` (an environment of its own) and an `execute(...)` where the side stands (cause B); an effect the product answers no value for (the test-data generator's texts): **a register row** |
| **F2** a frame program judged by nothing, under DATABASE | 1 test: `BodyRouterParityTest#aRunsExecutesShareItsId_aSecondRunHasAnotherAndTheSamePlan` (12 hits) | 0: F1's "a frame run" refuses the same test first | **A product meaning:** the database judge's planner splicing a frame into an answer; or a ruled refusal for the DATABASE lane alone |
| **F7** `assertIs`/`assertInstanceOf` arm declines | 1 test: `BodyRouterParityTest#theAssertShapesTheHostChecksLeaveOnTheWalk` (ASSERT_INSTANCE_OF) | compat 2 | **A ruled refusal** by name. It raises either way: the test pins the shape |
| **F9a** a callee that cannot be typed reads no store | Corpus 58 tests on each lane | DuckDB 10 newly (`objectReferenceIn::*` ×7, `enumPushDown::testPushDownProject*` ×2, `graphFetch::union::testSpecialUnion_m2m2r`); 13 already failing | The callees are legend-engine's planner internals lite does not have: `relationalExtensions` 685 hits, `sqlQueryToString::extractSemiStructuredBracketPath` 328, `toPostgresModel::convertSemiStructuredArrayFlatten` 164, `useDbNativeImplicitNullOrdering` 80, ... **A product meaning:** the scan decides on what can run, and a callee of an arm never run needs no type. Lazy typing of an unreached arm (the north-star tenet), not a default. Otherwise a register row per callee |
| **F9b** ... seeds nothing | Corpus 37 tests on each lane | **DuckDB 20 newly: all `toPostgresModel::tests::testConvert*`** (20); 11 already failing | As F9a: `convertSemiStructuredArrayFlatten` and `extractSemiStructuredBracketPath` are the callees. These 20 tests pass today BECAUSE the default says "seeds nothing" |
| **F9c** ... consumes nothing | **0 hits** | — | Reached by no test in these suites: refuse by name, no answer moves |
| **F10a** a class that does not compile is left out of the seed | **The corpus's own catalog seed: 374 classes a lane** (`meta::protocols::pure::v*::...`, 28 versions of each protocol class: `RelationalClassMapping`, `RelationalPropertyMapping`, ...), attributed to the whole corpus run | Not run: refusing it fails the corpus's preload, so every corpus test, and it would mask the others | **A register row, or the harness's own exclusion:** the corpus loads legend-engine's protocol packages it never queries. Refuse by name in the product, and have the corpus exclude `meta::protocols::pure::v*` from its model or its seed (a harness rule, S) |
| **F11a** the inliner refuses, the print is not stripped | **0 hits** | — | No reach in these suites: refuse by name, no answer moves |
| **F11b** the same, in `holdsAPrintAsPlanned` | Corpus 9 tests on each lane (`toRelation::testJoinFunc`, `testJoinUsing`, `toPostgresModel::tests::testConvertJoinTreeNode`, `testConvertSelectSQLQuery`, `simpleFunctionExpressionTranslationAdjust`, `...Now`, `filterPushDown::testPushFiltersDownToJoinsPostProcessorToSQL`, `testDb2ColumnRename`, `testPostProcessTransformJoinOp`) | 0 newly: all 9 already fail or are accepted | **A ruled refusal** by name. No answer moves |
| **F14** an assertion kind not judged is SKIPPED | **0 hits** (`//compatibility/test-runner:tests`' service tests never take the `Skip`) | — | No reach in these suites: report as refused, no answer moves |

**Pass:** every fallback's reach is measured. Three have no reach in these suites (F9c, F11a, F14).

### What it says

- **F1 is not one fallback but six roads.** Two of them are RULED: the print half of "a print or a graph" (the print
  rule), and the message join (Q-D). Making those refusals would break ruled behaviour. They belong on the seam list,
  named, not refused.
  - The rest need product meanings: instances (447 corpus bodies, 172 PCT B bodies in each edition), the graph half,
    `at`, `execute(...)` where a side stands. That is H6 of the census, and the build that piece 2 parked.
- **F9a/F9b hold 30 passing corpus tests (DuckDB)** on a default: 20 `toPostgresModel` conversions and 10 others.
  - Each reaches a legend-engine planner function lite does not have, in an arm the test never runs.
  - The honest form is lazy typing (decide on what runs), not "an untyped callee reads nothing".
- **F10a is the corpus seeding 374 protocol classes it cannot compile.** That is a harness question (what the corpus
  loads), not a product one.
- **F2, F7, F11b, and the zero-reach F9c, F11a, F14 can become refusals by name with no answer moving**, except F7's
  one pinned test shape. That is S work.

### F1's "a print or a graph", split (2026-12-06, the orchestrator's ask)

**Method.** A print-only probe in `HostSides.writable` classed each such side, then was reverted:
- **print**: the side is a `TypedPrinted`, a print a compatibility door took off;
- **print+graph**: a `TypedPrinted` whose operand also reads a graph fetch or a serialize;
- **graph**: no print; the side reads a graph.

It ran over `//pct:pct_channel_b //spec:corpus_duckdb //spec:corpus_h2 //test-runner:runner_tests //compatibility/test-runner:tests` on `88ad08d1`: 36 of 36 pass. Bodies by road are listed in `spike-a2-f1-print-graph-split.tsv`.

| Lane | Bodies on the road | Print only | Print over a graph | Graph only |
|---|---|---|---|---|
| Corpus, DuckDB | 788 | 605 | 175 | **9** |
| Corpus, H2 | 788 | 605 | 174 | **9** (the same 9) |
| PCT channel B, legend-pure's edition | 423 | 423 | 0 | **0** |
| PCT channel B, lite's edition | 0 | 0 | 0 | **0** |
| Compatibility tests | 17 | 15 | 1 | 2 |
| The test runner's own tests | 0 | 0 | 0 | 0 |

- **The graph-only half is small: 9 corpus bodies per lane, the same on DuckDB and H2, and none in PCT.**
  - The 9: `executionPlan::tests::testSupportStreamFlagGraphFetchSimple`,
    `graphFetch::tests::XStore::inMemoryAndRelational::testCrossStoreWithCSVDataSource`,
    `lineage::scanRelations::test::testFunctionWithGraphFetch`, `...NoDefaults`,
    `...testMultipleTablesInQualifiedPropertiesInGraphFetchTree`, `...testTableInQualifiedPropertiesInGraphFetchTree`,
    `relational::graphFetch::tests::simple::testObjectReferenceInUsingResultReferences`,
    `graphFetch::tests::subType::testInheritanceMappingWithoutSubType`,
    `...testSubTypeAtRootLevelWithInheritanceMapping`.
  - 2 of the 9 are on DuckDB's fail or accepted roster.
  - In the compatibility tests the 2 are `AssertVerdictSpliceTest#resultMultiplicityRefinesForJsonAssert` and
    `BodyRouterParityTest#graphFramePrograms`.
- **A print over a graph: 175 corpus bodies (174 on H2).** These are legend-engine's graph tests: `graphFetch::tests::simple` 28, `milestoning` 17,
  `qualifier` 16, `embedded::otherwise` 14, `subType` 13, `XStore::inMemoryAndRelational` 11, ...
  - The print rule covers their print at the door: the JSON text is printed in Java from the typed rows.
  - But the graph under it is still answered on the judge's road, not by the product.
  - So the graph's product meaning (cause G) reaches **184 corpus bodies a lane** (9 + 175). Everything in PCT is
    print only.
- **The print half is ruled** (the print rule): 605 corpus bodies a lane plus the 175 above, and all 423 in PCT
  channel B's legend-pure edition.

### What was not run

- `//core:core_tests` in the refusal run: the log-only run found no hit there.
- `//pct:pct_duckdb` in the refusal run: no hit in the log-only run.
- The test runner's database-judge lanes; the database lanes other than DuckDB and H2.

## Round 2 (2026-12-06), after the independent audit (`AUDIT-A1-A2.md` on `claude/c07-wip-z7trsb`)

**Measure only, on `88ad08d1`.** Everything is in `round2/`:
- the logs: `r2a-logs.tar.gz`, `r2b-logs.tar.gz`, and round 1's A1 logs in `a1-round1-logs.tar.gz`;
- the patches;
- the counting script `count_spikes.py` and round 1's `classify.py`;
- the derived tables (`r2a-pairs.tsv`, `r2a-disagreements.tsv`, `r2a-failures.tsv`, `r2b-hits.tsv`).

Each number below can be recomputed from the logs with `count_spikes.py <logs> pairs|disagree|failures|hits|f1all|f1b|se`.

### The numbers first

| | Measure |
|---|---|
| Isolated pairs that actually ran both judges (r2a) | **3,765 plans: DuckDB 2,568, SQLite 622, H2 575.** By lane: `testplan` 740 / 740 / 751 (host / database / both lanes); PCT B lite edition 1,232; `root` 61 / 61 / 75; `testexec` 3 / 3 / 22; `exec` 7 / 7 / 12; `catalogpreload` 7; `test` 2; `integration` 2 / 2 / 6; `runner_tests_integration_h2` under BOTH 4, `_sqlite` 6; compatibility `tests_as_legend_engine` 22 (refused, below). The corpus ran 0 pairs (its door judges with the host alone). `ladder` and `executionplan`: 0 |
| Disagreements on lite's door | **7 distinct, every one pinned in `AssertBarTest`**, each seen on all three lanes: SQLite 3 (date-times, `:665-669`), SQLite 1 and H2 1 (`pair(1, 1.50D)`, `:1028-1029`), **H2 2 more** (`list([1, 2])` bodies, `:1249`, `:1251`) |
| Lite's tests that fail under the flip of `NONE` alone | `runner_tests_testplan` and its two twins: 2 each (`AssertBarTest#aComparedJoin…`, `HostOnlyCompatibilityTest#…`); `runner_tests_integration_h2` under BOTH: 2 (`RelationCellsSortTest`, H2's `LIST_FILTER`) |
| F1's bypassing entries (r2b) | Pre-planned: **1,582 corpus bodies on DuckDB (1,578 on H2)**, 5 compatibility, 1 runner. Not written: corpus 2, PCT B 22 in each edition, compatibility 13, runner 4 |
| The four `StatementEffects` sites (r2b) | Corpus: SE60 39 tests, SE177 37, SE220 34, SE289 35 (each lane). Core's own tests: 6 (3 in `compiler`, 3 in `integration`), every one reaching all four sites |
| F2 on the database lane | **11 tests:** `ExecuteFrameTest` ×8, `TaggedListProgramTest` ×1 (`runner_tests_exec_judge_database`), `ResolveDeepEmptinessProbeProgramTest#classRootedFrameRead` (`resolver_judge_database`), and `BodyRouterParityTest` ×1 (compatibility) |
| F14, restricted to "is not judged by this runner" | **0** |

### a. A1 again: the flip on `ExecuteOptions.NONE` alone

**The change** (`r2a-none-alone-and-pair-probe.patch.txt`):
- `NONE` is `new ExecuteOptions(...).withJudgeMode(BOTH)`; `recording()` is untouched.
- A probe in `IsolatedRun.run` logs every pair that ran both judges (`[spike-pair]`, with the database), and every
  `JudgesDisagree` (`[spike-disagree]`).

**Run 1:** every `runner_tests_*` lane with its `_judge_database` and `_judge_both` twins;
`//compatibility/test-runner:tests_as_legend_engine`, `:tests_integration_h2`, `:tests_integration_sqlite`;
`//spec:corpus_duckdb`, `:corpus_h2`; `//pct:pct_channel_b`. **52 targets: 46 pass, 6 fail.**

**Run 2:** `runner_tests_integration_{h2,sqlite}` with `-Dlegend.test.judge=BOTH` (`JAVA_TOOL_OPTIONS`): h2 fails,
sqlite passes.

- **The corpus and PCT channel B, legend-pure's edition, pass unchanged.** Corpus: DuckDB `pass=2207 fail=276`, H2 `pass=2079 fail=410`. PCT B pure: every suite passes. Their doors build from `recording()`, which is untouched.
- **The compatibility lanes fail where their tests use `NONE`:**
  - `tests_as_legend_engine`: 27 compatibility-door refusals of BOTH, 1 print side;
  - legend-engine projects' own tests through `EngineProjectAudience` (which starts from `NONE`): `ServiceTestProvisionKeyTest` ×2 and the matrix's SERVICE cells;
  - `BodyRouterParityTest` ×2 (the plan read).
- **Every disagreement, by body and database** (`r2a-disagreements.tsv`):

| Database | Test | Body (pin) | Class |
|---|---|---|---|
| SQLite | `AssertBarTest#eachBodyIsOneOutcomeUnderEveryJudgeOnEachDatabase` | three date-time bodies, minute / second / subsecond (`:665`, `:667`, `:669`) | **A product bug: the database judge is wrong.** SQLite's date-time comparison; the test calls them "WRONG VERDICTS". SQLite is out of the equality work by the user's word |
| SQLite | `AssertBarTest#instancesAreComparedByTheirKeysOrTheirIdentity` | `assertEquals(pair(1, 1.50D), pair(1, 1.5D))` (`:1028-1029`) | A product bug (the database judge), as H2's |
| H2 | the same | the same (`:1028-1029`) | **A product bug:** "the PRODUCT's pair(1, 1.50D) == pair(1, 1.5D) answers false there" (a named gap, burndown A5) |
| H2 | `AssertBarTest#theLastFamiliesAreTypedOrRefusedByName` | `{|assertEquals(list([1, 2]), list([1, 2]))}` and its `[2, 1]` twin (`:1249`, `:1251`) | **A product bug in lite's H2 dialect, on the HOST's side.** The host side's statement writes `CAST(NULL AS BIGINT[*][])`, which H2 refuses ("Syntax error"). The database judge answers. Not in the audit's list: the 6th and 7th disagreements |

- **Not one disagreement is unpinned or unclassed.** The audit's point holds, though: the pins match `JudgesDisagree` by
  class name, so a change in WHICH assert disagrees would still pass.
- **Under BOTH on H2, `runner_tests_integration_h2` fails 2:** `RelationCellsSortTest` (`LIST_FILTER reached a dialect
  without a list encoding`). This is **a database lite cannot judge on yet: H2's lists** (AGENTS mistake 12: lite's H2
  dialect does not write it yet). The host passes it, the database judge cannot plan it. It is not a disagreement:
  the run fails before the pair compares.
- **Pairs that ran: 3,765** (the table above). `ladder` and `executionplan` ran none, so their "passes under BOTH" in
  round 1 compared nothing (the audit's A1.4: holds).

### b. The A2 probes on the judge lanes (F2)

**Run** (`r2b-fallback-probes.patch.txt`, log only): `//core:core_tests //test-runner:runner_tests`, the 7
`_judge_database` and 7 `_judge_both` lanes, `//compatibility/test-runner:tests //pct:pct_duckdb //pct:pct_channel_b //spec:corpus_duckdb //spec:corpus_h2`. **79 of 79 pass.**

**F2's reach is 11 tests, not 1.** On `runner_tests_exec_judge_database`:
- `ExecuteFrameTest`: `envelopeAliasSize`, `executeInResultPosition`, `letBoundQueryLambda`, `relationRootAtOneIsLoud`,
  `relationRootAtZeroCollapses`, `relationRootComposes`, `relationRootOpsOverAtZero`, `relationRootValues`;
- `TaggedListProgramTest#aTypedRelationsCellsKeepTheRelationsOrder`.

On `resolver_judge_database`: `ResolveDeepEmptinessProbeProgramTest#classRootedFrameRead`. Plus the compatibility test
already known. None on the BOTH lanes (`planIsolated` returns the host plan for an assert-less body first).

**What they need:** a product meaning. The database judge's planner should plan a frame program's answer as the host's
does, since the program judges nothing. Otherwise, a ruled refusal on the DATABASE lane. Refusing F2 today would turn
these 10 lite tests red on CI's Linux lane.

### c. The new probes

- **F1's bypassing entries.**
  - **Pre-planned: 1,582 corpus bodies (DuckDB), 1,578 (H2).** These are `EdgeJudgedPlans`' carried reads of an
    SQL-text assert (`EdgeJudgedPlans.java:50-57`): the side is planned on the judge's road
    (`JudgePlans.plannedSide`) before `HostSides` sees it. It is the referee's rows, the door's assert recognised at
    the door (the user's C1 and C4, 2026-12-04). They are ruled, but each is a side the product does not plan, as F1's
    causes are. Belongs to piece 3 (the referee).
  - **Not written: PCT B 22 in each edition, corpus 2, compatibility 13, runner 4.** These are branch sides and an
    `assertError`'s inner assert (`HostAsserts.java:255-265, 410, 462`).
- **F1's causes counted in full, not first-match** (`[spike-F1all]`). Of the bodies with a kept side, those with more
  than one cause:
  - corpus 175 (H2 174): every one is print + graph;
  - runner 3 (frame run + message join);
  - compatibility 3.
  - PCT: 0.
  - So the first-match floors were exact except print over graph (counted as print) and those 3. Instances: corpus
    447 (H2 446); PCT B 172 in each edition.
- **The four `StatementEffects` sites,** each "an un-typeable callee ... does not decide on it":
  - **Callers, by hits:** `planner.QueryDoor$Scan#kinds` (SE60 300, SE177 300, SE220 167: THE PRODUCT'S QUERY DOOR);
    `resolver.StagedRows#refuseLetsTheWritesChange` (SE289 54, product); `TypedQuery#writes` (SE289 6, product).
  - Test-runner callers: `ProgramFacts#of` (SE60 254, SE177 44), `BodyClass#assertProgram`/`#writesAStore`/`#frameProgram`,
    `TestKinds#eagerReads`, `BodyKinds#of`, `BodyDriver#helperAssertRoot`, `HostSides#readsAnEffect`.
  - **Tests reached:**
    - corpus 39 / 37 / 34 / 35 tests a lane (SE60 / 177 / 220 / 289);
    - **the core's OWN product tests: 6**, every one at all four sites:
      `MultiplicityStrictnessTest#declaredReturnCountMismatchRejects`, `#declaredReturnStricterThanBodyRejects`,
      `VarianceD4Test#unsoundDirectionRejected`, `UserFunctionIntegrationTest$ErrorCases#testReturnTypeMismatchThrows`,
      `$QueryReturning#testClassReturnWrongClassRejected`, `#testReturnTypeMismatchRejected`. Each of these expects the
      query to be REJECTED (a callee whose declared type its body breaks). The product's door scans past the callee
      it cannot type, and the rejection comes later, at the type-check.
  - **What it needs:** in the product, a refusal by name where the scan meets an un-typeable callee (the six core
    tests already expect a refusal, so it moves no answer there: S). On the corpus, lazy typing, as F9a/F9b.
- **F14 restricted to "is not judged by this runner": 0 hits.** No suite run reaches it.

### d. F1's print and graph split

Recounted with every cause (`F1all`). Per lane:
- **graph only: corpus 9 (each lane), PCT 0, compatibility 2;**
- **print over graph: corpus 175 (H2 174);**
- print only: corpus 605, PCT B pure 423, compatibility 15.

These are the same numbers as the split above (`0e4b098c`).

### The audit's points

| # | Point | Now |
|---|---|---|
| 1 | A1's flip changed the constructor `recording()` uses | **Fixed:** round 2 flips `NONE` alone. The corpus and PCT B pure pass. Compatibility tests that start from `NONE` (and `EngineProjectAudience`) are still refused: they must name HOST, MAIN code included (`EngineProjectAudience.java:49-54`) |
| 2 | "The judges never disagree" holds on DuckDB only | **Holds (the audit is right).** 7 pinned disagreements: SQLite 4, H2 3 (2 of them new to the audit's list, `:1249`, `:1251`). `runner_tests_integration_h2` under BOTH meets H2's missing list encoding, a database lite cannot judge on yet. The pins match the class name only: **still open** |
| 3 | BOTH plans the host only for an assert-less body; pairs not counted; `InstanceIdentityTest:164` | **Fixed for the count:** 3,765 pairs, by lane and database. `ladder`/`executionplan` ran 0 pairs. **Still open:** `InstanceIdentityTest:164`'s `assertThrows(Exception.class)` would swallow a disagreement (not changed: measure only) |
| 4 | F2 not measured on the database lanes | **Fixed:** 11 tests (10 lite, 1 compatibility) |
| 5 | F1 undercounts | **Fixed:** the bypass entries (pre-planned 1,582 corpus bodies, the referee's carried reads; not written: 22 PCT B, 2 corpus) and the causes in full |
| 6 | F9 misses `StatementEffects`' four sites in product code | **Fixed:** measured. Product callers are `QueryDoor$Scan#kinds`, `StagedRows`, `TypedQuery#writes`. 6 core product tests and about 37 corpus tests a lane |
| 7 | F14's probe catches every `Skip` | **Fixed:** restricted, 0 hits |

## Round 3 (2026-12-06), after the audit of round 2 (`AUDIT-ROUND2.md` on `claude/c07-wip-z7trsb`)

**Measure only, on `88ad08d1`.** Everything is in `round3/`:
- **every target's log**, not only the probed ones: `logs-R1-R6.tar.gz` (one `test.log` per target, plus each run's Bazel output);
- each run's target list and summary (`R*.targets.txt`, `R*.summary.txt`, `run-status.txt`);
- the two patches;
- `item1_outcomes.py`, which recomputes item 1's table from the logs.

**Runs:**

| Run | What | Result |
|---|---|---|
| R1 | `//test-runner:runner_tests`, `runner_tests_integration_{h2,sqlite}`, the 7 `_judge_both` lanes, PCT B lite on DuckDB (BOTH, its default), `//compatibility/test-runner:{stress_suites,stress_suites_h2,tests_integration_h2,tests_integration_sqlite,tests}` | 30 of 30 pass |
| R2 | `runner_tests_integration_{h2,sqlite}` under `-Dlegend.test.judge=BOTH` | h2 fails 2 |
| R3 | PCT B lite on DuckDB under `-Dpct.channelb.judge=HOST` | 5 of 5 pass |
| R4 | `//pct:pct_channel_b_h2_relation` at lite's door (`-Dlegend.harness.door=lite`), BOTH | fails |
| R5 | the same, HOST | fails |
| R6 | item 2's patch: `tests_as_legend_engine`, `tests_integration_{h2,sqlite}` | 2 of 3 pass |

### The numbers first

| Item | Measure |
|---|---|
| 1. Lite-door bodies whose outcome under BOTH differs from HOST's | **55 of 1,171** (test, body, database) triples run under both judges: **DuckDB 6, H2 36, SQLite 13**. By class: the database judge refuses at planning because lite's dialect has no list encoding, H2 27 and SQLite 3; a tagged list reached the renderer, 3 on each database (9); UNJUDGED in database mode, 2 on each (6); **JudgesDisagree 7** (H2 3, SQLite 4: round 2's seven); the database planner refuses an assert, 2 (DuckDB 1, H2 1); SQLite's exact decimal, 1 |
| 1. `planIsolated`'s host-alone returns | **no-verdicts: 72 plannings; host-plan-not-HOST: 0; db-plan-not-DATABASE: 0** |
| 1. PCT B lite, DuckDB | **BOTH and HOST identical** on every suite: the same ERROR rows (13 / 7 / 30 / 9 / 0) |
| 2. NONE flipped, `EngineProjectAudience` naming HOST without `NONE`, 13 test sites naming HOST | `tests_integration_h2` and `_sqlite` **pass**; `tests_as_legend_engine` fails **2**, `BodyRouterParityTest#graphFramePrograms` ×2, from **one more test site, `BodyRouterParityTest.java:2479`** |
| 3. `BIGINT[*][]` | Lite writes **`CAST(NULL AS BIGINT[])`**; `[*]` is H2's error-position marker in its message |
| 4. PCT B lite on H2 | **Blocked by the harness:** 431 of 469 (BOTH) and 436 (HOST) are refused, "the session's database does not have the settings the plan's target declares" |
| 5. F14 on the service-test lanes | **36 service tests on each stress lane** (`stress_suites`, `stress_suites_h2`): every one an `EqualTo` (a spec value) assertion SKIPPED |

### 1. Every body whose outcome under BOTH differs from HOST's

**Method.** A print-only probe in the test door's helper (`testing.Program.run`, the road `AssertBarTest` and every
`Program` test take) logged each body's judge, database, test, body text and outcome: pass, or the exception's class
and message. Two more probes went in `TestPlanner.planIsolated`: its host-alone returns, and the database judge's
refusal at planning. Run under HOST and under BOTH (R1 and R2), as a test loops the judges itself or its lane sets them.
`item1-differing-bodies.tsv` lists all 55 with both outcomes.

**The 55, by class** (each row: database, count):

| Class | DuckDB | H2 | SQLite | What BOTH answers instead of the host's verdict |
|---|---|---|---|---|
| **The two judges disagree** (round 2's seven, all pinned) | 0 | 3 | 4 | `JudgesDisagree`. The database judge is wrong on SQLite's date-times and on both databases' Pairs. The host is wrong on H2's `list([1, 2])` ×2 (item 3) |
| The database judge refuses at planning: **lite's dialect has no list encoding** (`LIST_FILTER`, `LIST_GET`, `LIST_TRANSFORM`, `LIST_SORT`, `hasSameElements` over a row's values) | 0 | 27 | 3 | A `DialectCapability` refusal. **A database lite cannot judge on yet** (AGENTS mistake 12: lite's H2 dialect does not write it yet). On SQLite, `hasSameElements` ×3 |
| A tagged (mixed) list reached the renderer: `assertSize`/`assertNotSize` over a mixed project | 3 | 3 | 3 | `DialectCapability`. **The 3 on DuckDB are the audit's 4 DuckDB bodies, less one** |
| UNJUDGED in database mode: `assertEquals(execute(...)->...)` (kind gate: non-primitive), and `assertNotContains(..., fromJson()->cast(@Any))` (a Variant membership) | 2 | 2 | 2 | `AssertFailed: ... UNJUDGED` raised at planning (`DatabaseJudge.java:528-531`) |
| The database planner refuses an assert | 1 | 1 | 0 | DuckDB: `assertError` over an assert whose message raises. H2: `assertEq` over two maps (eq is identity) |
| SQLite holds no exact decimal | 0 | 0 | 1 | `assertEqWithinTolerance(1.0D, 1.05D, 0.1D)` refused |
| **Total** | **6** | **36** | **13** | |

What it says:
- **Under a BOTH default, 48 of the 55 move from the host's verdict (pass or AssertFailed) to a refusal by name,** and 7 to `JudgesDisagree`.
- **On DuckDB, 6 bodies move:** 3 tagged lists, 2 UNJUDGED, 1 `assertError`.
- The rest are H2 and SQLite: lite's list encoding on H2 (27) is most of it.
- In 5 of H2's rows the HOST itself fails too: `MAP_FROM_ENTRIES` ×3, and the list syntax error ×2 of item 3.

**The host-alone returns.**
- All 72 are bodies without verdicts: `TaggedListProgramTest` 22, `BodyRouterParityTest` 12, `ExecuteInDbDuckDbTest`
  10, `ExecuteFrameTest` 7, `InstanceIdentityTest` 5, `ExecuteInDbProbeCountTest` 5, ...
- Neither other return (host plan not HOST, database plan not DATABASE) fired.
- These bodies run one plan under BOTH, so their outcome cannot differ, and nothing compares them.

**PCT channel B, lite's edition, DuckDB:** HOST (R3) and BOTH (R1) give the same census and the same ERROR rows on all
five suites, so no PCT body moves.

### 2. HOST named for compatibility's own uses

**The patch** (`r3b-host-named.patch.txt`):
- `NONE` is flipped to BOTH.
- `EngineProjectAudience.options` builds its options with the three-argument constructor and names HOST, so it
  never starts from `NONE` (main code).
- 13 test-code sites name HOST: `ExecuteInDbDuckDbEdgeTest:29`, `AssertErrorNativeTest:51`, `UpstreamTiesTest:346`,
  `DatabaseHalfDe5Test:58`, `BodyRouterParityTest:1317, 1680`, `UpstreamDdlTextsTest:135`,
  `UpstreamPrintsTest:588, 597, 683`, `HookRulingTest:143, 187`, `MixedRunRefusalTest:46`.

**R6:** `tests_integration_h2` PASSED, `tests_integration_sqlite` PASSED. `tests_as_legend_engine` fails only
`BodyRouterParityTest#graphFramePrograms` ×2 (h2, duckdb), from `BodyRouterParityTest.java:2479`
(`UPSTREAMS.dressed(ExecuteOptions.NONE, Harness.CORPUS)`, which `dressed` then limits to HOST).

**What is left:** that one site (a 14th test site). With it, nothing else in these lanes depends on `NONE` being HOST.

### 3. Where `BIGINT[*][]` comes from

- The side's padding is `new SqlExpr.Cast(new SqlExpr.NullLit(), o.type(), SqlExpr.Reason.SLOT)`
  (`test-runner/.../testplan/HostSideBatch.java:217-218`). `o.type()` is the list side's `SqlType.Array(BIGINT)`.
- H2's cast arm spells the type through `AnsiSqlRenderer.castTypeName` (`core/.../sql/dialect/AnsiSqlRenderer.java:2164-2170`). Its
  `Array` arm calls `arrayTypeName(castTypeName(element))`, the ANSI `element + "[]"` (`:2180-2182`).
- `H2.java` does not override `arrayTypeName`; BigQuery, ClickHouse and Databricks do (grep). So lite writes
  `CAST(NULL AS BIGINT[])`.
- H2 2.x spells an array type `BIGINT ARRAY`, so it rejects the text. Its message marks the parse position with `[*]`:
  `BIGINT[*][]`. The `[*]` is H2's marker, which is why no `[*` exists in lite's source (the audit's grep).
- **A product bug in lite's H2 dialect:** the missing `arrayTypeName` override. It is reached here by the host judge's
  batched statement.
- Whether a product query reaches a cast to an array type on H2 is NOT measured.

### 4. PCT channel B, lite's edition, on H2

- **Not measurable on the existing lane.**
  - `//pct:pct_channel_b_h2_relation` opens H2 with legend-engine's session settings
    (`DEFAULT_NULL_ORDERING=HIGH, MODE=LEGACY`).
  - Lite's door plans its target with the product's settings, so exec refuses by name: 431 of 469 under BOTH, 436
    under HOST, "the session's database does not have the settings the plan's target declares".
  - The 5 `JudgesDisagree` under BOTH (`over::testRows_InvalidWindowFrameBoundary`, its `testRange_` twin, `reduce`'s
    two, `composition::testVariantColumn_modelOutputNotSupported`) are the same refusal in the database half, not
    verdicts.
- **What a real lane needs:** a lite H2 lane whose session opens the product's settings (S, a harness change).
- **Postgres: not attempted.** It needs the embedded server run unprivileged (`tools/postgres/as_unprivileged.sh`), and a
  lite lane of its own for the same reason.

### 5. F14 on the service-test lanes

- **The stress suites run legend-engine projects' service tests** (`StressSuites`, through `ServiceTestRunner`), unlike
  `tests_integration_*`.
- Restricted to "is not judged by this runner", **F14 fires on 36 service tests on each lane**, every one
  an `EqualTo` (a spec value) assertion: `stress::VGN_CountName`, `stress::TXI_All`, `TXE_All`, `TXB_All`,
  `TM_TradeEmpty`, ... (one assertion each). Both lanes PASSED, with these SKIPPED.
- The runner's other skips are design limits, not unjudged kinds: provisioning that spans several stores 20,
  a multi-execution service 4.
- **What they need:** a product meaning (an `EqualTo` judged by the product's comparison), or each reported as
  refused, not skipped. Refusing them turns 36 SKIPPED into FAIL on both stress lanes.

## Round 4 (2026-12-06), after the audit of round 3 (`AUDIT-ROUND3.md` on `claude/c07-wip-z7trsb`)

**Tenet 5 of the six:** two judges in the product, the host alone in compatibility. Measure only, on `88ad08d1`.

Everything is in `round4/`:
- **every target's log for both runs**: `logs-B0-F1.tar.gz`, one `test.log` per test target and each run's Bazel output;
- the target lists, summaries and `run-status.txt`;
- the two patches;
- `moves.py`, which recomputes the moves from the logs;
- its output `moves.tsv`, `item3.tsv` and `f1-failures.tsv`.

### What was changed (`r4-flip.patch.txt`) and run

The product's three defaults are flipped to BOTH:
- `ExecuteOptions.NONE`;
- `testing.Program.laneJudge()`'s default;
- `PureTestRunner.java:127`, users' own tests. It takes `NONE`, so it follows the first flip.

The compatibility doors stay on HOST, named:
- `EngineProjectAudience` builds its options with the three-argument constructor and names HOST;
- `recording()` and that constructor are untouched (they hard-code HOST).

Test sites that rely on HOST name it: round 3's 13, plus `BodyRouterParityTest.java:2479`,
`HostOnlyCompatibilityTest.java:84` and `AssertBarTest.java:1621` and `:1624`.

The harness's `PctBackend.connect` opens a lite door's session with the product's own settings (`PlanStyle.PRODUCT`),
so channel B of lite's door on H2 is a real lane.

The probes (`r4-probes.patch.txt`, in both runs) log:
- every `testing.Program` body's judge, database and outcome;
- `planIsolated`'s host-alone returns and the database judge's refusals at planning;
- every isolated pair and `JudgesDisagree`;
- `TestPlanner.plan`'s judge for every body, any road.

| Run | Targets | Result |
|---|---|---|
| B0 (main's defaults) | `//test-runner:runner_tests`, `runner_tests_integration_{h2,sqlite}`, `//compatibility/test-runner:{tests,tests_as_legend_engine,tests_integration_h2,tests_integration_sqlite}` | 17 of 17 pass |
| F1 (flipped) | the same, plus `//core:core_tests`, `//pct:pct_duckdb_lite` (channel A) and `//pct:pct_channel_b` (channel B, lite and pure, DuckDB) | 59 targets: 54 pass, 5 fail |
| F1, SQLite | `//pct:pct_sqlite`, `//pct:pct_channel_b_sqlite` at lite's door | 10 fail (the lanes' ledgers are legend-pure's) |
| F1, H2 | `//pct:pct_channel_b_h2` at lite's door, with lite's settings | 1 fails (ledger) |
| F1, Postgres | `//pct:pct_postgres`, `//pct:pct_channel_b_postgres` at lite's door, run unprivileged (`tools/postgres/as_unprivileged.sh ubuntu`) | 2 pass, 8 fail (ledger) |

### 1. What the flip moves, excluding tests that name their own judge

**Method.**
- A body follows a default when its judge in F1 differs from its judge in B0. A test naming its own judge plans the
  same judge in both runs, so it is excluded.
- A move is a body that follows a default and answers differently.
- Counted from `testing.Program`'s body probe (`moves.py`); test-level outcomes from JUnit.

**Results:**
- **Bodies seen in both runs: 1,295.** Of them, **183 follow a default** (HOST in B0, BOTH in F1).
- **3 move:**
  - **DuckDB, `JudgeJsonTest#theDoorCleansTheStrayQuote`.** The body is
    `assertJsonStringsEqual('[{"id":2},' + ' {"id":3}]"', ...)`. B0's host raises `IllegalStateException: golden JSON
    does not parse`. F1's database judge refuses at planning: `UNJUDGED in database mode — json golden is not one
    literal`. **Both fail.** The failure changes kind, from the host's parse error to the database judge's refusal by
    name. The test still passes.
  - **H2, `RelationCellsSortTest#cellsSortNumbersThenDates`** (B0 pass) and **`#cellsOutOfOrderFail`** (B0
    AssertFailed, as its test expects). F1: `DialectCapability: LIST_FILTER reached a dialect without a list
    encoding`. **A database lite cannot judge on yet: lite's H2 dialect does not write a list filter** (AGENTS
    mistake 12). Both JUnit tests fail.
- **By test, on every road** (`TestPlanner.plan`'s probe): 251 test methods plan a body in both runs, and **94 change
  judge** (HOST to BOTH). That includes `PureTestRunnerTest#discoversAndRunsAUsersTests`, the users'-tests default,
  which passes under BOTH.
- **Of lite's own door, 92 of the 94 pass unchanged; the 2 `RelationCellsSortTest` tests fail on H2.**
- **The other F1 failures are compatibility tests that still lean on a lite default** (20 in `:tests` and the same 20
  in `:tests_as_legend_engine`; 2 in each integration lane):
  - The edge's test helper `compatibility/test-runner/src/test/java/com/legend/testing/EdgeProgram.java:53` builds its door's options from `Program.defaults()`, which is `laneJudge()`, now BOTH. The compatibility door then refuses BOTH by name.
  - The same holds for `AssertVerdictSpliceTest.java:132` (`Program.defaults()`) and `:183` (`laneJudge()`).
  - Tests failing on this: `AssertVerdictSpliceTest` (12 methods), and through `EdgeProgram`: `RelationToOneGuardEdgeTest`, `DeclaredQuotedTableH2Test`, `ToOneLaneEdgeTest`, `TaggedListEdgeTest`, `ProductStatementsEdgeTest`, `MultiplicityStrictnessEdgeTest`.
  - These are **three more test-code sites to name HOST**. They are not moves of an answer: each is the compatibility door's refusal of BOTH (tenet 5).
- **PCT moves nothing, by construction and by measure:**
  - Channel A never reaches the test planner: 0 plannings logged on `pct_duckdb_lite`, `pct_sqlite` and `pct_postgres`.
  - Channel B at lite's door names BOTH itself (the LITE door's own judge, `HarnessDoor.java:44-46`).
  - F1's lite channel B on DuckDB has the same census as round 3's R1: ERROR 13 / 7 / 30 / 9 / 0.
- **`//core:core_tests`:** passes under F1 (it cannot reach the test runner).

**Wording that survives the audit:** "Flipping the product's three defaults to BOTH, with the compatibility doors
naming HOST, moves 3 of 183 bodies that follow a default:
- 2 to a refusal by name on H2 (lite's H2 dialect has no list filter);
- 1 from one failure to another on DuckDB.

It leaves 3 more test-code sites to name HOST (`EdgeProgram.java:53`, `AssertVerdictSpliceTest.java:132` and `:183`)."

### 2. The lanes that use a default, with lite's channel B on four databases (all under BOTH)

| Lane, lite's door, channel B | PASS / ERROR | Isolated pairs that ran both judges | Database judge cannot plan (`r3-dbrefused`) | Real `JudgesDisagree` |
|---|---|---|---|---|
| DuckDB | 1,190 / 59 (13 + 7 + 30 + 9 + 0) | 1,232 | 0 | 0 |
| SQLite | 1,177 / 72 | 1,224 | 0 | 2 |
| H2 (with lite's settings) | Relation only: 406 / 63 | 436 | 5 | 0 |
| Postgres | 1,155 / 94 | 1,207 | 13 | 11 |

Channel A at lite's door, by its own ledgers, which are legend-pure's lanes' ledgers (not judged by a judge):
- DuckDB: 1,249 of 1,249 pass;
- SQLite: 56 fail;
- Postgres: 23 fail.

### 3. Where the database judge cannot plan, apart from real disagreements (`item3.tsv`)

**Database judge cannot plan, so BOTH refuses (36 distinct bodies over the runs):**
- **PCT channel B, lite, H2: 5**, every one `LIST_GET reached a dialect without a list encoding`:
  `project::testSimpleProject`, `testSimpleProjectList`, `testSimpleProjectWithEmpty`,
  `composition::testFilterPostProject`, `testCoalesceInPreFilter`.
- **PCT channel B, lite, Postgres: 13:**
  - `LIST_ZIP reached Postgres: collections over the jsonb carrier` ×6 (`put::testPut_*` ×3, `putAll::*` ×3);
  - `a list transform of unknown result type reached Postgres` ×4 (`eq::testEqVarIdentity`, `testEqNonPrimitive`,
    `equal::testEqualVarIdentity`, `testEqualNonPrimitive`);
  - `LIST_LENGTH over Bottom[]` ×2 (`drop::testDropNegativeOnEmptyList`, `take::testTakeNegativeOnEmptyList`);
  - `a string holding NUL reached Postgres` ×1 (`char::testEmptyChar`).
- **The test runner, F1: 14 in `AssertBarTest`** (it names its judges itself), 2 in `RelationCellsSortTest` (H2,
  `LIST_FILTER`), and 1 each in the compatibility `:tests` and `:tests_as_legend_engine`.

**Real `JudgesDisagree` (17 distinct):**
- **The test runner: 4 distinct pairs, round 2's pinned seven** (each `AssertBarTest` method once here): SQLite's
  date-times, both databases' Pairs, H2's host-side list syntax.
- **PCT channel B, lite, SQLite: 2.** `plus::testLargePlus` and `times::testLargeTimes`. The host raises "an integer
  past 64 bits has no SQLite value"; the database judge holds. **An unruled difference:** the database judge passes a
  value SQLite cannot hold.
- **PCT channel B, lite, Postgres: 11:**
  - **The database judge wrong, a product bug in lite's Postgres SQL, 6:**
    - `ERROR: function min(jsonb) does not exist` ×4 (`first::testFirstComplex`, `find::testFindInstance`,
      `testFindUsingVarForFunction`, `head::testHeadComplex`);
    - `ERROR: UNION types text and character varying cannot be matched` ×2 (`hashCode::testHashCode`,
      `parseDate::testParseDateTypes`).
  - **An unruled difference, 5:** `testAdjustBy{Months,Weeks,Days,Hours,Minutes}BigNumber`. The host's statement
    raises Postgres's date or time-zone range error, (D) the database cannot represent it; the database judge holds.
    The database judge should raise the same range error and does not.

### 4. F14 per lane (round 3's logs)

Each stress lane (`stress_suites`, `stress_suites_h2`) has:
- **36** `EqualTo` (spec value) assertions SKIPPED: F14;
- **10** provisioning-spans-several-stores skips;
- **2** multi-execution-service skips.

Round 3's "20 and 4" were the two lanes summed. `tests` and `tests_integration_{h2,sqlite}`: 0 F14.
