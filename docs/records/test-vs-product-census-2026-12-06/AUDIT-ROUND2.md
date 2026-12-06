> Independent audit of the test-vs-product spikes' round 2 (f2508902 on claude/spike-test-product-f4703r), recounted from the committed logs at main 88ad08d1. By a subagent of the orchestrator, 2026-12-06; no Bazel run. Corrections: a BOTH default turns about 38 pinned bodies (4 on DuckDB) from a host verdict into a refusal at planning; in the H2 list case the HOST judge fails (its batched statement, HostSideBatch:218); a refusal inside StatementEffects would fail 20 passing DuckDB corpus tests (toPostgresModel testConvert*), and 5 core tests match its message text.

# Independent audit: test-vs-product spikes, round 2 (2026-12-06)

Read-only. Code read at `88ad08d1`. Round 2 is `SPIKES.md` § "Round 2" on `origin/claude/spike-test-product-f4703r` at `f2508902`. Its logs, patches, scripts and TSVs are in `round2/`. Every number below was recounted from the committed logs with the branch's own `count_spikes.py` and with independent greps. Nothing was run with Bazel.

Paths: R = `docs/records/test-vs-product-census-2026-12-06/round2/`; r2a logs = `r2a-logs.tar.gz:logs1/`; r2b logs = `r2b-logs.tar.gz:logs/`.

## Claim 1: 3,765 isolated pairs ran both judges (DuckDB 2,568, SQLite 622, H2 575). **HOLDS WITH CONDITIONS**

**The recount matches exactly.**
- `count_spikes.py logs1 pairs` reproduces `r2a-pairs.tsv` line for line: 3,765 in all; DuckDB 2,568, SQLite 622, H2 575.
- The per-lane breakdown in SPIKES.md matches. testplan 374+161+205 = 740 on the host lane and 740 on the database lane; 385+161+205 = 751 on the both lane. PCT B lite 341+130+469+199+93 = 1,232. root 61 / 61 / 75. testexec 3 / 3 / 22. exec 7 / 7 / 12. catalogpreload 7. test 2. integration 2 / 2 / 6. integration_h2 BOTH 4, integration_sqlite BOTH 6. tests_as_legend_engine 22 (17 DuckDB, 4 H2, 1 SQLite).

**Conditions:**
- **What is counted.** The number counts runs of `IsolatedRun.run` that reached `conclude`. The probe sits after both `runAlone` calls (patch `r2a-none-alone-and-pair-probe.patch.txt`). It does not count distinct bodies.
  - The same bodies are counted once per lane. All 740 testplan pairs on each of the three lanes are `AssertBarTest`. The host-lane log has 37 distinct (database, test) keys.
- **Most pairs are not caused by the flip.** Tests name BOTH themselves:
  - `AssertBarTest` loops over `JUDGES` (`AssertBarTest.java:676-681`, `:1040-1045`).
  - PCT B's lite door defaults to BOTH (`HarnessDoor.java:44-46`: `LITE(..., EnumSet.allOf(JudgeMode.class), JudgeMode.BOTH)`), and `ChannelB.java:498` sets it explicitly.
  - The lanes' `Program` tests read `-Dlegend.test.judge`, whose default is HOST, not `NONE` (`test-runner/src/test/java/com/legend/testing/Program.java:70-71`).
  - On every package, the host and `_judge_database` lanes show equal counts. The `_judge_both` surplus (testplan +11, root +14, testexec +19, exec +5, integration +4) comes from the lane property, not from `NONE`.
  - Only these pairs follow from the `NONE` flip: `catalogpreload` 7 (`CatalogPreloadTest`, which uses `NONE` directly), `test` 2 (`PureTestRunnerTest#discoversAndRunsAUsersTests`, the runner's default constructor), and the 22 compatibility pairs.
- **10 of the 22 compatibility pairs did not judge on both sides.** The database half was refused at its run's start: "IllegalArgumentException: a compatibility door's hearing (compat.AppealRun) opened on a test plan the DATABASE judge planned" (r2a `compatibility__test-runner__tests_as_legend_engine.log`, 10 `[spike-disagree]` lines). "Ran both judges" overstates those 10.
- **A body whose database half is refused while it is planned never forms a pair.** `TestPlanner.planIsolated` (`TestPlanner.java:90-111`) plans DATABASE after HOST, and a refusal there throws. Such bodies are not counted (see claim 2).

## Claim 2: 7 distinct disagreements on lite's door, each pinned in AssertBarTest and seen on all 3 lanes. **HOLDS for the count; HOLDS WITH CONDITIONS on classification; the count leaves out two kinds of non-agreement**

**The count holds.** `count_spikes.py disagree` gives the following:

| Database | Test | Lines | Distinct bodies |
|---|---|---|---|
| SQLite | `#eachBodyIsOneOutcomeUnderEveryJudgeOnEachDatabase` | 9 | 3 |
| SQLite | `#instancesAre…` | 3 | 1 |
| H2 | `#instancesAre…` | 3 | 1 |
| H2 | `#theLastFamilies…` | 6 | 2 |

- 7 distinct bodies, each seen once on `runner_tests_testplan`, `_judge_both` and `_judge_database` (7 `[spike-disagree]` lines in each log).
- Bodies against pins:
  - SQLite date-times: bodies at `AssertBarTest.java:637`, `:638`, `:644`; their pins are the gap entries at `:664-669`. SPIKES' `:665`, `:667` and `:669` are the pins' value lines.
  - Pair: `:1028-1029`.
  - H2 lists: `:1249` and `:1251`.
- The H2 list log line does show `CAST(NULL AS BIGINT[*][])` in the host's statement (the `__bs0` / `__h1_0` batch).
- **"Seen on 3 lanes" is not three independent observations.** `AssertBarTest` names its judges itself (`ExecuteOptions.NONE.withJudgeMode(mode)`, `:676-681`), so the same 7 run on every lane, with or without the flip. All 7 were already in the base.

**Classification:**
- **SQLite date-times: database judge wrong.** HOLDS.
  - The host held all three. The database judge failed, including the body where both sides print identically: `expected: 2020-01-01T10:00:00.123456789Z (DateTime, subsecond), actual: …123456789Z (DateTime, subsecond)`.
  - The rule is S399: one instant whatever its written precision, "SQLite's date-time texts included" (`:626-628`). The test's comment calls them "three WRONG VERDICTS" (`:652-657`).
  - Under "a test's verdict is the product's own answer", the database judge's verdict is the product's lowered comparison, so this is a product wrong answer on SQLite. It is out of scope by the user's word.
- **Pair(1, 1.50D) on H2 and SQLite: database judge wrong.** HOLDS.
  - Decimals compare by value (S139). The database compares the Pair's JSON text: `{"second":1.50}` against `{"second":1.5}`.
  - The comments: `:1022-1026` ("A WRONG VERDICT ON H2 … the PRODUCT's … answers false"), and `:1009-1012` for SQLite.
- **H2 `list([1,2])` and `[2,1]`: host judge wrong.** HOLDS that the HOST is the judge that fails: a syntax error on its own statement, while the database judge answers correctly, pass and AssertFailed. The pin agrees (`:1245-1248`: "the host checker's own statement for it is a syntax error on H2 … H2=DataError is the host's").
  - Two conditions on SPIKES' wording "a product bug in lite's H2 dialect":
    - The failing statement is the host judge's batched-sides statement (test runner: `HostSideBatch.java:218` pads the other side's column with `CAST(NULL AS <its type>)`).
    - The type spelling is the product's: the ANSI `T[]` form (`AnsiSqlRenderer.java:2164-2182`), with no `arrayTypeName` override in `H2.java`.
  - The `[*]` in `BIGINT[*][]` was not traced: there is no `[*` in `H2.java` or `AnsiSqlRenderer.java` at `88ad08d1`. Whether any product query reaches the same cast is not measured. Per AGENTS mistake 12, this is lite's H2 dialect, not H2.

**What the count leaves out.** The probe logs every `JudgesDisagree` before rethrowing, so a caught one is still in the log. On the lanes run, no `JudgesDisagree` was swallowed unseen: the only other ones are the 10 below. The probe cannot see these:
1. **10 `JudgesDisagree` on `tests_as_legend_engine`** (DuckDB): `AssertErrorNativeTest` ×9 and `MixedRunRefusalTest#eachStyleWithItsOwnHookRuns`.
   - They are lite's `NONE` options (now BOTH) run with a compatibility edge run, whose `AppealRun` refuses the database half. They are not verdict disagreements.
   - `classify.py` matches "compat.AppealRun" before "judges disagree", so it files all 10 under "compat door refuses BOTH". SPIKES' "27 compatibility-door refusals" includes these 10 `JudgesDisagree`.
2. **The database half refused while being planned, so BOTH's outcome is the refusal and no pair forms:**
   - In the logs: `runner_tests_integration_h2` under BOTH, `RelationCellsSortTest` ×2 (`DialectCapability: LIST_FILTER`). The host answers; SPIKES reports this.
   - Pinned in `AssertBarTest` and invisible to the probe: about 38 (body × database) cases where HOST answers and BOTH equals the database judge's refusal. Among them, 4 on DuckDB:
     - `assertNotContains([1, 2], '1'->fromJson()->cast(@Any))`: HOST pass, BOTH `AssertFailed: … UNJUDGED in database mode` on all three databases (`:1227-1230`; raised at planning, `DatabaseJudge.java:528-531`).
     - The row's cells `assertSize` ×2 and `assertNotSize`: BOTH `DialectCapability: a tagged list reached the renderer` on every database (`:1303-1308`).
   - The rest are H2 or SQLite `DialectCapability` pins: `:658-663`, `:836-840`, `:1013-1016`, `:1032-1034`, `:1073-1077`, `:1137-1138`, `:1268-1272`, `:1280-1281`, `:1314-1315`, `:1324-1332`.
   - These are refusals by name, not disagreements. But under a default of BOTH they **move the answer** a user's test gets, from the host's verdict to the database judge's refusal.
3. `planIsolated` returns the host plan alone, with no comparison, when the database plan's judge is not DATABASE (`TestPlanner.java:97-102`). It also returns the host plan alone for a body with no verdicts (`:92-95`). Neither is counted.
4. `IsolatedRun` does not compare the body's answer (`IsolatedRun.java:104-106`).
5. BOTH was not run on H2 or SQLite for PCT B's lite edition (DuckDB only), nor for the corpus at lite's door.

## Claim 3: the flip on `ExecuteOptions.NONE` alone; corpus unchanged; PCT B pure passes; `tests_as_legend_engine` fails 33 because `EngineProjectAudience` starts from NONE. **HOLDS WITH CONDITIONS**

- **The patch changes `NONE` alone.** HOLDS. `r2a-none-alone-and-pair-probe.patch.txt` changes only `ExecuteOptions.java:37-39` (`… .withJudgeMode(BOTH)`) and adds the probe in `IsolatedRun.run`. `recording()` (`:131-134`) and the three-argument constructor are untouched.
- **The corpus is unchanged.** HOLDS.
  - r2a `corpus_duckdb_host.log:2721` `pass=2207 … fail=276`; `corpus_h2_host.log:2672` `pass=2079 … fail=410`.
  - These equal the fail rosters at `88ad08d1` (276 and 410 lines). `corpus_*_verdict` PASSED (`run1.log`).
  - Zero pairs: the corpus names its judge (`MinimalCorpus.java:359`: `NONE.withJudgeMode(DOOR.judge(null))`). `PureTestRunner` applies it per test (`PureTestRunner.java:315`, `judgedAs(judging)`).
- **PCT B pure passes.** HOLDS: all 5 `pct_channel_b_*` suites at legend-pure's door PASSED. Its options are door-built with an explicit judge (`ChannelB.java:493-502`). PCT B at legend-engine's door was not run.
- **`tests_as_legend_engine` fails 33.** HOLDS (33 failure blocks; `count_spikes.py failures` = `r2a-failures.tsv`). But only **16 of the 33** go through `EngineProjectAudience.options` (main code, `EngineProjectAudience.java:49-55`: `NONE…withJudges(EnumSet.of(HOST))` → `PlanningOptions.java:53-57` refuses BOTH):
  - `EngineProjectAudienceTest` ×3;
  - `EngineJavaPartTest` ×6 (`EngineJavaPartTest.java:42, 68`);
  - `DoorEditionsTest` ×1 (`:118`);
  - through `ServiceTestRunner.java:252/300`: `ServiceTestProvisionKeyTest` ×4, `CreateClassServiceTest` ×1, `DataDeliveryMatrixTest` ×1.

  The other 17 are test code that uses `NONE` itself:
  - `AssertErrorNativeTest` ×9 and `MixedRunRefusalTest` ×1: the `JudgesDisagree` above;
  - `BodyRouterParityTest` ×6 (4 refused; 2 "the form's insert in a script: []", a plan-shape read);
  - `UpstreamPrintsTest` ×1.
- **Not stated as such in SPIKES:** `tests_integration_h2` and `tests_integration_sqlite` also fail, 5 each, from the same main-code cause (`ServiceTestProvisionKeyTest` ×4 and the matrix's SERVICE cells). `runner_tests_testplan` and its two twins fail 2 each, both test code: `AssertBarTest#aComparedJoin…` reads an AGREEMENT plan; `HostOnlyCompatibilityTest` builds `NONE.withJudges(HOST)`.

**Every main-code caller of `ExecuteOptions.NONE` at `88ad08d1`** (`git grep`, `*/src/main/*`):

| # | Site | Effect of the flip |
|---|---|---|
| 1 | `compatibility/test-runner/src/main/java/com/legend/compat/EngineProjectAudience.java:50` | **Refused** (`IllegalArgumentException`) for every legend-engine project test: product by D12, reached by `ServiceTestRunner.java:252` (`planJson`) and `:300` (run) |
| 2 | `test-runner/src/main/java/com/legend/test/PureTestRunner.java:127` (the six-argument constructor's default `judging`) | **Every test of a default-built runner runs BOTH.** `judgedAs(judging)` (`:315`) overrides each audience's own judge. This is the path for users' own Pure tests (the asserts tenet) |
| 3 | `test-runner/src/main/java/com/legend/test/Audience.java:34` (`Audience.PRODUCT`, returned by `TestObserver.NONE`, `TestObserver.java:74`) | Its options become BOTH. Inside `PureTestRunner` this is overridden by `judging`. A caller reading `PRODUCT.options()` directly gets BOTH |
| 4 | `compatibility/test-harness/src/main/java/com/legend/compat/HarnessDoor.java:354` (`Edge.NONE`, the base of the `LITE` door) | `LITE.options` default becomes BOTH. That door allows every judge and already declares BOTH as its default (`:46`), and its callers set the judge explicitly. No change seen. Testonly harness |

No core or server main code reads `NONE` (it cannot reach the test runner).

## Claim 4: F2 reaches 11 tests on the `_judge_database` lanes and the compatibility tests, none on the BOTH lanes. **HOLDS (the BOTH half by code, not by log)**

- `count_spikes.py hits` = `r2b-hits.tsv`. The F2 tests:
  - `runner_tests_exec_judge_database`: `ExecuteFrameTest` ×8 and `TaggedListProgramTest#aTypedRelationsCellsKeepTheRelationsOrder`;
  - `runner_tests_resolver_judge_database`: `ResolveDeepEmptinessProbeProgramTest#classRootedFrameRead`;
  - compatibility `:tests`: `BodyRouterParityTest#aRunsExecutesShareItsId…`, the same test as round 1's.
- That is 11 distinct tests, all DATABASE.
- "None on BOTH" holds by code: `planIsolated` returns the host plan for a body without verdicts before any DATABASE planning (`TestPlanner.java:92-95`). F2's site needs `judgesNothing && mode != HOST` (`:176-177`).
- From the logs it is only partly checkable. The r2b tarball holds only the 36 logs that contain probe lines. `runner_tests_resolver_judge_both`, `resolver`, `ladder`, `executionplan`, every other `core_tests_*` and every `pct_duckdb` suite have no log. SPIKES' "79 of 79 pass" has no run summary committed: NOT CHECKABLE.

## Claim 5: F1's bypassing entries. **HOLDS (one wording error)**

- **Pre-planned.** `count_spikes.py f1b` gives:

  | Suite | Tests |
  |---|---|
  | corpus DuckDB | 1,582 (1,766 hits) |
  | corpus H2 | 1,578 |
  | compatibility | 5 |
  | runner (each testplan lane) | 1 |

  - The only `Ask` built with a `planned` side is `EdgeJudgedPlans.java:56` (the carried reads, planned at `:49-50`). All other constructors pass `null` (`HostSides.java:64-74`; `git grep "new HostSides.Ask"`). So every pre-planned entry is an `EdgeJudgedPlans` carried read. The unit is tests, not hits.
- **Not written.**
  - PCT B legend-pure's edition: 11 + 1 + 5 + 5 = 22; lite's edition: 11 + 1 + 5 + 5 = 22.
  - Corpus 2 per lane (`…inheritance::relational::testGetAll` and `…::union::testGetAll`).
  - Compatibility 13; runner 4.
- **Full causes.** Tests with more than one cause:
  - corpus 175 (H2 174), all `print,graph`;
  - compatibility 3 (`instances,frame-run` ×2 and `print,graph` ×1);
  - runner 3 distinct tests per testplan lane: `AssertBarTest#everyFailureIsItsRecordsSentence`, `#theLastFamiliesAreTypedOrRefusedByName` and `#aGraphsSizeIsItsRootObjectsUnderEveryJudge`;
  - PCT 0.
- **The wording error.** SPIKES says the runner's 3 are "(frame run + message join)". The logs show `instances,frame-run` and `identity(instances),frame-run`. `message-join` never occurs with another cause (1,002 single-cause lines).
- F1all prints inside `writable`, so pre-planned and not-written sides have no cause recorded, by construction.

## Claim 6: StatementEffects' four sites. **HOLDS WITH CONDITIONS; one product caller missing; "a refusal moves no answer" depends on the refusal's wording**

**The probe covers all four sites.** `StatementEffects.java` at `88ad08d1` has exactly four `specs.compile(uc.callee())` calls (`:59`, `:171`, `:214`, `:283`), each under the catch the probe instruments:
- `:60` (`containsEffect`);
- `:177` (`reaches`, which `callsVerdict` also uses, `:131`);
- `:220` (`reachesRunning`);
- `:289` (`writesStore`).

**Callers reached,** by the probe's first frame outside `StatementEffects`:
- Product (core):
  - `QueryDoor$Scan#kinds`: SE60 300, SE177 300, SE220 167;
  - **`QueryDoor$Scan#rawSql`: SE177 6, missing from the claim's list;**
  - `StagedRows#refuseLetsTheWritesChange`: SE289 54;
  - `TypedQuery#writes`: SE289 6.
- Test runner: `ProgramFacts#of`, `HostSides#readsAnEffect`, `BodyClass#{assertProgram,writesAStore,frameProgram,queryProgram,answerRefusal,answered,readsAStore}`, `TestKinds#eagerReads`, `BodyKinds#of` and `BodyDriver#helperAssertRoot`.
- `QueryDoor` is on every product plan: `PlanMaker.java:99` calls `QueryDoor.refuseTestOnly`.

**Callers the runs never reached with an un-typeable callee** (every one would carry a refusal placed inside `StatementEffects`):
- product: `UserCallInliner.java:285, 343` (G½, every road); `GeneratorSplice.java:238, 288, 377, 539`; `LetPlanner.java:256`; `QueryDoor.java:181` (`refuseRawSql`, the test-data generator's routes and `Compiler.java:950`);
- compatibility: `SqlTextAtTheDoor.java:226`; `UpstreamTestBodies.java:341, 1043`.

**Reach:**
- Corpus: SE60 39, SE177 37, SE220 34, SE289 35 per lane, identical on both lanes.
- Core: 6 tests (3 in `core_tests_compiler`, 3 in `core_tests_integration`), each at all four sites.

**"All 6 expect rejection."** HOLDS. **"Would still match a new refusal"**: only if the refusal keeps the type-check's message (and, for one test, a `RuntimeException` type).

| Test | Exception it accepts | What it checks |
|---|---|---|
| `MultiplicityStrictnessTest#declaredReturnStricterThanBodyRejects` (`:78-86`) | any | message contains `"[0..1] is not compatible with [1]"` |
| `#declaredReturnCountMismatchRejects` (`:90-97`) | any | contains `"not compatible"` |
| `VarianceD4Test#unsoundDirectionRejected` (`:41-48`) | any | message non-null only |
| `UserFunctionIntegrationTest$ErrorCases#testReturnTypeMismatchThrows` (`:557-568`) | `RuntimeException` | contains `"return type"` |
| `$QueryReturning#testReturnTypeMismatchRejected` (`:1102-1113`) | any | contains `"declares return type Person but body returns Integer"` |
| `#testClassReturnWrongClassRejected` (`:1117-1132`) | any | contains `"declares return type Person but body returns Firm"` |

- 5 of the 6 match on the type-check's text.
- A refusal by name in the scan's own words (as F1, F9 and F2 were probed: "`[spike-…] refused by name`") would fail those 5.
- Rethrowing, or wrapping with the `TypeInferenceException`'s message kept, would keep them green.

**The corpus moves.** A refusal placed in `StatementEffects` changes corpus answers:
- 35 of the 39 corpus tests per lane reach a site through a product caller (`StagedRows`, `QueryDoor`, `TypedQuery`).
- On DuckDB, 20 of them PASS today: the 20 `toPostgresModel::tests::testConvert*` (checked against `duckdb-{fail,accepted,skipped,unwitnessed}-roster.txt`). On H2 all 39 are on the fail roster.
- SPIKES points the corpus to "lazy typing", but its sentence "a refusal by name … moves no answer" is true only of the 6 core tests.

**For a user's query (not run).**
- What the catch does today (`StatementEffects.java:61-67`): an un-typeable callee is read as "no effect, no assert, no raw SQL". The query goes on.
  - If the callee is live, the inliner or type check rejects it later with its own message: the 6 core tests.
  - If it is only on a dead match arm (the comment's `toPostgresModel` case), the query runs: the 20 PASS corpus tests.
- What a refusal at the scan does: every product door (`PlanMaker.java:99`) would refuse, at planning, any query that reaches a user function with an un-typeable body on any arm, dead arms included.
  - For live callees, it changes only the phase and possibly the message of a rejection that happens anyway.
  - For dead arms, it turns a working query into a refusal.
- Placed inside `StatementEffects`, it would also fire from the inliner (G½), `GeneratorSplice` and `LetPlanner`.

## Claim 7: F14 restricted to unjudged assert kinds: 0 hits. **HOLDS for the suites run**

- The probe matches "is not judged by this runner", the text of all three such skips (`ServiceTestRunner.java:579`, `:590`, `:592`), at the one SKIPPED catch (`:210`).
- No `[spike-F14]` line is in any r2b log. That phrase appears in no log of either round.
- The r2b compatibility run was `:tests` only. `DataDeliveryMatrixTest` ran there; `ServiceTestProvisionKeyTest` did not.
- `tests_as_legend_engine` and `tests_integration_{h2,sqlite}`, where the service tests run, were not probed. Neither was any real legend-engine project, the product path by D12. Zero says nothing about those.

## What must still be measured before a build

1. **Under a BOTH default, count every body whose BOTH outcome differs from HOST,** not only `JudgesDisagree`.
   - Probe a DATABASE planning failure in `planIsolated` (`TestPlanner.java:96`) and the two host-alone returns (`:92-95`, `:97-102`).
   - Run it over lite's tests on DuckDB, H2 and SQLite, and PCT B's lite edition on H2 and Postgres.
   - `AssertBarTest` already pins about 38 such cases, 4 on DuckDB. For a user's test through a default `PureTestRunner` (`PureTestRunner.java:127`, `:315`), each is an answer that moves from the host's verdict to a refusal.
2. **`EngineProjectAudience.options` (main) must name HOST without starting from `NONE`** before any flip of `NONE`, together with the test code that pairs `NONE` with a compatibility edge run (`AssertErrorNativeTest.java:51`, `MixedRunRefusalTest.java:45-46`, `BodyRouterParityTest`, `HostOnlyCompatibilityTest`). Then rerun `tests_as_legend_engine` and `tests_integration_{h2,sqlite}`.
3. **Pin `AssertBarTest`'s `JudgesDisagree` and refusal gaps to their text,** not the class name (`:689`, `wantedOn` `:868-877`, `startsWith`). Still open.
4. **StatementEffects:**
   - decide where the refusal sits: the `QueryDoor` scan only, or every caller;
   - keep the `TypeInferenceException`'s message and type, which 5 core tests match;
   - rerun the corpus with the refusal live: 20 DuckDB PASS tests move;
   - probe a product query that reaches a dead untypeable arm through `UserCallInliner`, `GeneratorSplice` and `LetPlanner`, which no run reached.
5. **F14:** probe `tests_as_legend_engine` and `tests_integration_{h2,sqlite}`.
6. **The H2 list defect:** trace where `BIGINT[*][]` is spelled, and check whether a product query (not the host's batch) can reach it.
7. **Commit r2b's run summary and every target's log,** including the ones without probe lines. "79 of 79 pass", and zero reach on `resolver_judge_both` and the PCT A suites, are not checkable from what is committed.
8. **BOTH not run:** PCT B lite on H2 and Postgres; the corpus at lite's door; PCT channel A; every database beyond DuckDB, H2 and SQLite.

## Anything missed by round 2

- `classify.py` files 10 `JudgesDisagree` as door refusals (first-match on "compat.AppealRun").
- Most of the 3,765 pairs run with or without the flip. The flip itself added about 9 lite pairs (`catalogpreload` 7, `test` 2) and 22 compatibility pairs.
- BOTH turns a host verdict into the database judge's refusal wherever the database judge cannot plan a body. That is an answer move under a default flip, invisible to the pair probe.
- Only 16 of `tests_as_legend_engine`'s 33 failures are `EngineProjectAudience` (main code). The compatibility integration lanes' 5 failures each are not broken out.
- A product caller is missing from the StatementEffects list: `QueryDoor$Scan#rawSql`. The unreached product callers (inliner, `GeneratorSplice`, `LetPlanner`) are not named.
- "A refusal moves no answer" holds for the 6 core tests only if the refusal keeps the type-check's text. It does not hold for the corpus (20 DuckDB PASS).
- The runner's multi-cause tests are instances + frame-run, not "frame run + message join".
- The H2 list failure is the host judge's batch statement. "Lite's H2 dialect" names only where the type is spelled; the `[*]` is untraced.

## Summary

- **Holds:**
  - the pair count (3,765, per lane exact);
  - the 7 disagreements and their pins;
  - the `NONE`-only patch;
  - the corpus unchanged (2207/276, 2079/410) and PCT B pure green;
  - F2's 11 tests;
  - F1's bypasses (1,582 / 1,578 pre-planned, all `EdgeJudgedPlans`' carried reads; 22 + 22 PCT B and 2 corpus not written) and its multi-cause counts (175 / 3 / 3);
  - StatementEffects' four sites and the 6 core tests' rejections;
  - F14 at 0 for the suites run.
- **Conditions:**
  - Pairs count executions, mostly not caused by the flip. 10 of the 22 compatibility pairs had the database half refused.
  - The count leaves out BOTH runs where the database judge refuses at planning: about 38 pinned in `AssertBarTest` (4 on DuckDB) and `RelationCellsSortTest` on H2. Those are answers that move under a BOTH default.
  - Only 16 of the 33 `tests_as_legend_engine` failures are `EngineProjectAudience`.
  - Main-code `NONE` callers that change: `EngineProjectAudience:50` (refused), `PureTestRunner:127` (every test BOTH), `Audience.PRODUCT:34`, and `HarnessDoor:354` (no effect seen).
  - StatementEffects:
    - a product caller is missing (`QueryDoor$Scan#rawSql`);
    - 5 of the 6 core tests match on the type-check's message, so a refusal must keep it;
    - a refusal in `StatementEffects` would move 20 PASS DuckDB corpus tests and would refuse users' queries whose dead arms do not type.
  - SPIKES mislabels the runner's multi-cause tests.
- **Not checkable:** r2b's "79 of 79" and its zero-hit lanes. Only the logs with probe lines were committed.
