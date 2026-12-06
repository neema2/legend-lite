> Independent audit of spikes A1, A1 revised (bfacb413) and A2 (908c9325) on claude/spike-test-product-f4703r, by reading main 88ad08d1. By a subagent of the orchestrator, 2026-12-06; no Bazel run. Three claims do not hold: A1's flip of the default, A1's "the judges never disagree" beyond DuckDB, and A2's F2.

# Independent audit: spikes A1 (with "A1, revised") and A2, test-vs-product census, 2026-12-06

Read-only. Code read at `88ad08d1`. Spike record and data at `origin/claude/spike-test-product-f4703r`: `908c9325` for A1 and A2, `bfacb413` for "A1, revised". The census is `origin/claude/census-test-product-f4703r` (`f86cb9e1`). Nothing was run with Bazel. The numbers were checked against the two data files and against the corpus rosters at `88ad08d1` (`spec/src/test/resources/rcorpus/{duckdb,h2}-{fail,accepted,skipped,unwitnessed}-roster.txt`).

## Verdicts, claim by claim

### A1 (the original section: flip the default)

**A1.1 "The change: `ExecuteOptions.NONE` judges with BOTH."** DOES NOT HOLD as described.
- The patch does not change `NONE` alone. It changes the three-argument constructor (`test-runner/src/main/java/com/legend/testdoor/ExecuteOptions.java:28-35`).
- `NONE` (`:37`) and `ExecuteOptions.recording(...)` (`:131-134`) both use that constructor.
- `recording` is the base of every compatibility door's options: `compatibility/test-harness/src/main/java/com/legend/compat/HarnessDoor.java:361-363` (`Edge.COMPATIBILITY`).
- So the patch also flips the options of the PURE and ENGINE harness doors.

**A1.2 "Making BOTH the default moves no answer; it costs 3 test fixes and the compatibility tests stating HOST."** DOES NOT HOLD. The cost is understated, and the suites that would show it were not run.
- `PlanningOptions`' constructor refuses a judge mode outside the door's allowed judges (`test-runner/src/main/java/com/legend/testplan/PlanningOptions.java:53-58`). `withJudges` rebuilds the options through that constructor (`:125-128`).
- Under the patch, these MAIN-code paths build BOTH options and then call `withJudges({HOST})`, so they throw before any body is planned:
  - `HarnessDoor.dressed` (`HarnessDoor.java:269-273`), reached from `HarnessAudience.options` (`:298-299`). That is the relational corpus's audience (`spec/src/test/java/com/legend/rcorpus/MinimalCorpus.java:611`, read per test at `test-runner/src/main/java/com/legend/test/PureTestRunner.java:315`).
  - PCT channel B at legend-pure's and legend-engine's doors: `pct/src/test/java/org/finos/legend/lite/pct/channelb/ChannelB.java:493-499`. Its static `OPTIONS` is built at `:501-502`, so every suite fails.
  - `EngineProjectAudience.options` (`compatibility/test-runner/src/main/java/com/legend/compat/EngineProjectAudience.java:49-54`: `NONE...withJudges(EnumSet.of(HOST))`). That is legend-engine projects' own tests, product by ruling D12. It is also reached through `ServiceTestRunner.java:252, 300-302`.
- The 82 refusals in `//compatibility/test-runner:tests` are this effect. They are not tests that "rely on NONE". The fix needs MAIN code in `HarnessDoor`/`recording` and `EngineProjectAudience` to name HOST.
- A1 ran no corpus or PCT target, so it never saw that the corpus and PCT channel B (pure and engine doors) would be refused wholesale.
- The other alternative is to change `NONE` alone. Even then `EngineProjectAudience` is refused: it starts from `NONE`.

**A1.3 "The core's tests cannot reach `ExecuteOptions`, so A1 cannot change their answers."** HOLDS (`AGENTS.md`'s `CoreTestsReachNoTestMachineryTest`). Note that A2 did run `//core:core_tests` (log-only).

**A1.4 "No lite-door test has two judges that disagree."** HOLDS WITH CONDITIONS. It is inferred from tests passing, not measured.
- No count was taken of how many bodies were actually run as an isolated pair. `TestPlanner.planIsolated` plans the database half only when the host plan carries verdicts and the database plan is a DATABASE plan (`test-runner/src/main/java/com/legend/testplan/TestPlanner.java:90-104`). Every other body is the host's plan alone, and passing under "BOTH" compares nothing.
  - The `ladder` and `executionplan` packages have no Pure assert in any body (grep at `88ad08d1`), so "passes whole under BOTH" is vacuous there.
  - `catalogpreload` has one asserting body (`CatalogPreloadTest.java:47`); `test` has three (`PureTestRunnerTest.java:36-44`).
- A test can swallow a disagreement. `IsolatedRun.JudgesDisagree` is a `RuntimeException` (`test-runner/src/main/java/com/legend/testexec/IsolatedRun.java:201`). These tests accept any exception:
  - `InstanceIdentityTest#keyedClassesKeyEquality` (`test-runner/src/test/java/com/legend/testexec/InstanceIdentityTest.java:164-167`): `assertThrows(Exception.class, ...)` and only `assertNotNull(e.getMessage())`. It runs through `Program.last`, so `laneJudge()`, and its package has a BOTH lane. A disagreement on this body passes the test.
  - `ExecuteFrameTest:138` (`assertThrows(RuntimeException.class)`, nothing else checked) is the same, although its body is expected to fail at planning.

**A1.4b (added on the coordinator's evidence) Known disagreements: what A1's claim reaches.** As worded ("no lite-door test has two judges that disagree"; the class table's "A product bug: 0"), the claim DOES NOT HOLD.

The target A1 ran, `//test-runner:runner_tests_testplan`, already plans 5 bodies whose two judges disagree, and it passes because each disagreement is pinned as the expected outcome:
- `AssertBarTest` runs its bodies under every judge listed explicitly (`JUDGES = HOST, DATABASE, BOTH`, `test-runner/src/test/java/com/legend/testplan/AssertBarTest.java:362-363`), on every in-process database (`TestBackends.inProcess()`: DuckDB, H2 and SQLite; `:672`, `:1036`).
- It catches every `Throwable` and compares the outcome's text by prefix (`:678-698`, `:1042-1053`).
- The pins:
  - **SQLite, three bodies** at `:637`, `:638`, `:644`: a date-time against `[day, date-time]->max()` or `->at(1)`. They are pinned `...|JudgesDisagree` in `gaps` (`:662-667`), and the test's own comment calls them "three WRONG VERDICTS". SQLite is out of the equality work by the user's word, "we can skip sqllite for this whole thing" (`:655-657`).
  - **H2 and SQLite: `assertEquals(pair(1, 1.50D), pair(1, 1.5D))`** (`:1028`). Pinned `H2/BOTH=JudgesDisagree|SQLite/BOTH=JudgesDisagree` (`:1028-1029`). The comment says it is "A WRONG VERDICT ON H2 ... the PRODUCT's pair(1, 1.50D) == pair(1, 1.5D) answers false there", a named gap until phase 4 (`ONE-EQUALITY-BURNDOWN.md`, A5).
- This matches the one-equality spike's baseline from `//test-runner:equality_measure`: 5 bodies, 1 on H2 and 4 on SQLite.

How far A1's claim reaches:
- **The judge-matrix lanes** (`runner_tests_*_judge_{database,both}`, `BUILD.bazel:366-395`) set no `legend.test.lane`, so their `laneJudge()` bodies run on DuckDB. On those routes, on DuckDB, "no disagreement" holds as far as the lanes pass, subject to A1.4.
- **H2 and SQLite are not covered**, apart from the tests that loop over databases themselves (`AssertBarTest` and similar). Those tests do show disagreements, and they pin them.
- So A1's classes "A product bug: 0" and "an unruled difference: 0" are false across the databases the runner's own tests run.
  - At least 4 are product wrong answers by the test's own words: the H2 Pair, and SQLite's three date-times. SQLite's Pair is a fifth disagreement.
  - Every one is a recorded, named gap; none is new.
  - The `JudgesDisagree` pin matches the class name alone (`startsWith`, `:689`, `:1050`), so any change in which assert or message disagrees would still pass.

Whether flipping the default to BOTH would surface them:
- **Not through `AssertBarTest`.** Its judges are explicit (`ExecuteOptions.NONE.withJudgeMode(mode)`), so the flip changes nothing there. They are already planned under BOTH on H2 and SQLite on every run, the host lane included, and are passed as pinned.
- **The flip reaches H2 and SQLite** only through tests that read the default on those databases: `runner_tests_integration_{h2,sqlite}` (`-Dlegend.test.lane`, `BUILD.bazel:347-361`) and the compatibility lanes on H2 and SQLite (compatibility, so host alone).
  - A grep of `test-runner/src/test/java/com/legend/integration` finds no body of the five shapes. A flip would therefore not surface these five there.
  - It would surface any other disagreement of the same families (a Pair's Decimal scale on H2 and SQLite; a date-time out of a mixed date list on SQLite) that a laned test body happens to hold.
  - A1 did not run `runner_tests_integration_{h2,sqlite}` (its "Not run" list), so that is unmeasured.

**A1.5 The failure classes** (86 / 13 / 4 / 2 in compatibility; 2 in testplan). NOT CHECKABLE.
- No `test.log` and no `classify.py` was committed. The record names `classify.py` but it is not on the branch.
- The 86 "ruled refusals" are real refusals, but see A1.2: what they show is main code that would break, not tests that need to state a judge.

**A1.6 Coverage.** Not run:
- `runner_tests_integration_{h2,sqlite}` (stated in the record);
- the corpus, PCT channel B, PCT channel A, and every database lane;
- `ci-linux-only` targets outside the `runner_tests` suite (`test-runner/BUILD.bazel:340-343` holds only `runner_tests_<pkg>`);
- tests with the excluded tags (`benchmark`, `census`, `differential`, `guardrail`, `stress`, `arrow`; `BUILD.bazel:240`).

### A1, revised (`bfacb413`: the default unchanged, judge lanes)

**R(a) "7 `_judge_database` and 7 `_judge_both` lanes pass on `88ad08d1`."** NOT CHECKABLE from the branch: no logs.
- The 7 is right: `judged_packages()` gives exec, integration, planner, resolver, testexec, testplan (lowering has no tests), plus root (`test-runner/runner_tests.bzl:102-106`, `BUILD.bazel:366-395`).

**R(a) "Under BOTH, `IsolatedRun` raises `JudgesDisagree` on any difference in verdict, message or ending."** HOLDS for what it compares, with three limits.
- What it compares (`IsolatedRun.java:142-167`):
  - each report in order: its kind (VERDICT, DECLINED or UNJUDGED), pass or fail, and its detail (the message);
  - the count of reports;
  - the failure record, for an `AssertFailed`;
  - the ending's text (class and message).
- What it does not compare:
  - (i) REFEREED reports, which are filtered out (`:77-79`); they are compatibility's appeals only;
  - (ii) the assert's name, by design (`:156-157`);
  - (iii) **the body's answer, the last statement's rows.** The database half runs with `answer = null` (`:106-107`), and only the host's answer reaches the caller. Two plans that answer different rows agree under BOTH.
- Routes:
  - Both run routes reach it: `TestRunner.runOpening` (`TestRunner.java:61-64`) and `TestRunner.run` on a given session (`:87-91`).
  - The other step runners refuse an `Isolated` that is not at the top (`TestRun.java:96, 125, 145`; `RootLoops.java:358`).
  - Within the runner nothing catches `JudgesDisagree` (grep: no other reference in main code).
- The callers hear the host's verdicts before the throw (`:116-127`). A listener-only caller that ignores exceptions would see only host verdicts; `Program.run` propagates the exception.
- **A swallowing route exists in test code:** `InstanceIdentityTest.java:164` (A1.4).

**R(b) "The 6 host-alone methods and 4 unlaned packages pass under BOTH, no disagreement."** HOLDS WITH CONDITIONS.
- The evidence is the original A1 run, under the constructor-wide patch.
- `ladder` and `executionplan` run no asserting body, so BOTH compared nothing there.
- How many of the 6 methods were actually run as an isolated pair was not counted.

**R(b) "Those that pass `ExecuteOptions.NONE` directly need one line each."** HOLDS: `CatalogOnEveryDatabaseProgramTest`, `CatalogPreloadTest`, `TestDoorTest` and `WeekStartTest` name `NONE` directly (grep).

### A2

**A2.0 Probe placement.** Each probe compared against the code at `88ad08d1`:

| Tag | Covers the fallback at every entry? | Evidence |
|---|---|---|
| F1 | **NO, it undercounts.** The probe sits inside `writable`. `HostSides.java:341-344` sends a side to the judge's road on two other entries that never call `writable`: (1) `a.planned() != null`; (2) `written == false`. Every call of the 5-argument `HostSides.plan` passes `written = false` (`:315-318`): the F7 path `HostAsserts.java:333`, assertError's f sides `:462`, a branch's sides and the assert inside an assertError (`:255-265`, `:410`). The census counted (2) as "not asked": corpus 2, PCT B 22 in each edition (census M1: 617 = 595 + 22, 194 = 172 + 22). The causes are first-match ordered (`HostSides.java:213-223`): a printed or graph side of non-cell type counts as "instances", so the print/graph count is a floor. The probe also logs a seventh cause, "lets" (`:223`), which had no hits and is not in the record. | as cited |
| F2 | Yes, at the site (`TestPlanner.java:177`). But see A2.3: it is reachable only under the DATABASE judge, and that lane was not run. | `TestPlanner.java:90-93`: BOTH returns the host plan for an assert-less body before any DATABASE planning |
| F7 | Yes, the defaulting branch is the catch at `HostAsserts.java:335`. Its other branch, `return null` at `:341`, ends in the planner's refusal by name, which is neutral. | |
| F9a, F9b, F9c | Yes for the three sites the census names (one catch each: `BodyClass.java:376`, `SeededStores.java:92`, `ElementConsumption.java:251`). **The same fallback has four more sites in core's product code, unprobed and not in the census:** `core/src/main/java/com/legend/compiler/spec/StatementEffects.java:60, 177, 220, 289`, each "an un-typeable callee ... does not decide on it". F9a's own comment points there ("(StatementEffects')", `BodyClass.java:377`). Product callers include `TypedQuery.java:201`, `UserCallInliner.java:285, 343`, `LetPlanner.java:256`, `QueryDoor.java:108` and `GeneratorSplice` | grep at `88ad08d1` |
| F10a | Yes. The probe is inside `OpSeeds.classOrNull`, which covers both callers (`OpSeeds.java:214`, `MetamodelSeeds.java:712`). | |
| F11a, F11b | Yes. These are the only two inliner catches in `UpstreamPrints` (`:190`, `:228`). | |
| F14 | It covers the one SKIPPED site (`ServiceTestRunner.java:210`; `:304` rethrows). It is **wider than the named fallback**: it catches every `Skip`, including a missing runtime, a missing data element, a multi-execution service and an unrendered format (`:234-471, 543`), not only "an assertion kind not judged" (`:578-591`). Refusing it turns every one of those into FAIL. | |

**A2.1 The reach table's numbers.** HOLDS. Recounted from `spike-a2-reach-log-only.tsv`, one row per test and cause, no duplicates:
- F1, all causes:
  - corpus 1,305 on each lane;
  - PCT B legend-pure's edition 595 (52 + 9 + 450 + 79 + 5) and lite's 172 (52 + 9 + 85 + 21 + 5);
  - the test runner's own 37;
  - compatibility 42.
- F1 by cause:

  | Cause | Corpus | PCT B | Runner | Compat |
  |---|---|---|---|---|
  | A print or a graph | 788 | 423 (pure) | — | 17 |
  | Instances, and identity (instances) | 259 + 188 = 447 (H2 446) | 172 each (pure: 35 + 17 + 7 + 2 + 85 + 17 + 4 + 5) | 38 (cause-test pairs; 37 distinct methods) | 19 |
  | A message's literals joined | 78 | — | 5 | 7 |

- F9a 58, F9b 37, F11b 9 (each lane); F10a 374 classes a lane (748 rows); F2 1; F7 1.
- Not checkable: the hit counts the record quotes (12 hits, 685, 328, 164, 80). The TSV holds tests, not hits.
- "65 of 65 targets pass" is not checkable either: no logs.

**A2.2 The refused numbers and the arithmetic.** HOLDS, with two precisions.
- `1,219 + 10 + 20 = 1,249`: from the JSON, F1's DuckDB "newly failing" is 53 + 747 + 160 + 256 + 3 = 1,219, and F9a 10 + F9b 20 makes 1,249. That equals the fail increase 276 → 1,525. The base 276 matches `duckdb-fail-roster.txt`.
- `2,207 → 995` is −1,212, not −1,249. Against the rosters, the 1,249 "newly failing" are 1,212 PASS, 35 ACCEPTED and 2 UNWITNESSED.
- H2: 1,199 newly failing (1,166 PASS, 31 accepted, 2 unwitnessed). The base fail 410 gives 1,609, as the record says. H2's base pass is therefore 2,079, not 2,207; the record's sentence implies 2,207 for both.
- Every "failing before" test in the JSON is on the fail roster (checked for DuckDB).
- Refused counts for compatibility and runner tests count parameterized invocations (h2 and duckdb separately: F7's "2" is one method twice). Reach counts methods. The record compares the two columns as if they were one unit.

**A2.3 "F2, F7, F11b, F9c, F11a and F14 can become refusals by name with no answer moving (F7 moving 2 compatibility tests)."**
- **F2: DOES NOT HOLD as measured.** F2 fires only when a frame program with no assert is planned under the DATABASE judge (`TestPlanner.java:171-177`; under BOTH, `planIsolated` returns the host plan first, `:91-93`).
  - The lanes that plan lite's bodies under DATABASE are `runner_tests_*_judge_database`. They are not in `//test-runner:runner_tests` (`BUILD.bazel:340-343`, `366-380`), so A2's runs never ran them.
  - The site's own comment names the test that reaches it: "ExecuteFrameTest under the database judge alone" (`TestPlanner.java:174-175`). The census F2 row names it too.
  - `ExecuteFrameTest` goes through `Program.last` → `laneJudge()` (`ExecuteFrameTest.java:67-68`), and its bodies are frame programs whose checks are JUnit's, not Pure asserts.
  - So refusing F2 would very likely fail `runner_tests_exec_judge_database` in CI. Its reach is not 1 test.
- **F7:** HOLDS WITH CONDITIONS. Reach is 1 method (`BodyRouterParityTest#theAssertShapesTheHostChecksLeaveOnTheWalk`, ×2 backends refused). The test "moving" is a shape change: the raise at the assert's turn becomes a refusal at planning, so the asserts before it no longer run.
- **F11b:** HOLDS for the suites run: 9 tests a lane, every one on the fail roster.
- **F9c, F11a, F14 (zero reach):** HOLD only for the suites run. Zero reach there is not evidence about the product (A2.5). F14's refusal is wider than its name (A2.0).
- **"No answer moving" covers only:** `core_tests`, `runner_tests`, `compatibility/test-runner:tests`, PCT A on DuckDB, PCT B (pure and lite doors) on DuckDB, and the corpus on DuckDB and H2. It does not cover:
  - the judge-matrix lanes;
  - `runner_tests_integration_{h2,sqlite}`;
  - `compatibility/test-runner:{tests_as_legend_engine, tests_integration_h2, tests_integration_sqlite}`;
  - PCT channel B at legend-engine's door (`pct/BUILD.bazel:1062-1093`);
  - every database beyond DuckDB and H2.

**A2.4 "F1 is six roads, two of them ruled (the print rule; the message join, Q-D)."** HOLDS WITH CONDITIONS.
- **The count.** The probe's causes are seven: "lets" had no reach. The two unprobed entries in A2.0 are further roads to the judge's road.
- **The print half.** Ruled by print rule 3 in `AGENTS.md`: "an assert's side comes back to the HOST judge. Java at the edge prints upstream's text from the typed rows". The probe does not separate print from graph, and the first-match order puts a printed instance-typed side under "instances". The graph half has no ruling (census H6: "no user ruling").
- **The message join.** The ruling that covers it is Q-S7b, closed by the user 2026-11-22 ("Okay on s7 questions"): "a caller's MESSAGE joined in Java is a final print, within Q-D (no refusal)" (`docs/records/compat-assert-records-progress.md:257-264`). Q-D proper (2026-11-21, `:250-252`) names three other carve-outs: an effect's SQL/DDL, a seed's CSV, and the test-data generator's load text. It says "a compared constant ... is computed by the database". So "Q-D" is the right family but the wrong sub-ruling. The ruling allows Java to join a message. It does not rule that the message's side must stay on the judge's road rather than be written into the product's program.

**A2.5 "F9a/F9b let 30 DuckDB corpus tests pass today."** HOLDS.
- Every one of the 30 is absent from the DuckDB fail, accepted, skipped and unwitnessed rosters, so all 30 are PASS: 7 `objectReferenceIn`, 2 `enumPushDown::testPushDownProject*`, `testSpecialUnion_m2m2r`, and 20 `toPostgresModel::tests::testConvert*`.
- Condition: A2.0 shows four more defaulting sites of the same kind in `StatementEffects`, unprobed. These tests may depend on those as well. Refusing only the three test-runner sites does not establish the whole dependency.

**A2.6 "F10a is a harness question."** HOLDS WITH CONDITIONS. The 374 classes are attributed to `MinimalCorpusTest#corpus` as a whole. `classOrNull` is core product code (planner seeds, metamodel seeds), so refusing it in the product affects any product model with a class that does not compile.

## Gaps to measure before a build

1. **For A1, if the default is ever flipped:**
   - change `NONE` alone, not the shared constructor, or make `recording` and `EngineProjectAudience` name HOST;
   - then run the corpus (both lanes), PCT channel B at every door, and the compatibility lanes.
   - The revised A1 (lanes, not a default flip) avoids this. Say which one is the proposal.
1b. **Run the BOTH judge on H2 and SQLite for lite's laned tests:** `runner_tests_integration_{h2,sqlite}` with `-Dlegend.test.judge=BOTH`. Pin `AssertBarTest`'s `JudgesDisagree` gaps to the disagreement's text, not its class name alone.
2. **Count the isolated pairs actually run** in each BOTH lane, as plans with an `Isolated` step against all bodies. Without that count, "no disagreement" includes bodies where nothing was compared.
3. **Close the swallowing tests:** make `InstanceIdentityTest.java:164` (and `ExecuteFrameTest.java:138`) assert the expected exception's type or message. Alternatively, have the BOTH lanes report every `JudgesDisagree` constructed, for example through a diagnostic counter, so that a caught one is still seen.
4. **Decide whether BOTH should compare the body's answer** (`IsolatedRun.java:106-107`). Today it compares verdicts only.
5. **F2:** run `//test-runner:runner_tests_exec_judge_database` (and the other `_judge_database` lanes) with the F2 probe before calling F2 a zero-move refusal.
6. **F1:**
   - probe the two other entries to the judge's road (`a.planned() != null`, `written == false`);
   - split the print and graph causes;
   - record the cause independently of the first-match order: all causes per side, not the first.
7. **F9:** probe and refuse `StatementEffects.java:60, 177, 220, 289` together with the three test-runner sites; then rerun the corpus to see the full dependency of the 30 passing tests.
8. **F14:** split the `Skip` reasons, so the assertion-kind case is what is refused, or say that all `Skip`s become refusals.
9. **Lanes not run for any A2 "no answer moves" claim:**
   - the `_judge_database` and `_judge_both` lanes;
   - `runner_tests_integration_{h2,sqlite}`;
   - compatibility's `tests_as_legend_engine` and `tests_integration_{h2,sqlite}`;
   - PCT B at legend-engine's door;
   - every database beyond DuckDB and H2.

   Also commit the logs and `classify.py`, so the classes and hit counts can be checked.

## What the spikes missed

- The A1 patch reaches compatibility's main code through `ExecuteOptions.recording` (A1.1, A1.2).
- The F9 family's four unprobed core sites in `StatementEffects` (product code).
- F1's unprobed entries ("not asked" and pre-planned sides), the cause-order masking, and the unlisted "lets" cause.
- F2 is reachable only under the DATABASE judge, on lanes A2 did not run.
- `IsolatedRun` does not compare the body's answer, and at least one BOTH-lane test accepts any exception.
- Refused counts are per invocation, reach counts per method; H2's pass base is 2,079, not 2,207.
- The message-join ruling is Q-S7b (2026-11-22), not Q-D (2026-11-21), and it does not cover where the side is planned.

## Summary

- **Holds:** A2's data recount; its arithmetic (1,219 + 10 + 20 = 1,249 is the fail delta; the pass delta is 1,212 because 37 were accepted or unwitnessed); the 30 F9 tests are PASS on the rosters. `IsolatedRun` does compare verdict, message and ending.
- **Does not hold:**
  - A1's costing of a default flip. The patch changes the constructor that `recording` shares, so the corpus, PCT B at the pure and engine doors, and legend-engine project runs (`EngineProjectAudience`, main code) would be refused wholesale. None of those suites were run.
  - A2's "F2 can be refused with no answer moving". F2 is reachable only under the DATABASE judge, on `_judge_database` lanes A2 never ran, and its own comment names `ExecuteFrameTest`.
- **A1's "no disagreement / 0 product bugs" does not hold beyond DuckDB.** The testplan target it ran already holds 5 disagreements on H2 and SQLite (`AssertBarTest.java:637, 638, 644, 1028`), pinned as expected `JudgesDisagree` and called wrong verdicts by the test itself. On the matrix lanes, which run DuckDB only, the claim holds as far as they pass. A default flip would not surface these 5: `AssertBarTest` names its judges explicitly. Only `runner_tests_integration_{h2,sqlite}`, unrun, would carry a flipped default onto H2 and SQLite.
- **Holds with conditions:**
  - "No disagreement" is inferred, not counted: isolated pairs were not counted, `ladder` and `executionplan` compare nothing, the answer is not compared, and `InstanceIdentityTest:164` would swallow a `JudgesDisagree`.
  - F1's reach is a floor: two entries unprobed, causes first-match.
  - F9's probe misses four same-shape sites in core's `StatementEffects`.
  - F14's refusal is wider than its name.
  - The message-join ruling is Q-S7b, not Q-D.
  - Zero reach (F9c, F11a, F14) says nothing about product paths: users' Pure tests and legend-engine projects.
