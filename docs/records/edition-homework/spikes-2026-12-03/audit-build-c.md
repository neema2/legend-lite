# Audit of build C (claude/build-c-print-f4703r, ec327139..5c559a27)

VERDICT: ready with fixes. The build does not change behaviour at either edge hearing. One new test passes without testing what it claims to pin. The typed out-check the base had is gone and nothing replaces it. Two of the guard growths could have been avoided by putting the new functions somewhere else.

## Findings, most severe first

### 1. (Medium) NoEdgeRunPrintedTest passes without pinning the regression it describes
- test-runner/src/test/java/com/legend/testexec/NoEdgeRunPrintedTest.java:32-49 calls `hearing().printed(...)` directly. `NoEdgeRun.Hearing.printed` throws whatever its arguments are (NoEdgeRun.java, `printed` is one `throw`), so the empty-operand, null-cell and per-answer cases all reach the same throw.
- The javadoc says the regression was the RUN's own short-circuit: base `TestRunner.Moved#printed` had `if (side.oneValue() && (fetched.isEmpty() || ...)) return new Rows(value, List.of());`, which never asked the hearing. Put that `if` back in TestRunner.java:384 and this test still passes. HookRulingTest's product call (TEXT, true, empty) is direct in the same way.
- Smallest fix: run a TestPlan holding a one-value `TestPlan.Side.Printed` over an empty operand through `TestRunner.run` with `NoEdgeRun.NONE`, and assert the NotImplementedException by name. A second option is a recording EdgeHearing that asserts `printed` was asked for the empty operand.

### 2. (Medium) Nothing checks that the edge's variant matches the answer the plan states
- TestRunner.java:384-387 takes `answer.columns()` and `answer.rows()` from whatever variant the edge returns. Nothing compares it with `side.answers()`.
- At the base, the member's Java return type guaranteed the type: `printedText` returned String, `printedInteger` returned long, and the run built the column type from the plan.
- Today `PrintedSides.answer` (PrintedSides.java:205-218) matches by construction, so behaviour is unchanged. But the guarantee is now the edge's convention, not a type.
- Effect of a mismatch (for example IntegerValue where TEXT is stated): the plan's SideShape for a printed side is built from Answers at planning (JudgePlans.java:305-317). `SideShapes.shape` VALUES takes the cell as it is and does not check its type against `s.typeName()`. The host judge would get a Scalar(Long, "String") with no refusal.
- No test covers a mismatch.
- Smallest fix: give each variant `Answers answers()`, and add one static `PrintedAnswer.stated(Answers, PrintedAnswer)` in testexecutionplan that refuses a mismatch by name. The run calls it once (an equality check, not a switch in the run). Add a test with a fake hearing that answers Text where LINES is stated.

### 3. (Medium) Both new edition-reads keys could have been avoided, and one is a new reach into a hook's implementation
- EditionReadsLedgerTest.carries (core/src/test/.../EditionReadsLedgerTest.java:328-339) counts every access to a class that is assignable to a carrier. EdgeRun is one of SYSTEM_CARRIERS, and NoEdgeRun, ProjectRun and AppealRun all implement it.
- So `testexec.TestRun -> testexec.NoEdgeRun.productWords` (SystemEditionReadsLedgerTest.java:119) and `compat.AppealRun -> compat.ProjectRun.hostJudged` (:67) exist only because the functions sit on hook implementations.
- `productWords` in a testexec class that is not a carrier (BodyRun, LiteWords, AssertRecords) adds no key. ValueTextCensus's one `String.valueOf` site would move with a dated "a move" note, as L7 did.
- `hostJudged` in a compat class that is not a carrier adds no key. In compatibility/test-runner that costs a FUNNEL register entry for a new file, or it can go into an existing class.
- There is also a design point. TestRun (the run) now calls the product's hook implementation by name (TestRun.java:283) to hard-code "lite's words" for the database judge. The amended one-seam goal measures exactly this kind of call from outside a hook's place, and the edition-reads ledger sees it. Both rows are honestly marked PENDING.

### 4. (Low-Medium) A javadoc the build made untrue
- compatibility/test-runner/src/main/java/com/legend/compat/UpstreamPrints.java:38-39 still says: "({@code testexec.EdgeHearing}'s four {@code printed...} members, one per answer; {@link PrintedSides})". It is false at head (brief item 5).
- Fix: "EdgeHearing#printed, one member, its answer a typed testexecutionplan.PrintedAnswer".

### 5. (Low) A recorded ruling's context is not cited in the PENDING notes
- docs/records/edition-homework/step8/BURNDOWN.md:51 (A9) still says, in the present tense, "the hook has one member per answer (printedText, ...)".
- It also records that "A closed Java type on one member was tried first: two hook guards refuse it, ..." before the user said yes to the four typed members.
- The build brings back that one-member closed-type shape, with the type moved outside the hook and the edge-only constructors pinned. The PENDING notes (HookRulingTest.java:58-63, EdgeOnlyMembersTest, EdgeOnlyDataTest) do not cite A9.
- Fix: cite A9 in the HookRulingTest note so the user rules with its history, and add an "amended 2026-12-04" note to A9.

### 6. (Low) The AGREEMENT case tests a path the runner never takes
- HostJudgeAloneTest.java:48-56 opens an AGREEMENT plan directly.
- TestRunner.run and runOpening (TestRunner.java:61-65, 89-93) split an Isolated plan before `edgeRun.open`, and IsolatedRun runs the host half first (IsolatedRun.java:104-106).
- So through the runner, an agreement at an edge hearing would run its host half (statements sent) and then refuse the database half as "DATABASE judge planned", not as AGREEMENT.
- This cannot happen today, because the doors' options refuse BOTH (HarnessDoor judges, EngineProjectAudience.withJudges(HOST)). The test still overstates what it pins.
- Fix: say so in the test, or add a runner-level case.

### 7. (Low) The refusal's wording and exception type
- AppealRun.java:33 names itself "the relational corpus's hearing (compat.AppealRun)". AppealRun is the run hook of every compatibility door (`HarnessDoor.Edge` COMPATIBILITY -> `AppealRun::with`): PCT channel B, the edge tests and the corpus.
- The refusal is a NotImplementedException for a permanent rule. PlanningOptions refuses the same rule with IllegalArgumentException.
- Fix: "a compatibility door's hearing (compat.AppealRun)"; consider IllegalStateException.

### 8. (Low) The empty rule moved into the edge without a unit test
- `none = oneValue && (rows.isEmpty() || rows.get(0).get(0) == null)` (PrintedSides.java:208) is the run's rule, now behind the hook in compat code.
- No test pins `PrintedSides.answer` for oneValue with no rows or a null first cell, for each of the four answers. NoEdgeRunPrintedTest never reaches it.
- Add a unit test: Text(null) gives 0 rows of a String [1]; Lines([]) gives 0 rows of [*]; IntegerValue(null) and BooleanValue(null) give 0 rows of [1].

### 9. (Low) Guard notes in the wrong place, one wrongly worded
- SystemEditionReadsLedgerTest.java:112-120: the "one key where the four of the same caller and hook left ... 4 reads -> 1" note sits above the productWords note and row, not above the `EdgeHearing.printed` row.
- The productWords note says "(testexec.TestRunner -> testexec.BodyRun.caughtMessage, through TestRun.Judges, gone)" in the ledger's "key gone" wording. That was never a key (neither BodyRun nor Judges is a carrier), so it implies an offset that does not exist.
- Fix: reorder the notes, and say "a call path, not a key".

### 10. (Observation, older than this build) A second spelling of lite's words of an error remains
- HarnessDoor.java:42 LITE `e -> String.valueOf(e.getMessage())` words a case's error at lite's door.
- It is not one of the two sites in the brief, but "lite's words live in ONE function" is not yet true across the system.

## Behaviour, checked by reading (no run)
- Both edge hearings: for TEXT, LINES, INTEGER and BOOLEAN, and for the one-value case with no rows or a null first cell, the host judge gets the same columns as before ("value", String/Integer/Boolean, [1]; LINES [0..*]), the same cell classes (String, Long via Long.valueOf, Boolean) and the same empty rows. The edge is now asked in the empty case but prints nothing (`none`).
- Inner row lists changed from singletonList to List.of. `Rows` copies the outer list, and nothing mutates the lists.
- Lines' `List.copyOf` would NPE on a null line where the base allowed a null cell. No source produces one (PrintedSides.lines casts strings from rowTexts, split and JsonWalk Str values).
- No edge (NoEdgeRun): a one-value print of an empty operand is now refused, where the base answered it empty. This is intended. No door reaches it, since only compatibility doors make TypedPrinted.
- The database judge's RAISED_MESSAGE binding has the same value on every run a door builds. TestRun takes the database path only when `plan.judge() == DATABASE` (TestRun.java:258). The doors restrict compatibility to HOST, and now both EdgeRun implementations refuse other plans at open, so only NoEdgeRun ever ran it: String.valueOf(getMessage), as before.
- An error's words: one call, AssertErrorRuns.judged:77 -> BodyRun.caughtMessage -> hearing.caught. The same three exceptions as before, asked immediately after each catch, with nothing observable in between.
- The refusal reaches every opening: the only EdgeRun implementations are NoEdgeRun, AppealRun and ProjectRun, and Appeals' constructor is reached only through AppealRun.
- Existing tests that pair an edge run with options allowing every judge still pass for the right reason, because each forces HOST at the edge: DatabaseHalfDe5Test (EDGE_JUDGES = {HOST}), GeneratedTestDataProgramTest (backendsUnderTheHost; backendsAndJudges is unused), BodyRouterParityTest (judgeFor gives HOST when edgeStyle; AppealRun only when the style is not PRODUCT), MixedRunRefusalTest (NONE defaults to HOST), EdgeProgram (door options).

## Guard rows the diff touches
- OneSeamLedgerTest:189-191 `EdgeHearing` 13 -> 10: a shrink, dated, arithmetic consistent (4 printed* calls to 1 printed call).
- SystemEditionReadsLedgerTest: the four `TestRunner -> EdgeHearing.printed*` rows removed (a shrink, noted).
- SystemEditionReadsLedgerTest: `TestRunner -> EdgeHearing.printed` 1 (rename and shrink, marked PENDING as a precaution).
- SystemEditionReadsLedgerTest: `AppealRun -> ProjectRun.hostJudged` 1 (growth, PENDING; avoidable, finding 3).
- SystemEditionReadsLedgerTest: `TestRun -> NoEdgeRun.productWords` 1 (growth, PENDING; avoidable, finding 3; notes misplaced, finding 9).
- SystemJavaEvalLedgerTest AssertErrorRuns 56 -> 57: growth, PENDING, reason true (one line added, `caughtMessage = caught == null ? ...`).
- EdgeOnlyMembersTest: four `PrintedAnswer$*#<init>` rows. Growth, PENDING. The reason is true: only PrintedSides.answer constructs them, and the run reads columns() and rows().
- EdgeOnlyDataTest: four `variant PrintedAnswer$*: by the edge` RULED_PENDING rows. Growth, PENDING, true. The components are read by the record's own rows(), which counts as a product use, so no component rows are needed.
- HookRulingTest: the product refusal list goes from 4 to 1, with a PENDING note for the re-typing. No rule weakened. It does not cite A9 (finding 5).
- No pending row is missing from the build's report: the seven it names are all the growth. ValueTextCensus NoEdgeRun stays at 1 (unchanged). PrintedAnswer is not in any closed register, and PlanTypesAreDataTest does not reach it.

## One-seam accounting
- The edge implements EdgeRun.open (AppealRun, ProjectRun) and the EdgeHearing members.
- From outside the edge, TestRunner calls listener, afterFailure, decide, printed and EdgeRun.open; BodyRun calls caught, judged, listener and writing.
- New: TestRun reaches NoEdgeRun.productWords statically (finding 3).
- No new hook type, no "what am I" method, no function value.
- `answers` and `oneValue` are plan data stated by the test planner from types (JudgePlans.java:243-253), the same at every door. The edge switches on them (PrintedSides.answer), which is branching on plan data, not on who is asking.

## Not checked
- Nothing was built or run (as instructed). Compilation, the guards' measured numbers (OneSeam 10, the ledger counts, the 57 line count) and the tests' pass/fail were read, not run.
- Corpus and PCT coverage of the empty one-value print at the edge was not checked.
