> Research by reading, on main 88ad08d1, by a subagent of the orchestrator, 2026-12-06 (piece 3(b): the referee kept as QA machinery, its leaks out of the product and the test runner). Nothing was built or run. NOT yet audited: its claims are checked by the spikes it proposes (section 4) before any slice is built. Slice E is the user's to rule.

# The referee's leaks into core and the test runner (piece 3(b)): research

I read origin/main at 88ad08d1 with `git show`. I edited no tracked file and ran no Bazel.

Path prefixes (all absolute, all under /home/user/legend-lite at origin/main):
- CORE = /home/user/legend-lite/core/src/main/java/com/legend
- TR = /home/user/legend-lite/test-runner/src/main/java/com/legend
- CH = /home/user/legend-lite/compatibility/test-harness/src/main/java/com/legend/compat
- CTR = /home/user/legend-lite/compatibility/test-runner/src/test/java/com/legend
- SPEC = /home/user/legend-lite/spec/src/test/java/com/legend

"The census" means `origin/claude/census-test-product-f4703r:docs/records/test-vs-product-census-2026-12-06/CENSUS.md`. Where a number comes from the census rather than from my own reading, I say so.

## 0. What the referee is, and the numbers that judge a move

**The flow.** The corpus harness runs each body with a `CompatEdge` (CH/CompatEdge.java):
1. At planning, the test door hands the edge an H2 copy of every effect and seed. The edge answers records, which the test plan carries step by step (`TestPlan.extensionsByStep`, TR/testexecutionplan/TestPlan.java:27).
2. At run time, the runner tells the edge which of those steps ran. The edge builds a ledger from that.
3. At a SQL-text assert, `EdgeHearing.judged` (CH/Appeals.java:86-92) does three things:
   - replays the ledger on an H2 2.1.214 mirror;
   - runs legend-engine's golden SQL on that mirror;
   - compares its rows with lite's (SPEC/harness/ReplayReferee.java and SPEC/harness/RefereeVerify.java).

**The guards.** The measure that judges a move is `OneSeamLedgerTest` (CTR/OneSeamLedgerTest.java). The pins touched here are:

| Pin | Where |
|---|---|
| `testexecutionplan.Edge` 8 | :229 |
| `Extension` 2 | :230 |
| `ExtensionCodec` 4 | :231 |
| `EdgeHearing` 3 | :221 |
| `EdgeRun` 3 | :222 |
| `test.Audience` 4 | :214 |
| `TypedJudgedAtEdge$Judgment` 0 | :180 |
| WHAT_AM_I `testexecutionplan.Edge#records` | :266 |

**Edge's 8 call sites.** By my reading these are:
- `records()` 4 times: TR/testplan/TestDoor.java:246, TR/testexec/TestRunner.java:156, :406 and :433;
- `effect` at TestDoor :248;
- `seed` at TestDoor :252;
- `seeded` at TestRunner :418;
- `effectRan` at TestRunner :439.

I did not run the guard, so I have not checked whether its count is exactly these 8.

Other guards that name the members below:
- `CoreContractLedgerTest`: count 9 = 1368 at CTR/CoreContractLedgerTest.java:192 and count 5 = 254 at :259, both pinned exactly.
- `EdgeOnlyMembersTest`.
- `SystemDatabaseOwners`, `SystemDialectBoundaryTest`, `SystemJavaEvalLedgerTest`, `SystemCodeShapeGuardrailTest` and `SystemArchitectureTest`. All are in CTR.
- In core: ArchitectureTest, JavaEvalLedgerTest, DialectBoundaryTest, EdgeAuditOpenTest and TestBackendsTest (/home/user/legend-lite/core/src/test/java/com/legend/).
- RefereeCopyTest (/home/user/legend-lite/test-runner/src/test/java/com/legend/testplan/RefereeCopyTest.java).

I found these by grepping for the member names. I did not read each row.

## 1. Every leak, one row each

"Hook?" asks whether the move adds a hook or a call site under AGENTS.md's one-seam goal.

### 1a. Core (CORE): what the referee makes core carry

**C1. `ProgramSink.seeded(int step, List<Boolean> answeredRows)`**
- Where: CORE/exec/ProgramRunner.java:138, with `effectRan(int)` at :142. Called at :596 and :608. The `answered` list is built in CORE/exec/PlanRunner.java `seed(...)` (:473-515: the list at :496, `ran.accept` at :508, `answered.add` at :525, :543 and :593).
- What it does for the referee: two things. It reports how many of a seed's load steps ran, which is the prefix count when a load fails. It also reports whether each answered rows, which tells the ledger whether a statement was a query.
- The only consumer is TR/testexec/TestRunner.java:404-419, which passes it to `CompatEdge.seeded` (CH/CompatEdge.java:59-92). There `recorder.recordExecuted(s.sql(), answeredRows.get(i))` at :69 is the one read of the Boolean.
- Why it sits in core: exec is the only place that knows a JDBC statement answered rows.
- `effectRan` also feeds TestCensus EFFECTS_IN_SCRIPT (TestRunner :430-432), so it is not the referee's alone.
- What moving it takes: deletion of the Boolean list, if the edge can classify statements by their text. Effects already work that way: `RawSql.isSingleQuery`, TR/testplan/TestKinds.java:672-673. The prefix count still needs a step count; see spike 2.
- Hook? No. It removes a parameter.

**C2. `PlanEnv.withOwnQueryLets()`**
- Where: CORE/planner/PlanEnv.java:83-90.
- What it does for the referee: gives an appeal's rows their own lets map, so that the replay's invented plan-parameter values do not leak into the body (its javadoc, :83-86).
- The only caller is TR/testplan/EdgeJudgedPlans.java:43.
- Why it sits in core: PlanEnv is core's.
- What moving it takes: deletion. PlanEnv is a public record (:34), so `queryLets()` is public, and `withQueryLets(Map)` at :92 is public. The caller can write `withQueryLets(new LinkedHashMap<>(plan.queryLets()))`.
- Hook? No.

**C3. `TypedJudgedAtEdge`, the typed node of a SQL-text assert**
- Where: CORE/compiler/spec/typed/TypedJudgedAtEdge.java (71 lines).
- Core arms:
  - CORE/compiler/spec/typed/TypedSpec.java:72 (permits);
  - CORE/lowering/Lowerer.java:3994-3999 (refusal);
  - CORE/lowering/CollectionLanes.java:196-200 (refusal);
  - CORE/compiler/spec/StatementEffects.java:137-141 (a verdict).
- What it does for the referee: it carries the door's claimed SQL-text assert to the test planner.
- The only writer is CH/SqlTextAtTheDoor.java (:532, :996).
- Why it sits in core: a typed node must be in the typed tree's sealed root.
- What moving it takes: nothing to move. It is the door-input seam's note (item 3.4 is the user's to rule). Its hook `TypedJudgedAtEdge$Judgment` is pinned at 0 call sites (OneSeamLedgerTest :180, ruled "Hmm okay").
- Hook? It is already a seam's own. Not a hack, but it waits on a ruling.

**C4. `edge/SqlTextInputs.java`**
- Where: CORE/edge/SqlTextInputs.java (70 lines). It is in `//core:edge`, which ships.
- What it does for the referee: it reads a SQL-text assert's inputs.
- The only main caller is CH/SqlTextAtTheDoor.java:753.
- Why it sits in core: history. `core/edge` was the edge's home before `compatibility/` existed.
- What moving it takes: a plain move to `com.legend.compat`. Guard rows to update:
  - ArchitectureTest :1139-1140;
  - JavaEvalLedgerTest and SystemJavaEvalLedgerTest;
  - EdgeOnlyMembersTest :93-98.
- Hook? No.

**C5. `RowLoad.writtenIn(SqlDialect)`**
- Where: CORE/setup/RowLoad.java:102-107. It wraps the private `written` at :109-115.
- What it does for the referee: it writes the inserts with no refusal of a cell finer than its column.
- The only caller is TR/testplan/RefereeCopy.java:50.
- Why it sits in core: S7 renamed it but kept it public.
- What moving it takes: deletion. `inserts()` (:69) is public, and `written` is just `dialect.render(insert)` for each insert. The caller can map `inserts()` through `render` itself.
- Hook? No.

**C6. `PlanJson.loadStepJson` / `loadStepOf`**
- Where: CORE/executionplan/PlanJson.java:940-950.
- What it does for the referee: it lets `RefereeLoad` ride the test plan's JSON.
- The only callers are CH/EdgeCodec.java:51 and :298. Ruled READ_API in EdgeOnlyMembersTest :237-240.
- Why it sits in core: the codec of core's own record lives in core.
- What moving it takes: keep it. It is a codec of the product's own data, not a hack. It becomes deletable only if the ledger stops riding the test plan (slice F).
- Hook? No.

**C7. Not the referee's alone**
- Where:
  - CORE/exec/Sessions.java:311-317 `identity(Session)`;
  - CORE/diagnostics/Census.java:95 `incKeyed`;
  - CORE/exec/StatementOrigin.
- Who uses them:
  - `identity`: core's own tests (testbackend/TestSessions.java:44, 55, 70; ProgramRunnerTest);
  - `incKeyed`: StatementOrigin.java:93 and the door (SqlTextAtTheDoor :150, :171, user-ruled);
  - `StatementOrigin`: opened in S8 so that the referee declares its own labels.
- Moving: none.
- Hook? None.

**C8. Comment-only mentions**
- CORE/database/Databases.java:30-31
- CORE/setup/CsvSeed.java:80-81, 180, 195
- CORE/planner/LoadPlanner.java:436
- CORE/sql/dialect/DuckDb.java:248, 767
- CORE/exec/package-info.java:7
- PlanEnv.java:84
- PlanJson.java:835, 940
- CORE/executionplan/DataRef.java:126
- RowLoad.java:104
- CORE/compiler/spec/AssertConditions.java:253
- CORE/compiler/spec/Typer.java:1720

What moving them takes: deleting the words with the code they describe. No hook.

**C9. `ResultEnvelopeSplice`'s `sql()` / `sqlRemoveFormatting` arms**
- Where: CORE/compiler/spec/ResultEnvelopeSplice.java:381 and :502. The comments say these arms "are the SQL-TEXT REPLAY's classification".
- What they do: they hand lite's SQL text to a `$r.activities...sql()` read.
- Why it matters: the door now claims SQL-text asserts with "no text of ours" (CH/SqlTextAtTheDoor.java:35-41, 1053-1059).
- Not checked: whether any corpus test still reaches these arms, and whether any product feature needs them. See spike 5. If only the old replay used them, they can be deleted.
- Hook? No.

Note: "referee" in core's parser and protocol files (ConnectionSectionGrammar, SpecParser and others) means the parser-equivalence referee, not this one. I listed none of them.

### 1b. Test runner (TR): items 4.1 to 4.3 of the list of record

**T1. `testplan/RefereeCopy.java` (85 lines)**
- What it does for the referee: it builds a seed's H2 copy. `DATABASE = H2` at :27. The copy is built at :34-64:
  - `RawSql.splitStatements` at :46;
  - `rows.load().writtenIn(referee)` at :50;
  - `step.texts(referee)` at :52-53;
  - a step-count check at :57-61;
  - a lazy `Once` at :67-84.
- Why it is here: the typed seed steps (`CsvSeed.Step`, //core:setup) exist only in the test planner. The `Edge` interface is in `//test-runner:test_plan`, whose dependencies are base, json, diagnostics, error, execution_plan, sql and values (/home/user/legend-lite/test-runner/BUILD.bazel:66-72). Setup is not among them, so the typed steps cannot cross the hook today.
- What moving it takes: see slice B. The typed steps reduce to //core:sql types and strings:
  - `CsvSeed.Step.Schema(SqlDdl)` and `Clear(SqlDml.DeleteAll)` (CORE/setup/CsvSeed.java:59, 63);
  - `Rows`, which becomes `List<SqlDml.InsertValues>` plus the table name (`RowLoad.inserts()` :69, `where()` :257);
  - `Sql(text)`.
- `Edge.seed` can take those. The edge then renders H2 itself, as it already does with `Databases.dialect` (CH/HarnessText.java:58).
- Hook? No. It is the same hook and the same call site, with a different parameter type.

**T2. `testplan/EffectPlanner.java`**
- What it does for the referee:
  - `Statement(executed, recorded, ddl)` at :56; the `ddl` field is never read.
  - `refereeDdl()` returns `Databases.dialect(RefereeCopy.DATABASE)` at :59-63.
  - `ddl()` at :252-254 renders every DDL statement twice, eagerly, on every session, the product's included.
  - `PlannedLoad.referee` builds a supplier for an H2 `csvLoad` at :162-164 and :222-233, and refuses with `DialectCapability` at :227-229.
- Why it is here: the ledger's DDL spelling is chosen at planning.
- What moving it takes:
  - `Edge.effect` takes the typed `SqlDdl` or the authored text, and the edge renders it.
  - The `csvLoad` copy is passed as `SqlDml.LoadCsv` plus its `DataRef`, both in //core:sql and //core:execution_plan.
  - Delete `refereeDdl`, `recorded` and `ddl`.
- Hook? No.

**T3. `testplan/TestKinds.java`**
- What it does for the referee:
  - a `seeds` map at :76-80;
  - `Seeded(steps, referee)` at :87-91;
  - `RefereeCopy.of` at :527;
  - `seeds.put(setup, planned.referee())` at :545;
  - `seeds()` at :642-645;
  - the load copy at :657;
  - `Recorded(s.recorded(), isSingleQuery)` at :672-673.
- Why it is here: it plans the body's setups.
- What moving it takes: it carries typed steps instead of a supplier of the H2 copy (slice B).
- Hook? No.

**T4. `testplan/TestDoor.java`**
- What it does for the referee:
  - `Recorded` at :44 and `Effect` at :49;
  - `if (edge.records())` at :246-257, which calls `edge.effect` and `edge.seed(copy.get())`;
  - `unseededLoads` at :280-289;
  - the `byStep` check at :293-306.
- Why it is here: the door plans the records into the test plan.
- What moving it takes: delete the `records()` branch and always hand the edge the typed effects and seeds. `NoEdge` answers `List.of()`.
- Hook? Fewer call sites: Edge 8 -> 4 (slice B), and WHAT_AM_I -1.

**T5. `testexec/TestRunner.java`**
- What it does for the referee:
  - the `Edge` parameter at :57 and :84;
  - the `Moved` constructor check at :156-162, which refuses a plan that carries records but is run with no edge;
  - `seeded` at :404-419;
  - `effectRan` at :422-441.
- Why it is here: the runner owns the program sink.
- What moving it takes: pass `extensionsByStep().getOrDefault(step, List.of())` with no `records()` check. Two refusals move:
  - "ran with no ledger texts planned" moves to CompatEdge (`seedOf` already refuses);
  - "records planned with no edge" moves to NoEdge, which refuses a non-empty list. NoEdge throws today (TR/testexecutionplan/NoEdge.java).
  - The system-store skip (`systemStore(step)`) is a fact of the plan, not a flag, and stays.
- Hook? Fewer call sites, as T4.

**T6. `testexecutionplan/Edge.java` (42 lines) and `NoEdge.java` (48 lines)**
- What it does for the referee: the hook itself. `records()` at :21 is a "what am I" method (OneSeamLedgerTest :266).
- Why it is here: the runner calls its run half.
- What moving it takes: change the parameter types (T1, T2) and delete `records()`. Deleting the whole hook is slice F.
- Hook? It is an existing hook; only shrinks are proposed.

**T7. `testexecutionplan/Extension` (16), `ExtensionCodec` (23), `TestPlan.extensionsByStep` (:27, 45, 57, 66), `TestPlanJson` extensions (:167-169) and the ServiceLoader codecs (:340-401)**
- What they do for the referee: the ledger records ride the test plan. The same rails carry `SqlTextAtTheDoor.Judged` and the print rule's `Printed.print`.
- Why they are here: the plan is data.
- What moving them takes: they stay while any edge record rides the plan. They are shared with the print rule.
- Hook? No change.

**T8. `testplan/EdgeJudgedPlans.java` (86 lines)**
- What it does for the referee: it plans the claimed assert's sides, and calls `withOwnQueryLets` at :43.
- Why it is here: it plans `TypedJudgedAtEdge`, C3's node.
- What moving it takes: stays (it is the generic plan of the door's note). Inline C2.
- Hook? No.

**T9. `testplan/PlanningOptions.java:34, 45` (`edge`), `testdoor/ExecuteOptions.java` (`edge` at :28-35 and :42, `recording(edge, stores)` at :115-118, ruled READ_API at EdgeOnlyMembersTest :410)**
- What they do for the referee: they carry the Edge to planning.
- Why they are here: the Edge is handed in.
- What moving them takes: they stay while the Edge's planning half exists (slice F deletes them).
- Hook? No.

**T10. `testdoor/TestExecution.java`**
- What it does for the referee: an `EdgeRun referee` parameter on `runProgram` (:46-57), `runBody` (:97) and `runFixture` (:105).
- Why it is here: EdgeRun carries `judged` (the referee's), `printed` (the print rule's) and `caught`.
- What moving it takes: a rename only; the run is shared.
- Hook? No.

**T11. `testexecutionplan/TestCensus.java:34` `ULP_FIRINGS`**
- What it does for the referee: it counts the S132 rendered-text 2-ULP.
- Its only writer is /home/user/legend-lite/compatibility/test-runner/src/main/java/com/legend/compat/CompiledPureHostForms.java:35.
- Why it is here: the census class lives in the test runner.
- What moving it takes: move the counter to compat, or delete it.
- Hook? No.

**T12. `testexecutionplan/AssertListener.java` `declined` (:29) and `refereed` (:42) (item 4.3)**
- What it does for the referee: it reports a SQL-text verdict's outcome to the listener.
- Who calls it: CH/SqlTextRuns.java:54 (`refereed`) and :66-71 (`declinedTo`), CH/Appeals.java:63-71.
- Why it is here: the listener interface is the test runner's.
- What moving it takes: delete both, and have the referee report to the harness itself, as `ReplayReferee.EMPTY_MATCHES` already does (SPEC/harness/ReplayReferee.java:452-460). The harness knows the current test (`RefereeVerify.CURRENT_TEST`, read at SPEC/harness/RefereeVerify.java:200).
- Hook? No. It shrinks a reporting surface.

**T13. `test/PureTestRunner.java`**
- What it does for the referee:
  - `Verdict(..., declinedReason, refereeOutcome, unjudgedReason)` at :71-73;
  - `Result(..., refereeMatched)` at :80-84;
  - `refereedAhead` and `declinedAhead` at :350-353;
  - `"MATCH".equals(outcome)` at :395;
  - `refereeMatched[0]` at :417, :425 and :427.
- Who reads them: the corpus's strength ladder (SPEC/rcorpus/MinimalCorpus.java:716-737) and the UNWITNESSED rule (:697-707).
- What moving it takes: as T12. The ladder reads the harness's own per-test map.
- Hook? No.

**T14. `testexec/IsolatedRun.java`**
- What it does for the referee: `Report { ..., DECLINED, ..., REFEREED }` at :40, handlers at :61-74, a filter at :78-80, forwarding at :119-121, and `describe` at :188-190.
- Why it is here: it mirrors the listener.
- What moving it takes: deletion. Compatibility runs host-judge-only (CH/AppealRun.java:33 calls `HostJudgeAlone.required`), so by my reading an isolated run never sees REFEREED. I have not checked that at run time.
- Hook? No.

**T15. `test/TestObserver.java`**
- Its events:
  - `sessionBegan` :29, `sessionEnding` :33, `privateWorkspace` :38;
  - `bodyStarting` :48, `bodyPassed` :53, `bodyFailed` :58, `bodyFinished` :63.
- Where PureTestRunner calls them: :170, 178, 313, 329, 330, 354, 420 and 430.
- What it does for the referee: its only real implementer is `MinimalCorpus.CorpusObserver` (SPEC/rcorpus/MinimalCorpus.java:543-677). There, `bodyStarting`, `bodyPassed` and `bodyFailed` drive:
  - `ReplayReferee.beginAttempt`, which sets `setAutoCommit(false)` (ReplayReferee.java:104-110);
  - `commitAttempt` (:124-127);
  - `rollbackAttempt` (:139-152).
  These act on the lane session's JDBC connection through `TestSessions.connectionOf` (MinimalCorpus :627, 639, 651).
- Why it is here: the observer is the runner's.
- What moving it takes: a ruling, not a move. The attempt bracket is test isolation that moves verdicts (census #16-18).
- Hook? Already a hook (the harness seam's).

**T16. Not the referee's (listed so nobody moves them by mistake)**
- `UpstreamPlans` (45), `NoUpstreamPlans` (43) and `SeedSqlForms` (97): legend-engine's setUpDataSQLs text.
- `PrintedAnswer` (141): the print rule.
- `CanonicalDivergence` (488): the R1 byte-channel instrument, item 4.4. It is called at TR/testexec/AssertRuns.java:164 and at HostJudgments.java:253, 570, 630 and 810.
- `test/Audience` (47): the harness's door table (options, edgeRun, admitted). It is shared, not the referee's.

## 2. The referee's leniencies

The ceilings are tests, not firings, from SPEC/rcorpus/MinimalCorpusTest.java:
- DuckDB lane (PLATFORM): :818-820.
- H2 lane (REFEREE): :821-830.
- Pinned by `pinChannels` at :638-720. Faults are pinned at zero at :684-688.

RV = SPEC/harness/RefereeVerify.java. RR = SPEC/harness/ReplayReferee.java.

**L1. Multiset compare of an unordered chain**
- What it accepts: rows compared in any order when the chain has no sort.
- Where: `ord("unordered-chain")` at RV:757 (graph) and :924 (tabular), with the sorts at :759-764 and :926-931.
- Register: S131 covers it in substance: an unsorted actual side compares as a multiset, "backwards-compatibility mode's alone" (narrowed 2026-11-05). S131 names the judges' classes, not RefereeVerify.
- Tests reaching it: 1,342 (census 6.2 #29). There is an exact register file per lane (MinimalCorpusTest:133-139).
- Needs: add `RefereeVerify` to S131's places, wording only. Tightening: none; this is the ruled meaning.

**L2. Leftover rows paired at 2 ULP**
- What it accepts: two Float cells within 2 ULP.
- Where: `residuePaired` at RV:968-970, `unpaired` at :977-1020 (tag at :1017), `cellEquals2Ulp` at :1043-1056.
- Register: none.
  - S15 deleted the 2-ULP for Float values on every route (2026-11-24).
  - S132 keeps only the rendered-text half (`edge/UpstreamRenderedTexts`).
  - The census (2.3) calls this a contradiction of S15.
- Tests reaching it: 17 of 23 on DuckDB and 5 of 5 on H2 (census). 14 of the DuckDB 17 are on the fail roster already. 3 pass because of it: `groupBy::testGroupByWithWavgAggregation`, `tds::groupBy::testGroupByWithWavgAggregation` and `tds::groupBy::testGroupByWithMultipleWavgAggregation`. H2's split: not checked.
- Needs: either a row (the referee pairs at 2 ULP because legend-engine's H2 golden and lite compute in doubles), or deletion, which moves 3 DuckDB passes to fail plus H2's unknown share.

**L3. Microsecond floor**
- What it accepts: an H2 cell's digits 7 to 9 are dropped.
- Where: `norm` at RV:1503-1517 (tag at :1516).
- Register: none. There is no GATES entry either (grep of docs/GATES.md for "micro-floor": none). S181 is about seed cells, not answers.
- Tests reaching it: 7 on each lane, all passing (census). Ceiling 7 (MinimalCorpusTest:819, :829).
- Needs: a row naming DuckDB's microsecond TIMESTAMP against H2's nanoseconds. Not checked: why it fires on the H2 lane, where both sides are H2 (RV:1508-1512 says it does). Deletion moves up to 7 per lane.

**L4. The type dropped in normalisation**
- What it accepts: numbers compared through a stripped BigDecimal text. Our side has been typed in the tabular compare since T1, but not on the graph path.
- Where: `norm` at RV:1452-1478.
- Register: none.
- Tests reaching it: not measured.
- Needs: a row, or a typed compare on the graph path.

**L5. The golden's bookkeeping columns dropped**
- What it accepts: extra golden columns.
- Where: `bookkeepingAlias` at RV:497-505.
- Register: none.
- Tests reaching it: not measured.
- Needs: a row (a shape alignment, not a value).

**L6. Milestoning coordinates removed from the frame**
- What it accepts: legend-engine's milestoning columns.
- Where: RV:621-626.
- Register: none.
- Tests reaching it: not measured.
- Needs: a row.

**L7. Graph stitch keys dropped**
- What it accepts: the golden's stitch keys.
- Where: RV:636-642 (`verdict("golden-stitch-keys-dropped")` at :641).
- Register: none.
- Tests reaching it: ceiling 8 per lane (MinimalCorpusTest:820, :830); the firings themselves are not checked.
- Needs: a row.

**L8. Fan-out collapsed**
- What it accepts: a golden fan-out read as one.
- Where: RV:700-710, 733-736, 746-751, 765-770.
- Register: none.
- Tests reaching it: ceiling 1 per lane.
- Needs: a row.

**L9. Page membership**
- What it accepts: a page over ties or over an unsorted chain, judged by membership.
- Where: RV:1214-1229 (:1229).
- Register: none. It is a GATES ruling (docs/GATES.md:745, batch 131, 2026-09-08, the user: "okay to land and then fix, but we have to fix").
- Tests reaching it: 45 firings (census).
- Needs: the fix the ruling owes, or a row.

**L10. Ordered compare with keys it cannot map**
- What it accepts: nothing any more. Since 2026-12-05 these are compared in sequence and fail by name.
- Where: RV:740-755, 911-919, 1091-1112.
- Register: the user's ruling of 2026-11-20.
- Tests reaching it: 8 (census).
- Needs: nothing; it is no longer a leniency.

**L11. Empty against empty**
- What it accepts: both sides empty counts as MATCH.
- Where: `EMPTY_MATCHES` at RR:452-460.
- Register: none.
- Tests reaching it: 114, of which 75 have no other witness (census). Those 75 are already reported UNWITNESSED (MinimalCorpus:697-707).
- Needs: nothing more; the reporting is already tightened.

**L12. Zone shift of a golden temp-table seed in Java**
- What it accepts: a seed moved into the connection's zone.
- Where: `inZone` at RR:709-715, used at :684.
- Register: none.
- Tests reaching it: not measured.
- Needs: a row, or the database does the shift.

**L13. The H2 golden as the oracle**
- What it accepts: legend-engine's SQL on H2 as the truth.
- Where: the replay itself.
- Register: S380 (the SQL-text appeal runs legend-engine's SQL on its own H2 and compares rows). S471 is one accepted row where the rows differ.
- Tests reaching it: 1,596 MATCH, 13 DIVERGED, 28 DECLINED, 255 with no other witness (census #28).
- Needs: nothing.

**L14. Rendered-text 2-ULP**
- What it accepts: Float cells within 2 ULP in a printed text.
- Where: /home/user/legend-lite/compatibility/test-runner/src/main/java/com/legend/compat/CompiledPureHostForms.java:21 and :28-41. It writes TestCensus.ULP_FIRINGS (T11).
- Register: S132 (its remaining half).
- Tests reaching it: 14 on DuckDB and 3 on H2 (S132's text).
- Needs: nothing; it goes when S132 says.

Register rows I read: S14, S15, S118, S131, S132, S137, S139, S144, S181, S187, S307, S380, S399, S446 and S471. I grepped for ULP, micro-floor, stitch, fan-out, unordered-chain, EMPTY_MATCHES, inZone, page-membership and bookkeeping (docs/SEMANTICS_REGISTER.md). No other row names a referee leniency. I did not read every row.

## 3. The plan, in slices, ordered

What judges each slice:
- the rosters of `//spec:corpus_duckdb` and `//spec:corpus_h2`, unchanged unless the slice says otherwise;
- the referee's printed census lines on each lane: `[corpus2] leniency-tests ...`, `referee-faults=0`, `text-decided-tests ...`, and the strength ladder (REFEREE_STRENGTH {944, 22, 27} at MinimalCorpusTest:630);
- `//compatibility/test-runner:guardrails`, where OneSeamLedgerTest, CoreContractLedgerTest and the System* guards live;
- `//core:guardrails`.

Before each slice runs, save the base commit's corpus output (both lanes) and compare it line by line with the new run.

**Slice A: plain moves and deletions.** Size S, about 150-250 lines. No verdict should move.
1. C4: move `SqlTextInputs` to `com.legend.compat`, with its guard rows (ArchitectureTest :1139-1140, JavaEvalLedgerTest, SystemJavaEvalLedgerTest, EdgeOnlyMembersTest :93-98).
2. C2: delete `PlanEnv.withOwnQueryLets` and inline it at EdgeJudgedPlans:43.
3. C5: delete `RowLoad.writtenIn`; RefereeCopy maps `inserts()` through `render` (interim, until slice B).
4. T2: delete the dead `Statement.ddl` field.
5. T11: move or delete `ULP_FIRINGS`.
6. C8: delete the comments that describe what has moved.

Measure:
- the corpus rosters and census lines identical;
- CoreContractLedgerTest count 9 shrinks: pin it down in the same commit;
- OneSeamLedgerTest unchanged.

**Slice B: the H2 spelling and the `records()` flag leave the test runner.** Size S-M, about 400-600 lines.
1. Give `Edge.effect` and `Edge.seed` typed //core:sql parameters: a small sealed type in testexecutionplan with the arms `Authored(text)`, `Ddl(SqlDdl)`, `Clear(SqlDml.DeleteAll)`, `Rows(List<SqlDml.InsertValues>, String table)` and `Csv(SqlDml.LoadCsv, DataRef, long limit)`. test_plan already depends on //core:sql and //core:execution_plan (test-runner/BUILD.bazel:70-71).
2. CompatEdge renders H2 and builds the same `RefereeLoad` and `EffectTexts` records as today.
3. Delete:
   - `RefereeCopy` and RefereeCopyTest's subject;
   - `EffectPlanner.refereeDdl`, the eager second render at :252-254, `Statement.recorded`;
   - the `PlannedLoad.referee` supplier;
   - `TestKinds`' `Seeded.referee`.
4. Delete `Edge#records`:
   - NoEdge answers `List.of()` at planning and refuses a non-empty list at run;
   - the runner passes `getOrDefault(step, List.of())`;
   - CompatEdge refuses an empty list for a step that ran.

Result:
- Edge call sites 8 -> 4;
- WHAT_AM_I -1;
- the product's sessions stop rendering every DDL in H2.

Guard rows naming RefereeCopy move to the compat class with a dated note: SystemDatabaseOwners.REFEREE_COPY, SystemDialectBoundaryTest, SystemJavaEvalLedgerTest, SystemCodeShapeGuardrailTest ("RefereeCopy.made"), and core's DialectBoundaryTest, JavaEvalLedgerTest and TestBackendsTest (rows not read one by one).

Not checked: whether compat reaching `LoadSteps.Builder`, `LoadSteps.reads` and `SqlDialect.render(SqlDml)` adds members to count 9. If it does, they are a swap for the members the test runner stops reaching, and the pin moves with a dated note.

Measure:
- spike 1 (byte-equal ledgers);
- both corpus rosters and every census line identical;
- the guards with Edge pinned at 4.

**Slice C: the referee's reporting leaves product-shaped types.** Size S, about 200-300 lines.
1. Delete:
   - `AssertListener.declined` and `refereed` (T12);
   - the `Verdict` and `Result` referee fields, the "MATCH" literal and the ahead maps (T13);
   - IsolatedRun's DECLINED and REFEREED (T14);
   - `EdgeRun.open`'s `callers` parameter (CH/AppealRun.java:31-35).
2. The referee writes its outcome per test into a harness map keyed by `CURRENT_TEST`, as EMPTY_MATCHES does. The ladder (MinimalCorpus:697-737) reads that map.

Measure:
- the strength-ladder counts and UNWITNESSED 75 identical on both lanes;
- spike 3 first.

**Slice D: core's `answeredRows`.** Size S in core (PlanRunner :473-543, ProgramRunner :138, :608) plus CompatEdge. Gated by spike 2.
- `ProgramSink.seeded(int step, List<Boolean>)` becomes `seeded(int step)`, or a count of steps that ran if spike 2 shows a partial seed can matter.
- CompatEdge classifies each statement with `RawSql.isSingleQuery`, as effects do (TestKinds:672-673).

Measure: corpus rosters and census identical; core's ProgramRunnerTest.

**Slice E: rulings, not moves.** No code until ruled.
- (i) TestObserver's session and attempt events, and the attempt bracket on the lane's connection (T15; census #16-18).
- (ii) C3 / item 3.4.
- (iii) The leniencies' rows, or their tightening (section 2): L2 moves 3 DuckDB passes plus an unknown H2 share; L3 moves up to 7 per lane; L4-L8 and L12 not measured.

**Slice F: Edge's last 4 call sites (optional).** Size L. Design first.

Under the one-seam finish line, calls into a hook from outside its place must reach 0. Edge's call sites are in the test runner, so they all count. Deleting them means the edge builds its ledger with no planning or run callback. Two routes:
- (a) The edge plans its own H2 copy, through the public `TestExecution.planBody` for an H2 runtime, and reads which steps ran from the verdict's position. Risks:
  - double planning time;
  - lite's H2 dialect refusing a body the lane plans (CLAUDE mistake 12: list operations not written yet);
  - step alignment.
- (b) Snapshot the lane's tables into H2 at the referee's moment. This loses the referee's independence from the lane's loads, and it is a rebuild, which is out of scope.

Neither is recommended before slices A-D land. Splitting Edge into a planning-side and a run-side type would add a hook type, which needs the user's word, and moves nothing to zero.

## 4. Spikes worth running first

**Spike 1: byte-equal ledgers (gates slice B).**
1. Dump each body's RawLedger texts (statements, query flags, file reads), keyed by test, on both lanes, at the base commit.
2. Dump them again after slice B's draft.

Pass: every ledger identical, byte for byte. Fail: any difference. Read each before deciding.

**Spike 2: query flags from text (gates slice D).** For every seed statement CompatEdge records:
- compare `answeredRows.get(i)` with `RawSql.isSingleQuery(text)`;
- list every seed that failed part-way, and whether a later SQL-text assert in the same ledger scope replays it.

Pass: 0 disagreements and 0 partial seeds that are read later. Fail: any of either.

**Spike 3: per-test reporting is enough (gates slice C).** The ladder's three readings (`declinedReason`, `refereeOutcome`, `refereeMatched`) can be per verdict. Recompute the ladder and UNWITNESSED from a per-test map only.

Pass: identical counts on both lanes. Fail: a different count, which means per-verdict keys are needed (the forwarded `verdict` events can carry them).

**Spike 4: which leniencies decide a verdict.** Turn each of L2, L3, L4, L5, L6, L7, L8, L9 and L12 off in turn and run both lanes' rosters (corpus_one for the census-named tests first).

Pass: for each, a list of tests that move. That list is the evidence for the row or for the tightening. A leniency that moves nothing can be deleted.

**Spike 5: is ResultEnvelopeSplice's sql arm still reached (C9)?**
1. Count the firings of `sqlProducerCall` and the arm at :494-510 on both corpus lanes.
2. Grep the product's users of `$r.activities...sql()`.

Pass: 0 firings and no product user, so delete. Fail: a firing, so name its user.

## 5. Ten-line summary

1. Core carries six real referee leaks (C1, C2, C4, C5, C9 to check, C8 comments). C3 is a seam note, and C6 is a product codec.
2. The largest test-runner leak is the H2 spelling: `RefereeCopy`, and `EffectPlanner` rendering every DDL twice, eagerly, on every session.
3. Edge's typed parameters can be //core:sql types, which test_plan already depends on. The H2 rendering then moves into CompatEdge with no new hook.
4. Deleting `Edge#records` takes Edge from 8 call sites to 4 and WHAT_AM_I down by one. NoEdge answers empty lists.
5. The referee's reporting (AssertListener, Verdict and Result fields, IsolatedRun) can move into the harness's own per-test map.
6. Core's `answeredRows` can go if the edge classifies statements by text, as effects already do (spike 2).
7. Leniencies with no register row: 2-ULP pairing (3 DuckDB passes depend on it), micro-floor (7 per lane), type-dropping norm, dropped columns, stitch, fan-out, page membership, inZone.
8. S131 covers the unordered multiset in substance (1,342 tests). S380 covers the H2 oracle. Empty-match is already reported UNWITNESSED.
9. Order: A plain moves, B the H2 spelling and the flag, C reporting, D answeredRows, then E rulings. F (Edge to zero) is a design for later.
10. Every slice is measured by identical corpus rosters, the referee census lines and the guard pins. Spikes 1-3 gate B to D.
