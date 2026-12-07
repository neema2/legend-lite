# Piece 2(b), built: one rule plans every program, whoever wrote it (2026-12-06)

Scratch branch `claude/build-piece2b-f4703r`, on `main` at `e515db55`. No PR, nothing on `main`. The brief is the
orchestrator's of 2026-12-06, written after the user's rulings on `FOR-THE-USER.md` (on `claude/c07-wip-z7trsb`). The
spike (`claude/spike-piece2b-f4703r`, 41 commits behind `main`) was the starting point. This build is on `main`. The
placement probe used for the measurements is on `claude/build-piece2b-probe-f4703r` (`648ac3c3`, `f36c1ff6`). It is
scratch only and never landed.

## The numbers

| Measure | `main` (`e515db55`) | this build |
|---|---|---|
| **The planner's questions of a program** (`PlannerQuestionsLedgerTest`, new, compiled classes, pinned exactly; `main`'s column read from its sources) | | |
| `ProgramKinds` methods | 6 | **5** |
| `ProgramKinds` "what am I" methods | 3 (`answersAsATest`, `ownsItsTarget`, `catalogPreloaded`) | **2** |
| the planner's call sites of `ProgramKinds` | 13 | **9** |
| call sites of `PlanMaker.program` / `PlanMaker.answer` / `UserCallInliner.forVerdictSource` | 1 / 1 / 1 | 1 / 1 / 1 |
| members named as the deleted question (`answersAsATest`, `asATestAnswers`, `ofTestBody`, `ofATestBody`, `testBody`, `stampedTestCode`, `unplannedOnTheTestDoor`, `frameAnswered`) | 10 | **0** |
| **The one-seam ledger, the old measure** (`OneSeamLedgerTest`) | hooks 22 -> target 4; call sites 93 -> target 4 | unchanged: hooks 22, call sites 93 (no hook, flag or call site added or removed) |
| **`CoreContractLedgerTest`** count 9 / count 5's doors | 1,400 / 255 | 1,400 / 255 (`asATestAnswers` no longer called, `ProductStatements.handleRefused` called by the judges' side road: net zero, section 6) |
| `SystemArchitectureTest`'s protocol nodes built by hand in `PureTestRunner` | 2 | **1** (the fixture written through the parser, decision 4) |
| parser equivalence, own_corpus.matched | 3,445 | 3,450 (the new tests' models; a floor rising, the user's standing word) |
| **EFFECTIVE meaning changes against the old test rule** (the spike's ABSTRACT/EFFECTIVE probe, re-built for this rule) | -- | see below |
| the test runner's 48 test targets + PCT channel B (examined 349,887 placements) | -- | **0** |
| corpus DuckDB (examined: not totalled, the pass's log ends before the shutdown line) | spike: 68 statements in 35 tests | **66 statements in 34 tests, every one INSIDE a query handed over (section 2); around a boundary: 0** |
| corpus H2 (examined 361,200) | spike: 68 in 35 | **66 in 34**, the same list line for line |
| pins moved up | -- | **none** (CORRECTED 2026-12-07, the backfill audit of #157: one moved up -- `CoreContractLedgerTest` count 9, 1,399 -> 1,400 in 760f9513, without the user's word, paying for the new reach `ProductStatements.handleRefused` from `BodyDriver`; the reach was removed and the pin taken down by two, 1,398 -> 1,396 (`handleRefused` and `Prepared$Handle#type()`; "by one" until the build audit of 2026-12-07 corrected it), in `docs/records/build-audit-backfill-2026-12-07/BUILD.md`, item D) |

## 1. What was built

**The question is deleted.** `ProgramKinds.answersAsATest` is gone, together with everything that carried it:
- `TestKinds`' override;
- `ProgramFrames.testBody` and `ofATestBody`;
- the `testBody` parameter of `ProgramState`, `FramePlanner.chain` and `ExecuteChainAssembly.chain`;
- `UserCallInliner.ofTestBody`, with `stampAroundFrames`, `stampedTestCode` and the `testLets` count;
- `ProductStatements.prepare`'s `frameAnswered`, and `asATestAnswers`;
- `PlanMaker.unplannedOnTheTestDoor`, and `answerOf`'s `asATest`.

`PlanMaker.planStatement` no longer takes the kinds.

**Decision 1A: the frame boundary, marked in the typed tree.** `TypedFrom` gains one component, `executeRows`. It says
that the envelope is an `execute(...)`'s query, and that its rows are a value the code around it reads.
- **Where it is written:** where the execute's chain is assembled, `ExecuteChainAssembly.chain`. That is either the
  envelope the chain wraps the query in, or each of the query's own envelopes on its pipeline.
- **Where it is kept:** by every rebuild: `withSource`, `withChildren`, `withInfo`, `withContext`, `withExecutedExtent`
  and `withExtentFrame`. The resolver's rebuild and the class frame's extent now go through these methods instead of the
  record's constructor.
- **No identity map.** A later rewrite that rebuilds the node keeps the mark. Code that builds a fresh `TypedFrom` from
  parts must set it itself.
- **Who reads it:** only the inliner's placement. The resolver and the lowering never read it.

**The one rule** (`UserCallInliner.stampedIfStoreFree`) applies to every statement of every program.

A **boundary** is any of these:
- a marked `TypedFrom`, which is a frame;
- a `TypedFrameRef`, which is a planned frame's CTE;
- a `TypedTableSwap`, which is the test-data generator re-running a query over its slice;
- a call that hands a query over and still stands, together with its arguments (`NativeFn.Handle.handsAQuery`):
  - `execute`, `executeLegendQuery`, `executionPlan::execute`;
  - `executionPlan`, `toSQL`, `toSQLString` and its forms;
  - new in this build: `scanRelations`, `scanProperties`, `scanColumns`;
- a lambda that reads a store and is held as a property value of a constructed instance (1b (iii), below).

How a statement is placed:
- **If it holds a boundary,** it is part of a store query only where it reads a store *outside* its boundaries, or reads
  a fragment. Otherwise, every call around the boundaries is placed outside any store query (Pure's meaning), and each
  boundary is left as the store's.
- **If it holds no boundary,** it keeps the query rule exactly as on `main`.

The reader's own calls over a frame (`toOne`, `at`, `size`, a filter) are not part of the frame. They stand outside the
marked envelope, so they count as code around it.

**Sub-decision 1b (iii): a query handed over as code.** Upstream was read first (section 3). Three changes:
- the lineage scans join `handsAQuery`, so the call is a boundary, as `executionPlan` and `toSQLString` already were;
- a lambda that reads a store and is held as a property value of a `^Instance(...)` or a copy is a boundary
  (`UserCallInliner.handedAsCode`). This is the same shape that `StatementEffects.reachesRunning` already skips;
- the test-data generator's re-run query (`TypedTableSwap`) is a frame.

AUDIT-SPIKE2's case `functions::sqlstring::testToSQLStringWithAggregation` is now placed outside. The `==` in
`testCasesForDocGeneration()->filter(c|$c.id==$testCaseId)` sits around the stored lambdas and is Pure's again. It has
left the list of meaning changes (the spike's 68 included it; this build's 66 do not).

**Decision 3A: `print` answers no row on every road.** In `ProductStatements.constant`, a one-valued constant with no
value has no row. That is one place, and every road goes through it: the query road, a product program, a written
assert side and a test body all answer `|print('x')` with no row (Pure's `[]`).

**Decision 2 (RULED 2026-12-06 ~15:05Z, "Yes whole result"): a last bare `execute(...)` answers Pure's whole Result,
on every road.** One rule, in one place, `ProductStatements.wholeResult`, applied after inlining on every road (the
product's query road, a program's last statement, a written assert side, an output's copy, the test-data route, and so
pure/v1's execute):
- the execute's frame (`ProgramFrames.Recorder.inlineExecute`) is read as a `TypedResultValue`: its values (the
  frame's rows), and its one activity -- the SQL lite runs for the query (`relationalActivitySql`, S310) and its comment,
  the answering statement's trace stamp (a plan parameter, bound when the plan runs; the statement is stamped by it);
- the database builds one JSON object, `{"values": [{"col": value, ...}], "activities": [{"sql": ..., "comment": ...}]}`
  (`lowering.JsonEmission.resultValue`, the product's toJSON key-value vocabulary for the rows); the plan answers one
  object (`TdsResult` OBJECTS, its column the Result's type);
- no timing fields: an answer is repeatable (register row S486);
- the JSON writer writes its structure; CSV (lite's) and pure/v1's ARROW_IPC refuse it by name, "an execute(...)'s
  whole Result (an object holding a table) has no CSV form: answer its .values or its .activities instead"
  (`result.WholeResults`); pure/v1's JSON answer is legend-engine's json envelope around the object (its internal error
  there is gone);
- a Result whose values are a class's instances is refused by name (no rows to write without a graph fetch).
`frameAnswered`, the boolean that differed by road, is gone (section 1 above), and `TestKinds.openAnswer` with it.

**Decision 4 (RULED the same message, "refuse wherever answer read as long as doesn't change corpus results").** A
connection or runtime is refused by name, one wording (`ProductStatements.handleRefused`), wherever its answer is read:
the product's query, a program's last statement, a written assert side. An unread answer plans none: a handle before the
last statement plans no step (unchanged), and the test runner's fixture program is written THROUGH THE PARSER as
`{|<setup>(); true;}` (`PureTestRunner.deriveSetup`: no protocol node built by hand; the guard's count of them went
2 -> 1, a shrink). The user's condition held: both corpora's rosters byte-identical (measured on the decision-4 commit
`0fea636c`, and again with decision 2, section 5).

**One wording for the handle refusal.** `ProductStatements.handleRefused` is used both by `planned()` (the query road and
a program's last statement) and by `PlanMaker.answer` (a written assert side). The wording is "a <type> (an
orchestration handle) answered by a query: it has no value a plan can answer". `TestDoorTest` pins the product's
sentence exactly.

**The spike's Q5.** `unplannedOnTheTestDoor` is gone. A statement it used to refuse is now refused in the product road's
words (`ProductStatements.planned`).

**The guard.** `PlannerQuestionsLedgerTest` is one of compatibility's system guards. It reads the compiled classes, is
pinned exactly, and has a bite test, `theGuardSeesAPlantedQuestion`. The bite runs over a planted class,
`com.legend.planner.PlantedPlannerQuestion`, which asks each question once. The guard counts:
- `ProgramKinds`' methods, and its "what am I" methods;
- the planner's call sites of those methods;
- the call sites of `PlanMaker.program`, `PlanMaker.answer` and `UserCallInliner.forVerdictSource`;
- members named as the deleted question (expected 0).

**Stale comments fixed:**
- `UserCallInliner`: `inlineBody`, `inlineFrameQuery`;
- `ProductStatements`: `prepare`, `planned`, `constant`;
- `PlanMaker`: `planStatement`, `answerOf`, `answer`;
- `ProgramState`, `ProgramKinds`, `ProgramFrames`;
- `ExecuteChainAssembly.chain`, `FramePlanner.chain`;
- `BodyClass`'s note on the frame answer.

## 2. EFFECTIVE, every changed call (both corpora, identical)

The probe recomputes the deleted test rule beside the new rule at each place the old rule applied, and compares them:
- each test body's statement and let, except a frame's own query;
- each let of a frame's prefix;
- each assert side.

Each difference is listed with every differing call, marked `[in]` or `[around]` a boundary of the new tree.

| Where | Statements | Tests | The calls (old rule -> new rule) |
|---|---|---|---|
| inside a lineage scan's handed lambda (`scanRelations::test::*` 13 tests, `scanColumns::test::testQualifier`) | 42 | 14 | equality, `toOne`, `in`: each Pure's -> the store's |
| inside a test-data generator's re-run query (`testDataGeneration::tests::*`) | 8 | 5 | equality |
| the query an `executionPlan`/`toSQLString` assert hands over, planned as the SQL-text assert's own side by the corpus's referee (`executionPlan::tests::*` 7 tests, `groupBy::datePeriods::testGroupByWithFilterFunction_noDatePath`, `advanced::resultSourcing::relationalResultSourcingOfListExecutionPlan`) | 10 | 9 | equality 9, `in` 1 |
| a relation function handed by reference to `pkOfFunc` ("Bodies are never executed; `pkOfFunc()` only walks their expression tree", upstream `pkInferenceHelpers.pure:20`) (`mapping::relation::testAutoInferPK*`) | 6 | 6 | equality |

By call: equality 103 (`equalAsWritten` -> `equalAsWrittenInPlace` 97, a folded `true`/`false` -> `equalAsWrittenInPlace`
6), `toOne` -> `toOneAsTheDatabase` 8, `in` 3.

The probe's own `inside=` flag marks 50 of the 66 inside. It marks the last 16 rows (the referee's sides and
`pkOfFunc`) as "around", because there the handed query is the whole statement planned, with no boundary inside it.
Each of the 16 was read in the test's source (with the probe's verbose output, `PROBE_VERBOSE=1`). Each is a query's own
code that legend-engine never runs in Pure.

**Around a boundary: 0.** Every frame read, let or assert side that the old test rule placed around a frame is placed
the same way.

**What the 66 mean.** Inside a query handed over, the code now has the store's meaning. The old test rule gave it Pure's
meaning, and was wrong there: legend-engine translates that code to SQL, and the database computes it (ruling 1b (iii):
"its body is the store's meaning").
- No corpus outcome moved: both rosters are identical to `main`'s, and the runs with the probe matched `main`'s rosters
  file for file.

**Known limit, listed.** Six tests write their query's own `->from()` below other steps of the query:
- `fromMapping::testClassMappingsAreCorrectlyIsolated`, `testMappingFromQueriesViaMappingWithAssociationsOnly`: a
  `concatenate` of two `from`'d queries;
- `platform::operations::testIs(Not)EmptyForRelational_*`: four tests.

In these, each envelope is marked, but the steps above the envelopes (`concatenate`, `isEmpty`) are placed with the code
around. That is what the old rule did, so EFFECTIVE stays 0. A step there whose meaning differs by place would be placed
wrong. None of the steps in these tests does.

## 3. Ruling 1b: what upstream does with a query it is handed

Read in the pinned legend-engine sources (4.145.0, `git clone --branch legend-engine-4.145.0`, read only). Two
abbreviations:
- `CORE` = `legend-engine-core/legend-engine-core-pure/legend-engine-pure-code-compiled-core/src/main/resources/core/pure`;
- `REL` = `legend-engine-xts-relationalStore/.../legend-engine-xt-relationalStore-core-pure/src/main/resources/core_relational/relational`.

**None of the three families runs the handed query in Pure.** The query is walked, routed, translated to SQL or a plan,
and, where it runs, run by the database.

What upstream does evaluate in Pure (`reactivate`) are fragments:
- a `let` right-hand side that can run without a store;
- constant subexpressions (preeval);
- spec constructors (`agg(...)`, `col(...)`);
- the arguments of `from`/`with`.

Upstream does the same for an `execute(...)`'s query, so handed queries get exactly the treatment of a frame's query.
This matches 1b (iii), and it is lite's existing query rule for a query's own store-free lets.

- **Lineage.**
  - `scanRelations` receives the lambda at `REL/lineage/scanRelations/scanRelations.pure:74,79,341,346,352`.
  - The no-runtime overload walks it (`:82-93`, `CORE/lineage/helperFunctions.pure:35-56`, `CORE/lineage/scanProperties.pure:220`). It has no `eval`, `evaluate` or `reactivate`.
  - The runtime overload routes it and translates each store cluster with `toSQLQuery` (`:397-441`, `:418`). Its `let`
    statements are reactivated (`:401-412`, `:407`).
  - `scanProperties` takes a `ValueSpecification` (`CORE/lineage/scanProperties.pure:194-217`).
  - `scanColumns` takes a property tree (`REL/lineage/scanColumns/scanColumns.pure:30-42`). Its only `eval` is a debug
    message (`:220`).
- **Plan generation and SQL text.**
  - `executionPlan` (`CORE/executionPlan/executionPlan_generation.pure:25-176`) calls `routeFunction` (`:156`/`:162`),
    then turns each cluster into an execution node (`:182,185,311`). Platform clusters become plan nodes that the Java
    engine runs later. The `eval` at `:147` applies the runtime's preprocessing hook *to* the lambda.
  - `toSQLString` (`REL/transform/fromPure/toSQLString.pure:35-93`) calls `routeFunction` with a mock runtime, then
    `toSQL`, `toSQLQuery` and `sqlQueryToString` (`:95-153`). The one exception is a leading platform `let` cluster,
    which is executed through `router_execution.pure:65-69` (`reactivate`).
- **Test-data generation** (`REL/testDataGeneration/testDataGeneration.pure`).
  - It receives the lambda at `:104-216`, `:753`, `:800-853`.
  - It reads the parameters (`:232-254`) and calls `scanRelations` (`:187,219,803,831`). It builds its own SQL and runs
    it in the database (`executeInDb`, `:331-552`).
  - Seed generation wraps the query and runs it with `execute(...)` (`:226`, `:256-290`). The database computes that
    query.
  - The tests' `loadAndTestExecution` (`.../tests/testDataGeneration.pure:1784-1792`) runs the query's plan on H2.
- **AUDIT-SPIKE2's case** (`REL/transform/fromPure/tests/testToSQLString.pure`).
  - `TestCase.query` is a stored lambda (`:30-39`).
  - `runTestCaseById` (`:64-72`) is plain Pure over the records: `->filter(c|$c.id==$testCaseId)` (`:66`), then `toOne`
    (`:67-68`).
  - The stored query is only translated (`toSQLString`, `:70`).
  - So the `==` around it is Pure's, and this build places it there.

## 4. Moved answers (each pinned)

| Where | Expression | `main` | this build | Pinned by |
|---|---|---|---|---|
| the product's query road (every door), a product program, a written assert side | `\|print('x')`, `println` | one row holding a null cell (`[{"value":null}]`; CSV `value\n\n`) | no row (`[]`; CSV `value\n`), Pure's `Nil[0]`; the test body's answer, unchanged | `TestDoorTest.printAnswersNoRowOnEveryRoad` (both roads, equal constants); register S128 amended (draft wording), R21's note marked superseded |
| a product query at legend-engine's door that reads an inline `execute(...)`'s rows | `\|execute(\|m::P.all()->filter(p\|$p.id == 1), m::M, m::RT.runtimeValue, []).values->toOne().id == 1.0` | `true` (the database's `==`: on `main` a product statement holding a frame was placed whole by the query rule) | `false` (Pure's, around the frame: one rule for every program; RULED: register S462, the user 2026-12-03, "Okay agree with all": Pure's `false` outside a store query at legend-engine's door) | `FrameBoundaryTest.aProductQueryReadingAnInlineExecuteIsPuresAroundIt` (checked: with the frame's mark ignored it answers `true`) |
| a written assert side ending on a handle | `assert(... $c ...)` | refused, "... is an orchestration handle (T): it has no value to read" | refused, the one wording | `TestDoorTest` (both doors) |
| a program ending on a bare `execute(...)` of a relation query: the product's query road (every door) | `\|execute(\|m::P.all()->filter(...)->project([p\|$p.name], ['name']), m::M, s::RT.runtimeValue, [])` | an internal error, "no scalar lowering registered for resolved overload 'meta::pure::router::execute'" | one object, Pure's Result: `[{"values":[{"name":"Acme"}],"activities":[{"sql":"SELECT t0.NAME AS name\nFROM T AS t0\nWHERE t0.NAME = 'Acme'","comment":"<the run's stamp>"}]}]`; CSV refused by name | `planner.WholeResultTest` (S486) |
| the same at pure/v1's execute | `\|execute(\|x::Firm.all()->project(...), x::M, x::RT.runtimeValue, [])` | 500, an internal error | 200, `{"builder":{"_type":"json"},"values":{"values":[{"name":"Acme"}],"activities":[{"sql":...,"comment":...}]}}`; ARROW_IPC 500, refused by name | `edge.PureMeaningEngineTest.aLastExecuteAnswersItsWholeResultAtPureV1` |
| the same as a test body's last statement (the test door) | `{\| execute(\|m::Person.all()->project(...), ...);}` | the frame's 3 rows | one object, the Result: its 3 values and its one activity | `exec.ExecuteFrameTest.executeInResultPosition` (re-pinned) |
| a test body (or a setup's fixture) ending on a handle | `{\| let c = ^TestDatabaseConnection(...); $c;}` | no value, no row (the test door alone) | refused by name, the product's one wording, on both doors; a setup's answer is unread (`{\|setup(); true;}`) and plans none | `TestDoorTest.aProgramEndingOnAHandleIsRefusedOnEveryDoorWhereItsAnswerIsRead`, `aHandleBeforeTheLastStatementPlansNoStep` |
| a query's OWN `->from(...)` in a test body at legend-engine's door (the audit's B2, REVERTED by the orchestrator's correction of 2026-12-06) | `{\| assert(m::P.all()->filter(p\|$p.id == 1)->from(m::M, m::RT.runtimeValue)->toOne().id == 1.0);}` | Pure's: `false` (the old test rule placed a test body's code around every frame outside any store query) | the database's: `true`, legend-engine's answer (only a handed-over query is a boundary, ruling 1b (iii); a query's own `->from(...)` is not: legend-engine's router puts the code after a `from` in the store's cluster: `from` routes its argument under a store strategy (`core/pure/router/store/routing.pure`:688-735), and a function over one store cluster joins it where the store supports it (`core/pure/router/store/cluster.pure`:318); relational's `supports` (`core_relational/relational/contract/storeContract.pure`:62, 215-222) reads `supportedFunctions` (`pureToSQLQuery/pureToSQLQuery.pure`:9947-9976), which hold `equal` (:10791), `toOne` (:10793) and `substring` (:10642); only `at` defers to the platform after a routed value (:10441-10443; `router/tests/testRouting.pure`:220-231) -- READ in the pinned sources, 2026-12-06) | `FrameBoundaryTest.aQuerysOwnFromIsNotABoundary_theDatabasesMeaningAfterIt` (renamed 2026-12-07; `aQuerysOwnFromIsTheStoresAsLegendEnginesRouterPlacesIt` until then) |
| the same as a product query at legend-engine's door | `\|m::P.all()->filter(...)->from(m::M, m::RT.runtimeValue)->toOne().id == 1.0` | `true` (the database's `==`) | `true`, UNCHANGED (as the router above) | `FrameBoundaryTest.aQuerysOwnFromIsNotABoundary_theDatabasesMeaningAfterIt` (renamed 2026-12-07; `aQuerysOwnFromIsTheStoresAsLegendEnginesRouterPlacesIt` until then) |
| code around a query handed to `toSQLString` (legend-engine's door) | `{\| assertFalse(toSQLString(\|m::P.all()->project(...), m::M, DatabaseType.H2, [])->size() == 1.0);}` | Pure's (the old test rule); the database's under the query rule | Pure's (a boundary, 1b (iii)) | `FrameBoundaryTest.theCodeAroundToSqlStringIsPures` |
| code INSIDE a query handed over: `executionPlan`, `scanRelations`/`scanProperties`/`scanColumns`, a store-reading lambda an instance holds, the test-data generator's re-run query | the corpus's 66 statements (section 2) | Pure's (the old test rule stamped inside them) | the store's (1b (iii): "its body is the store's meaning"); the code around them Pure's | the corpus (rosters unchanged); `toSQLString` pinned above as the representative |
| an activity's SQL (`$r.activities...sql`, and a whole Result's) | -- | a second render of the query (`render`), without the statement's steps | the text the runner sends for it: its enum values' tables, its `data:` sources, `renderStatement` (a bound parameter its `?`; S461) | `PureMeaningEngineTest.aLastExecuteAnswersItsWholeResultAtPureV1` (its exact SQL); rosters unchanged |
| a judge's side that is a handle (`BodyDriver`'s side road) | -- | answered as a null | refused by name, the one wording (decision 4) | rosters unchanged (nothing in the roster suites reaches it) |
| a whole Result whose query is rooted at a class; one whose activity has no SQL (a relation query bound by its own `->from(runtime)`, no mapping) | -- | an internal error | refused by name | `WholeResultTest.aClassRootedResultIsRefused`, `aResultWithNoActivitySqlIsRefused` |
| a test body's statement that is an effect no kind planned | -- | refused in the test door's words | refused in the product road's words | (no test pinned either wording) |

Nothing else moved in `//core:edge_tests`, compatibility's test runner (`:tests`, `:tests_as_legend_engine`, the stress
and parity targets), `//core:core_tests`, the test runner's tests, PCT, or either corpus.

New pins for Pure's meaning around a frame, at legend-engine's reading of a test body (`FrameBoundaryTest`, run under
both doors of the edge's tests):
- **`toOne()` of an empty frame raises**, read three ways. On the platform's database the database's to-one reader
  raises too, so this case pins Pure's answer without telling the two rules apart.
- **A comparison across types around a frame's row is Pure's** (`1 == 1.0` is false).
- **The same holds through a let, and in a statement that reads the frame twice.**

The cross-type cases and the product case were checked against the rule they guard: with the frame's mark ignored, they
fail.

## 5. The suites

- **The correction (B2 reverted, `3c8d3dcd` and its fix):** green: `//compatibility/test-runner:tests` and
  `:tests_as_legend_engine` (387 each), `//core:core_edge_tests`, the three guardrails targets; both corpora: every
  roster byte-identical to the committed ones (DuckDB and H2). Red once, then fixed: the re-pinned test body was written
  with `assertTrue`, which legend-engine's grammar does not have (`assert` now).
- **Decisions 2 and 4** (`0fea636c`, `fb6b0cc3` and the fixes in `9160575a`; 167 targets, then the ones that failed re-run):
  - green: `//core:core_tests`, `//core:edge_tests`, `//test-runner/...`, `//compatibility/test-runner/...` (tests,
    tests_as_legend_engine, stress, parity), the three guardrails targets, `//:generated`, `//pct:pct_duckdb`,
    `//pct:pct_channel_b`;
  - both corpora: every roster byte-identical to the committed ones (DuckDB and H2; measured on the decision-4 commit
    alone too, the user's condition for decision 4);
  - red, then fixed: `BodyRouterParityTest.theConnectionLastAnswersNoValue` (decision 4 moved its answer; re-pinned as
    refused at planning); `CodeShapeGuardrailTest` (`StoreResolver.anchoredNode` at 254 lines, trimmed to 250);
    `ArchitectureTest.typedNodesAreMintedOnlyByCompilerLayers` (the node is minted in `ResultEnvelopeSplice`, the
    compiler's, not the planner); `EdgeOnlyMembersTest` (two members the product reads again, unpinned);
    `//parser-equivalence:update_ratchets_test` (own_corpus.matched 3445 -> 3450, the new tests' models: the user's
    standing word, "parser bumps are always okay"; regenerated with its dated line);
  - `data_delivery_matrix_postgres_test`: red only for the root container; passes under
    `tools/postgres/as_unprivileged.sh ubuntu`.
- **Decision 1A, 1b and 3A** (before 2 and 4): round 1 on `81487fe5` (core, edge, compatibility: green but the Postgres
  root case) and round 2 on `6d6d2ca1`'s parent (136 targets, all green, both corpora's rosters identical).
- **With the probe** (scratch, the same rule): both corpora's rosters identical; the test runner's 48 targets and PCT
  channel B saw 0 EFFECTIVE.
- **Not run:** SQLite (parked by the user); the server and cloud database lanes.

## 6. For the orchestrator

- **The orchestrator's correction of the audit's B2 (2026-12-06, the last round):** B2 is REVERTED. legend-engine's
  router, read in the pinned sources, puts the code after a query's own `->from(...)` in the store's cluster (the
  citations in section 4's row), so a `->from(...)` is not a boundary, in a test body or a product query; only a
  handed-over query is (an `execute(...)`'s, marked `TypedFrom.executeRows` where its chain is assembled, ruling
  1b (iii)). `TypedFrom.executeRows`, `ExecuteChainAssembly`'s marking and `UserCallInliner.isABoundary` are back
  as at `392ff224`; `EngineTablePlacementTest`'s case is back in STORE_BOUND (no move against `main`). The moved
  answer: a test body's code after its own `->from(...)` is the database's (`true` for `1 == 1.0`) where `main`
  placed it as Pure's (`false`); the product query's answer is `main`'s. Pinned by `FrameBoundaryTest`'s twins.
- **The audit's items (2026-12-06), done:** S462 cited (the inline execute's move); B2 (reverted, above); item 3 (the
  activity's SQL through the runner's steps and render, `PlanAllocations.sent`; where the reported text can still
  differ from what runs is written in S486's row, read in the code and not run: the query runs inside the statement
  that reads it, never alone; the report's lowerer is the body planner's, the run's the product statement's or the
  identity lane's, which differ on every database in aliases' numbers, an instance's layout and ids, a mixed root's
  declared type, and a declared parameter read inside the query (a failure of the report, by reading); ClickHouse's
  staging of a shared relation, never on DuckDB or H2 -- a follow-up row); item 4 (pure/v1: read in the pinned sources --
  legend-engine REFUSES such a lambda at compilation, no JSON form exists; S486 records lite's form as a departure);
  item 5 (the judges' side road refuses a handle; nothing moved on the roster suites); item 6 (the two refusals pinned;
  `toSQLString` pinned; the rest listed); item 7 (stale comments; `TestKinds.answerRead` deleted; a setup's name quoted
  where it needs it, `PureTestRunner.spelled`, tested; `WholeResults.isOne` keeps the spelled type: a plan's column
  carries its type's spelling alone, and a structured type fact would change the plan's format -- not cheap); item 8
  (the scope cut, below).
- **CoreContractLedger count 9 back to 1,400** (= main's): `ProductStatements.handleRefused` is public for the judges'
  side road (item 5). Net zero against `main` for the piece; pinned with its note.
- **No pin moved up against `main`.** Two guard tables were nearly raised by the first cut of `FrameBoundaryTest`, because it named a
  harness door (`SystemOneEditionFinishLineTest.DOOR_NAMINGS`) and wrote its row by JDBC (`SystemFixtureWriteCensusTest`).
  The test was rewritten to do neither: it uses `UpstreamTestBodies.admitted` and the model's `testDataSetupSqls`.
- **The test runner's reach into the core shrank** (`asATestAnswers` no longer called; `TestKinds.openAnswer` deleted):
  CoreContractLedger count 9, see the numbers.
  (CORRECTED 2026-12-07, the backfill audit of #157: it did not shrink on net -- `asATestAnswers` went out and
  `ProductStatements.handleRefused` came in, a count that cannot show a member swapped for another; the new reach was
  removed in `docs/records/build-audit-backfill-2026-12-07/BUILD.md`, item D.)
- **For the user (ruled):**
  - RULED, the user 2026-12-06 ~19:50Z, "I guess land the PRs" (to the orchestrator's decision 4: the S128 wording, the S486 wording, and the WholeResults register entry): the wording of S128, R21's note and S486 (its number the orchestrator's), and the
    WholeResults register entry;
  - the known limit in section 2.
- **Out of scope, untouched (the orchestrator's scope cut, 2026-12-06):** `ownsItsTarget` (`PlanMaker` at its three
  reads) and `catalogPreloaded` (its two) stay as they are; they move to roadmap step B3 with the preload's product
  caller. SQLite: nothing was run or changed.
