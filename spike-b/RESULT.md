# Spike B: the step after inlining as ONE call (2026-12-03)

Base `6e8cd3b` (`claude/c07-wip-z7trsb`). Branch `claude/spike-b-one-step-f4703r`. Throwaway code; the product is the
answer. Two variants are on the branch, in order:

- **variant (b)**, commit `05a5d84`: the side's step inside `BodyPlanner.inlinedSide`.
- **variant (a)**, the head: the side's step in `BodyPlanner.stagedSide`, after the host judge's literal fold, as on the
  base. Everything identical.

## Answer: PARTIAL

1. **Why five roads; one point.** Two of the five re-asked the step what it already answered on a statement road:
   `PlanAllocations.registerPlanRows` (a plan handle's call handed ALONE, only because the step wrote a handle's rows
   into the planner's environment instead of answering a handle where it stands) and `Seeds.ddlTexts` (each `toDDL`
   generator of an effect's DDL collection handed AGAIN, alone, though `ProductStatements.prepare` had answered the
   same statement a line earlier). Both are gone. One was a side's inlining done by hand in the test runner
   (`BodyDriver.helperAssertRoot`). The one point is `planner.StepAfterInlining.afterInlining(body, specs, env)`: the
   ONLY call of `AfterInlining.statement` in the code base, the check, and the rows' registration. It is reached from
   the planner's statement road (`ProductStatements.prepared`) and side road (`BodyPlanner.stagedSide`), and from the
   helper root (`BodyDriver.helperAssertRoot`, inlined and stepped but not resolved). So **three** roads (variant (a));
   **two** in variant (b), where the side's inlining itself steps.
   **What stopped one:** the host judge folds a side the PROGRAM wrote as literals BEFORE the step answers a call
   (`BodyDriver.planHostSide`: `inlinedSide`, fold, `stagedSide`). Put the step inside the side's inlining (variant
   (b)) and a plan text under `replace` (`toSQLString(...)->replace(a, b)`) becomes literals the EDGE_TEXT carve-out
   joins in Java, where on the base the database computed the `replace` (a side the plan ran, read under
   `REFEREE_OURS`). Measured: 13 corpus tests a lane send one statement fewer, verdicts and messages identical;
   `BodyRouterParityTest.deferredTextPrograms` fails on its pin of that one statement. And the statement road and the
   side road are two inliners (the frames' recorder and its second pass, the mark and the stamp, which lets the
   resolver reads) -- one call needs them merged.
2. **Rows as returned data: YES.** The edge's step answers `executionPlan(...)` wherever it stands with a typed leaf,
   `compiler.spec.typed.TypedPlanHandleRows(handle, rows)`, in the handle's place; the planner registers the rows under
   the handle's scope at the one point and puts the call back, so nothing below the planner sees one. The edge no longer
   calls `PlanEnv#planRows` (the `PLANNER_ENTRIES` row for it is unused). `registerPlanRows` deleted; at a let and in
   the resolver's registrar nothing is done for a plan handle. The step reads nothing of the planner's state, so a
   handle met in two statements computes its rows twice (the first registration kept): corpus wall time unchanged.
3. **`UpstreamPlans` folded: YES, all four members.** `afterInlining()`: the run's options carry the step itself
   (`PlanningOptions.afterInlining`, `withAfterInlining`). `engineSeedSql`/`FromRecords`: the edge's step answers
   `setUpDataSQLs`/`V2` whose data folds and whose store resolves as legend-engine's text, a String collection; the test
   runner's arm (`SeedSqlForms`) refuses by name what is left (the product), its two earlier messages kept. `check`:
   deleted; the product's step (`REFUSING`) refuses a handle where it stands, at the one point
   (`DatabaseHalfDe5Test.aPlanHandleOnTheProductIsRefusedByNameUnderEveryJudge` passes under every judge). Known gap:
   a product body whose plan-handle let NO statement reads is no longer refused (the let dissolves). `UpstreamPlans`,
   `NoUpstreamPlans` and `compat.EnginePlanTexts` deleted. `NativeDispatch.Routine` is no hook any more: the edge
   walks the statement itself (`NativeDispatch.stage` and `Routine` are now unused by main code).

## Measurement

Corpus (`//spec:corpus_duckdb //spec:corpus_h2`), against the baseline branch `claude/spike-baseline-f4703r` and a
base run of my own for the per-test statement census:

| | DuckDB | H2 |
|---|---|---|
| base | 2277 / 279 / 7 | 2148 / 414 / 7 |
| variant (a) | 2277 / 279 / 7; failures, messages, 3 rosters, per-assert ledger (`judge-host.tsv`), per-test statement origins all identical | same, all identical |
| variant (b) | same verdicts, messages, rosters, ledger; 13 tests send one statement fewer (`variant-b-statement-origins-diff.txt`) | same |

The lane's own roster tests (`update_rcorpus_duckdb_0/_2`) fail on the spike exactly as on the base (the baseline's 4
DuckDB tests off the committed roster).

`OneSeamLedgerTest`: base hooks 33, call sites 297. Variant (a): hooks 31, call sites 287 -- `AfterInlining` 6 -> 4,
`UpstreamPlans` 7 -> gone, `NativeDispatch$Routine` 1 -> gone (the plan-text decision 14 -> 4). Variant (b): hooks 31,
call sites 286, `AfterInlining` 3.

## Guards left red (variant (a); every one expected by the change unless said)

- `OneSeamLedgerTest`: the pins moved down (above). Not re-pinned.
- `LiteralJoinCensusTest` (core and system): one literal-join site more, `edge/EnginePlans` (the seed CSV's fold, moved
  from the test runner's arm into the edge's step; the arm keeps its own for the product's messages). **Needs a ruling.**
- `JavaEvalLedgerTest` (core): `edge/EnginePlans` 770 -> 853 stripped lines: the routine walk moved in from
  `NativeDispatch.stage`, the seed-SQL answer from the test runner's arm, and the handles' walk. A move the ledger reads
  as growth. **A real cost to weigh.**
- `TypedSpecChildrenTest` (3): needs a dummy rule for the new node's component (`TypedNativeCall`).
- `SystemArchitectureTest`: the renamed option (`withAfterInlining`) and `HarnessDoor$Edge` reading
  `StepAfterInlining.REFUSING` (in place of `NoUpstreamPlans.NONE`) are unlisted planner entries; the planted facet's
  host is gone; and **`aDoorsPartsAreInstalledByTheDoorsAlone` matches the installer by the old name
  (`withUpstreamPlans`), so it no longer sees who installs the step**: a blind spot the build closes in the guard.
- `OpenClassMembersTest` (2), `OpenLineMarkedTest`, `HookRulingTest.everyImplementerOfARuledHookIsTheEdges`,
  `HookRulingsAgreeTest` (2), `EdgeSeparationTest.everyRuledHookEntryStands`, `ProductFormsUseTheirArgumentsTest`,
  `GuardNamesExistTest`, `HookLambdasTest` (3), `SystemOneEditionFinishLineTest` (2), `PlannerSurfaceTest`,
  `SystemEditionReadsLedgerTest`, `SystemJavaEvalLedgerTest` (2): rows naming the deleted `UpstreamPlans`,
  `NoUpstreamPlans`, `EnginePlanTexts`, the renamed option, and `BodyDriver` 521 -> 519.
- `EdgeOnlyMembersTest`: `NativeDispatch#stage`, `Routine#value`, `RoutineCall#of(TypedUserCall)` used by no one now
  (dead in core's main code); the renamed option.
- `CoreContractLedgerTest`: count 9 1366 -> 1365, count 5's doors 240 -> 239 (a shrink).

Test sources changed only to compile against the deleted types (planted classes, a test's options); no expectation,
golden or roster edited. `EdgeSpellingHookTest`'s `assertSame(AFTER_INLINING, EnginePlanTexts.INSTANCE.afterInlining())`
became trivially true.

## The focused round (variant (a))

All 42 targets of `focused-round-targets.txt`: 39 pass (every core, test-runner and compatibility suite, the corpus-free
product tests, `//core:guardrails`, `//test-runner:guardrails`); red are `//compatibility/test-runner:guardrails`,
`//core:census` and `//core:core_tests_compiler` (`TypedSpecChildrenTest`), all listed above. On variant (b) the
compatibility suites also fail `BodyRouterParityTest.deferredTextPrograms` (2 backends, both suites): "our text read by
one statement under the arm's mark: [] expected <1> but was <0>".

## Not checked

PCT (channels A and B), the database lanes, Postgres; the product-door case of a plan-handle let no statement reads
(no test has one).

## The orchestrator's question: `testAdjustDateTranslationInMappingAndQuery` (fails on the base: `$db` unbound)

Probed with temporary debug lines (not committed), `bazel run //spec:corpus_one -- duckdb <fqn>`, on variant (a):
- **Road:** a side. `HostAsserts.planAssert` -> `AssertVerdicts.planQuantified` (the body's
  `$toAssertDbTypes->map({db | let s1 = toSQLString(.., $db, ..); let s2 = ...; assert($s1 == $s2)})` is a quantified
  assert, its lets dissolved, its root an `assert` with no message, so `simplePredicate`) -> the VECTOR form
  (`AssertConditions.predicateVector`) -> `HostJudge.planAllRows` -> `JudgePlans.plannedSide` ->
  `BodyDriver.planHostSide` -> `BodyPlanner.stagedSide` -> the one point. On the base the same road ends in
  `StepAfterInlining.handed` from `stagedSide`.
- **What the step is handed:** `[DB2]->map(db | equalAsWritten(toSQLString(.., $db, ..), toSQLString(.., $db, ..)))`,
  one statement. The map is not unrolled: the test planner chose the vector form, in which the database judges a
  predicate per element, so `$db` is a row of the vector and no value at planning. Before batch A it passed on DuckDB
  only because `toSqlString` defaulted an unreadable database to H2 (both texts H2's, equal).
- **Would one point after unrolling bind `$db`?** Nothing unrolls this map on either road: not the inliner, and not a
  point after it. The test planner keeps it a map on purpose. Probe: refusing the vector form when the lambda holds a
  call whose value the core does not compute (`StepAfterInlining.noValueOfTheCores`) sends it to the unroll
  (`AssertConditions.unrolledElement`); `$db` is then bound -- the step is handed
  `equalAsWritten(toSQLString(.., DB2, ..), ...)` -- and the test fails by name: "SQL dialect for database type 'DB2'
  is not implemented yet". So the fix is the vector forms' rule (`quantifiedShape`'s `simplePredicate` and
  `vectorContract`), not the step's place.
