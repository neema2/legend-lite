# Build B: state (2026-12-04, work in progress)

Branch `claude/build-b-one-step-f4703r`, from `ec32713` (`claude/c07-wip-z7trsb`). The brief: the orchestrator's
"BUILD IT PROPERLY" message (variant (a) of spike B, the vector-rule fix of `949b3d7`, the audit's conditions 1-9).

## Done (code)

1. `TypedPlanHandleRows(handle, rows)`: children are its handle; `StoreEscapees` refuses it by name; one test
   (`StoreResolverTest.noEscapeWalkCatchesAPlanHandlesRows`); `TypedSpecChildrenTest` dummy rule.
2. `setUpDataSQLs`/`V2` answered by the edge's step on the statement and side roads alone, the CSV folded through the
   let prefix (`Literals.joined(arg, letPrefix)`); test `DatabaseHalfDe5Test.aSeedsSetupSqlThroughALetIs...`.
3. No lost refusal: `PlanAllocations.registerHandleRows`' plan arm reads `StepAfterInlining.rowsOf`, which throws the
   S427 refusal for a handle the one point never met; `PlanMaker` hands a let holding a plan handle to the statement
   road, so the product refuses a handle only an unread lambda reads (test under every judge).
4. Handle rows: COMPARED and a mismatch refused by name ("answered the plan handle ... two ways"); a handle met and
   left standing registers a sentinel (no rows, no refusal).
5. One staging walk, in the core: `NativeDispatch.stage(TypedSpec, UnaryOperator)` (the ContextOwner skip once);
   `NativeDispatch.Routine` and `RoutineCall.of` deleted; `Literals.records` (recordsArg once); `TestKinds` reads
   `Prepared.EffectfulMap#writtenElements()`.
6. The helper root reaches the step through `BodyPlanner.stagedRoot`; three ways in (`ProductStatements.prepared`,
   `BodyPlanner.stagedSide`, `BodyPlanner.stagedRoot`), one call of the hook (`StepAfterInlining.afterInlining`).
7. `ArchitectureTest.thePlanHandlesScansLetTheRawSqlRefusalThrough` reads `EnginePlans#handleAnswered`;
   `SystemArchitectureTest.aDoorsPartsAreInstalledByTheDoorsAlone` matches `withAfterInlining`.
8. Docs: `AfterInlining`, `EnginePlans`, `StepAfterInlining` javadocs; register S427; AGENTS.md's `NoUpstreamPlans`
   sentence.
9. The vector-rule fix (`AssertVerdicts`: a lambda holding a call the step answers is unrolled, folded into existing
   lines, net 0).

Deleted: `testplan.UpstreamPlans`, `testplan.NoUpstreamPlans`, `compat.EnginePlanTexts`,
`PlanAllocations.registerPlanRows`.

## Measured so far (at "WIP build B 3")

Corpus DuckDB 2277/279/7, H2 2148/414/7: rosters, failures, judge-host ledger and per-test statement origins identical
to the baseline but ONE message a lane, `testAdjustDateTranslationInMappingAndQuery`, now "SQL dialect for database
type 'DB2' is not implemented yet" (the bar).

## Red (guards, the last run) and why

- `OneSeamLedgerTest`: pins to move DOWN (AfterInlining 6 -> 4; Routine, UpstreamPlans gone). Shrink, mine.
- `SystemJavaEvalLedgerTest`: `BodyDriver` 521 -> 519 (shrink, mine).
- `GuardNamesExistTest`: an entry I added for `SystemOneEditionFinishLineTest | UpstreamPlans` is not needed: delete.
- `EdgeOnlyMembersTest`: `NativeDispatch#stage(TypedSpec, UnaryOperator)` is no longer edge-only (the planner calls
  it): its row goes.
- GROWTH, to be marked PENDING THE USER'S WORD: `LiteralJoinCensusTest` core+system (`edge/EnginePlans` +1, the seed
  CSV's fold); `JavaEvalLedgerTest` core (`edge/EnginePlans` 770 -> 806); `CoreContractLedgerTest` (count 9 1366 ->
  1367, count 5's doors 240 -> 241: the new reach not yet read).
- `OneEqualityLedgerTest`: 12073 at the last run; the fold since is meant to bring it back to the pin, to re-measure.

## Left

Pin the rows above; re-run the guards; the focused round (42 targets), PCT A and B on DuckDB and H2, the corpus once
more on the final commit; `OneSeamLedgerTest`'s numbers; squash into clean commits; the report.
