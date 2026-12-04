# Build B: the step after inlining as one call (2026-12-04)

Branch `claude/build-b-one-step-f4703r`, from `ec32713` (`claude/c07-wip-z7trsb`). The brief: the orchestrator's
"BUILD IT PROPERLY" message: spike B's variant (a), the vector-rule fix of `949b3d7`, the audit's conditions 1-9
(`../audit-spike-b.md`). Measured against `claude/spike-baseline-f4703r`.

## The numbers

| | base | build B |
|---|---|---|
| `OneSeamLedgerTest` hooks / call sites (the old measure) | 33 / 297 | 31 / 287 |
| `AfterInlining` call sites | 6 | 4 (one call, `StepAfterInlining#afterInlining`; three wrappers) |
| Corpus DuckDB pass / fail / skipped | 2277 / 279 / 7 | 2277 / 279 / 7 |
| Corpus H2 | 2148 / 414 / 7 | 2148 / 414 / 7 |
| Rosters, `judge-host.tsv`, per-test statement origins | | identical, both lanes |
| Messages | | identical but one a lane: `testAdjustDateTranslationInMappingAndQuery`, "SQL dialect for database type 'DB2' is not implemented yet" (base: `toSQLString` over an unreadable database argument) |
| Guards (`//core:guardrails`, `:census`, `:guardrails_edge`, `//test-runner:guardrails`, `//compatibility/test-runner:guardrails`) | | all pass |
| Focused round (`handoff-2026-12-03/focused-round-targets.txt`, 42 targets) | | 42 / 42 pass |
| PCT channel A, DuckDB and H2 (10 suites); channel B, H2 | | 12 / 12 pass |
| PCT channel B, `//pct:pct_channel_b` (DuckDB, both doors) | 13 / 14 | 13 / 14: `pct_channel_b_lite_essential` red on both, the same count ("Essential judge characters grew: 667997 > 667950", C10's size pin) |

The corpus lane's own roster tests (`update_rcorpus_duckdb_0/_2`) fail as on the base (the baseline's 4 DuckDB tests
off the committed roster).

## The conditions

1. `TypedPlanHandleRows(handle, rows)`: its child is its handle (`withChildren` matches); `StoreEscapees` refuses it by
   name; `StoreResolverTest.noEscapeWalkCatchesAPlanHandlesRows`; `TypedSpecChildrenTest`'s dummy rule.
2. `setUpDataSQLs`/`V2` is the harness's step's answer where the call is a statement's value (the statement and side
   roads); its CSV folds through the let prefix; the execution road is untouched.
   `DatabaseHalfDe5Test.aSeedsSetupSqlThroughALetIsTheHarnessesTextAndTheProductsRefusal`.
3. No lost refusal: `PlanAllocations.registerHandleRows`' plan arm reads `StepAfterInlining.rowsOf`, which throws the
   S427 refusal (`StepAfterInlining.refusal`, unchanged) for a handle the point never met; `PlanMaker` hands a let
   holding a plan handle to the statement road, so the product refuses a handle only an unread lambda reads.
   `DatabaseHalfDe5Test.aPlanHandleOnlyAnUnreadLambdaReadsIsRefusedByNameUnderEveryJudge`, `PlanHandleRowsTest`.
4. **Compared**: a handle answered twice with different rows (or answered once and left standing once) is refused by
   name, "answered the plan handle ... two ways". Why not once per scope: computing once would need the planner to
   substitute the rows before the step sees the statement (a plan text reads its handle's argument) or the edge to read
   the planner's state. A handle the step met and left standing registers a sentinel: no rows, its reads keep their
   walls (the 22 registrar meetings a corpus lane has are all of this kind).
5. **One staging walk, in the core**: `NativeDispatch.stage(TypedSpec, UnaryOperator)`, the context owners skipped
   once; the edge's three answers and the planner's recording and refusal all walk through it.
   `NativeDispatch.Routine` and `RoutineCall.of` deleted. `Literals.records` read once. `TestKinds` reads
   `Prepared.EffectfulMap#writtenElements()`.
6. The helper root reaches the step through `BodyPlanner.stagedRoot`; three ways in. The two inliners are not merged;
   variant (b) is not built.
7. `ArchitectureTest.thePlanHandlesScansLetTheRawSqlRefusalThrough` reads `EnginePlans#handleAnswered`'s catch;
   `SystemArchitectureTest.aDoorsPartsAreInstalledByTheDoorsAlone` matches `withAfterInlining`.
8. Javadocs (`AfterInlining`, `EnginePlans`, `StepAfterInlining`), register S427, AGENTS.md.
9. Guards below.

## Guard rows moved

Shrinks and renames (mine): `OneSeamLedgerTest` (Routine and UpstreamPlans gone, AfterInlining 6 -> 4);
`SystemJavaEvalLedgerTest` `BodyDriver` 521 -> 519; rows naming `UpstreamPlans`, `NoUpstreamPlans`, `EnginePlanTexts`,
`withUpstreamPlans`, `RoutineCall#of` and the old `stage` gone or renamed (`SystemArchitectureTest`, `HookLambdasTest`,
`OpenClassMembersTest`, `HookRulingTest`, `HookRulingsAgreeTest`, `EdgeSeparationTest`,
`ProductFormsUseTheirArgumentsTest`, `SystemOneEditionFinishLineTest`, `PlannerSurfaceTest`, `EdgeOnlyMembersTest`,
`SystemEditionReadsLedgerTest`, `ArchitectureTest`'s `PlanEnv#planRows` entry).

GROWTH, each marked "PENDING THE USER'S WORD (posted 2026-12-04)":
- `LiteralJoinCensusTest`: `edge/EnginePlans` 0 -> 1 (the seed CSV folded through the let prefix by the step).
- `JavaEvalLedgerTest`: `edge/EnginePlans` 770 -> 806 (the seed-SQL answer and the handle answer moved in).
- `CoreContractLedgerTest`: count 9 1366 -> 1367, count 5's doors 240 -> 241. The lists were not read (the guard's
  message carries the totals only); the candidates from the diff are in the pins' notes.

`OneEqualityLedgerTest` and `AssertVerdicts`' Java-evaluation pin hold (the vector rule folded into existing lines).

## Left

- The statement road and the side road are still two inliners (variant (b) needs them merged first).
- The PENDING rows above, for the user's word.
- A `setUpDataSQLs` root wrapped in a `from(...)` is not answered by the step (no test has one).
