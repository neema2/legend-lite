# Piece 2A, the build (2026-12-05)

Branch `claude/build-piece2a-f4703r`, from `main` at 837c14a5. The brief's five items, what was built for each, and
what is left. The measurement of the position reads is `position-reads-measure.md` beside this file.

## 1. Written sides

A host judge's assert sides are written as statements of the body's program and planned by the product
(`planner.PlanMaker.answer`), each verdict step placed where its assert's last side stands (`testplan.TestKinds`, its
first arm; `testplan.TestDoor` writes the body; `testplan.HostAsserts.write`/`completed`). Round 2's items 1-7 are
carried as fixed. A side stays on the judge's road where the product has no meaning for one of its inputs
(`testplan.HostSides.writable`). What still runs there, each with the cause that removes it:

| On the judge's road | Why the product does not answer it today | Removed by |
|---|---|---|
| a side of instances (a class, `Any`, a `List` or `Pair` carrier) | the product answers an instance's values as rows, not the instance (its keys, its identity, a carrier's order) | causes D and E |
| a side whose assert's message is a fold of literals (`Literals.joined`) | a ruled carve-out with no product counterpart | cause F |
| a side planned in an environment of its own (`at`) | a written statement has the program's environment alone | the 1d rules |
| a side holding or reading an effect the product prepares as an effect (`setUpDataSQLs`) | the query door answers no value for one | the 1d rules (`ownsItsTarget`) |
| a side that IS an `execute(...)` run (`query::qualifier::testWithParameterToClassNestedSelect`) | refused by the planner (M9) | cause B |
| the graph-row rule over a serialized graph's rows | not grown in this build | cause G |

## 2. The preload

Form (ii): main's `ProgramKinds.catalogPreloaded()` and `ExecuteOptions.withCatalogPreloaded` are kept, documented as
connection data ("the session's database already holds the system catalog"), the test door's input. Round 1's 1c is
reverted. No product change.

## 3. Ruling 5

- (a) S131 amended in `docs/SEMANTICS_REGISTER.md`, citing the user ("Yes amend s131 and widen lite refusal").
- (b) The compatibility door makes position reads of unordered rows order-free where an exact form says the same
  (`compat.UpstreamTestBodies.positionsOrderFree`); the forms are in `position-reads-measure.md`. No new function or
  assert kind. The templates are built as the protocol's records and typed by the type-checker (no text parsed).
- (c) `forced::filter` x2: reached, by unfolding a helper whose own asserts read so; both pass on DuckDB.
- (d) Lite's refusal: `compiler.spec.OrderedAsserts.refusePositionReads` (in a test body and a helper's assert root,
  `refuseIn`); a product query is not refused. Measured residue on a compatibility door: the two
  `mapping::tree::testJoinIsolationDeeper*` tests (a written Integer under a column the model declares String); the
  user rules on them.
- (e) The 11 DuckDB tests pass. `ScanOrder` is deleted for both judges (`JudgePlans`, `CanonWrapSql`), with its
  parameter `assertBoundary`.

## 4. F2 in every edition

The written road reads no edition: a side's planning error that upstream raises at run (`Failures.atItsTurn`) is the
assert's raise at its turn on every door. Shown on lite's own door by
`compatibility/test-runner/.../testplan/DatabaseHalfDe5Test.aLetsRunTimeErrorIsHeldForTheNextAssertUnderEveryJudge`
(`Lean.Door.LITE`, every judge mode; red without F2, green with it).

## 5. Dead code

Deleted: `testplan/ScanOrder` (158 lines) and `JudgePlans`'s `assertBoundary` parameter. A scan of the test runner's
`testplan`, `testexec`, `testexecutionplan`, the core's `planner` and compatibility's main code for methods no source
names finds 11, every one of them already unnamed on `main` (not made dead by 2A, left as they are):
`CanonicalDivergence.disagreeSamples`, `noteWall`, `v7DeclinedByReason`, `residueCount`; `RootLoops.judgeRoot`;
`RecordJson.readKindClass`; `TestPlan.sentTexts`; `CanonRider.dataPrefix`, `canonColumns`, `rowCanonPosition`;
`CanonWrapSql.unwrapTdsCanon`.

Net main lines against `main` (every `src/main` file): see the report (the door's rewrite is most of the growth).

## Guards

Shrinks pinned down in their change: `SystemTestLaneOrderGuardrailTest` (ScanOrder's rows), `SystemHarnessDisciplineTest`
(`ScanOrder.java`), `SystemJavaEvalLedgerTest` (`ScanOrder.java`), `OneSeamLedgerTest` (`testexecutionplan.Edge` 9 to 8).
The grows that remain, each reported, none moved (pending the user's word):

| Guard | Measured | Reason |
|---|---|---|
| `CoreContractLedgerTest` | count 9 and count 5's doors above their pins (numbers in the report) | the door's rewrite reaches the type-checker, the name resolver, the protocol's records and the order rule; the written road reaches `PlanMaker.answer` |
| `OneSeamLedgerTest` | `TypedPrinted$Print` 7 (pinned 5) | the written road's two readers of a side (`JudgePlans.read`, `plannedSide`) |
| `EdgeOnlyDataTest` | `SqlExpr$RowOrder` now "by none" | its one maker on the test planner's side was `ScanOrder`; the dialect's `LateralExplodeToUnion` still makes it |
| `SystemArchitectureTest.thePrintDoorPlansAndRunsNothing` | 2 calls | `PrintedSides.serializedText` reads a serialized graph's rows by `SideShapes.objectPerRow`/`objectsArray` |
| `SystemErrorShapeGuardrailTest.broadCatchCountsPinnedPerFile` | `TestKinds` 1 (pinned 0) | F2's catch: a written side's planning error kept by `Failures.atItsTurn`, rethrown otherwise |
| `SystemJavaEvalLedgerTest.javaEvaluationSurfaceOnlyShrinks` | `SideShapes` 300 (281) | the written road's shapes of a side's rows for the judge |
| `SystemLiteralJoinCensusTest` | `HostSides` 1 (none) | `writable` reads a fold MESSAGE side as the judge's |
| `ValueTextCensusTest` | `SideShapes` 1 (0) | as `SideShapes` above |
