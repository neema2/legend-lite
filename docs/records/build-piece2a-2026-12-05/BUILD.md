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
  `refuseIn`); a product query is not refused. Residue on a compatibility door: none. The two
  `mapping::tree::testJoinIsolationDeeper*` tests (a written Integer under a column the model declares String, over an
  INT column) are made exact by comparing the cell as written (`Any`), by its run-time type and value (the
  orchestrator's form, 2026-12-05).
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

Net main lines against `main` (every `src/main` file, head 000657b6): +1,458 -251, net +1,207. The door's rewrite
(`UpstreamTestBodies`) is about +600 of it, the order rule's refusal and detection (`OrderedAsserts`) about +200, the
written road the rest.

## The final run (head 8f9f2f90, the shrinks pinned at 000657b6)

Against `main`'s committed rosters: DuckDB and H2 move `query::qualifier::testWithParameterToClassNestedSelect` pass
to refused (cause B: a side that is an `execute(...)` run), and H2 moves
`testDataGeneration::tests::testGenerateNecessaryTableColumnsForSingleTable` refused to pass. Nothing else. PCT A and B
(DuckDB) and core: green. The test runner and compatibility: the 3 known reds (`AssertBarTest` H2's KVN, cause C'';
`JsonWalkSidesTest.anExecutedSerializesValues`, cause G; `UpstreamPrintsTest.printedSidesAreBatchedAsAnySideIs`,
cause I). The lean SQL: `//core:lean_sql_baseline_test` green; the corpus's `query::qualifier` family refused 0 -> 1 on
both lanes (the same cause B test, its statements, characters and subselects shrinking with it; not re-pinned, a
grow).

## Guards

Shrinks pinned down in their change: `SystemTestLaneOrderGuardrailTest` (ScanOrder's rows), `SystemHarnessDisciplineTest`
(`ScanOrder.java`), `SystemJavaEvalLedgerTest` (`ScanOrder.java`; `BodyDriver` 490 to 489), `OneSeamLedgerTest`
(`testexecutionplan.Edge` 9 to 8, `OrderedAsserts$AtAssert` 3 to 2), the corpus's lean SQL (H2 `testDataGeneration::tests`
refused 5 to 4).
The grows that remain, each reported, none moved (pending the user's word):

| Guard | Measured | Reason |
|---|---|---|
| `CoreContractLedgerTest` | count 9 1,388 (pinned 1,368); count 5's doors 256 (253) | the door's rewrite reaches the type-checker, the name resolver, the protocol's records and the order rule; the written road reaches `PlanMaker.answer` |
| `OneSeamLedgerTest` | `TypedPrinted$Print` 7 (pinned 5) | the written road's two readers of a side (`JudgePlans.read`, `plannedSide`) |
| `EdgeOnlyDataTest` | `SqlExpr$RowOrder` now "by none" | its one maker on the test planner's side was `ScanOrder`; the dialect's `LateralExplodeToUnion` still makes it |
| `SystemArchitectureTest.thePrintDoorPlansAndRunsNothing` | 2 calls | `PrintedSides.serializedText` reads a serialized graph's rows by `SideShapes.objectPerRow`/`objectsArray` |
| `SystemErrorShapeGuardrailTest.broadCatchCountsPinnedPerFile` | `TestKinds` 1 (pinned 0) | F2's catch: a written side's planning error kept by `Failures.atItsTurn`, rethrown otherwise |
| `SystemJavaEvalLedgerTest.javaEvaluationSurfaceOnlyShrinks` | `SideShapes` 300 (281) | the written road's shapes of a side's rows for the judge |
| `SystemLiteralJoinCensusTest` | `HostSides` 1 (none) | `writable` reads a fold MESSAGE side as the judge's |
| `ValueTextCensusTest` | `SideShapes` 1 (0) | as `SideShapes` above |

## The orchestrator's guard round (2026-12-05/06; head cccc8b5d, full run on b8b1d66d)

Supersedes the tables above where they differ.

- Kept on the judge's road, beside the inputs listed in section 1: a side that runs an `execute(...)` where it stands
  (cause B: `query::qualifier::testWithParameterToClassNestedSelect` passes again), a door's print, and a graph's
  objects -- in the side, in a let it reads, or in a frame the judges' splice reads (cause G not grown: `SideShapes`
  and `PrintedSides` are `main`'s again; `JudgePlans.read` has no print or graph arm).
- F2's catch names the three classes it keeps (`AssertFailed | DataError | LegendCompileException`).
- The door's templates are read through the parse door the product's queries take (`Compiler.parseQuery`,
  `Compiler.resolveQuery`); names compared by inlined constants; structural equality by `Objects.equals`; the door's
  one entry into the order rule is `OrderedAsserts.positionRead`; `BodyDriver` refuses a helper's root by
  `OrderedAsserts.refuse`.
- A planner fix found by `//spec:lean_sql_corpus_*` (planning with no preload): a step whose declared statements read
  the system store registers the catalog ahead of it (`ProgramState.addExtension`).

Moves against `main`'s rosters: H2 `testDataGeneration::tests::testGenerateNecessaryTableColumnsForSingleTable`
refused -> pass; nothing else. `AssertBarTest`'s `KVN !=` on H2 under the host checker: refused -> pass (its
expectation per judge, dated). PCT A and B (DuckDB), core, the test runner, compatibility: green.

Guards: green but two. `CoreContractLedgerTest` count 9 1,368 (its pin), count 5's doors 254 (253): the written road's
entry `PlanMaker.answer` and the door's shared walk `OrderedAsserts.positionRead` in, `OrderedAsserts.refused` out.
`EdgeOnlyDataTest` `SqlExpr$RowOrder` "by none": still made by the dialect's `LateralExplodeToUnion`, a `SqlRewriter`
whose make the guard counts as a copy. Shrinks pinned: OneSeam `Edge` 9 -> 8 and `AtAssert` 3 -> 2; JavaEval
`BodyDriver` 490 -> 489; the corpus's lean SQL `query::qualifier` 11 -> 10 statements (both lanes) and H2
`testDataGeneration::tests` refused 5 -> 4; the ScanOrder rows of four guards.

Net main lines against `main`: +1,456 -250, net +1,206.

## The audit's fixes (2026-12-06; the audit: `audit-BUILD.md` on `claude/c07-wip-z7trsb`)

Fixed before landing (the rule of the night: fix what makes an answer wrong or turns CI red; the rest below):
- The H2 corpus lane: `testGenerateNecessaryTableColumnsForSingleTable` out of `h2-fail-roster.txt`, its two lines
  re-recorded in `corpus_h2_host_judge-host.tsv`.
- `OrderView`: a user call is as ordered as the rows it is handed (`helper(X.all())` INCIDENTAL, as on main); a lambda
  it is handed is a function value, not rows (`graphFetch::testGraphFetch`'s list of plans).
- `OrderedAsserts.positionRead` follows a let (`|let r = X.all()->at(0); assertEquals(1, $r.n)` refused); the door
  leaves such a read as written.
- The door's exact forms require the rows' reach (`size() >= furthest place + 1`) and group written values by value
  (a native call's place and a `^TDSNull()`'s construction set aside).
- `EdgeOnlyDataTest` counts a pattern switch's match (a `typeSwitch` case or the binding's checkcast) as reading an
  instance (the planted `Switched`).
- `AnyCastAtPuresDoorH2Test`: at legend-pure's door a String property over an INT column is its text, `'1'`, and is not
  equal to the Integer `1` compared as written.

Follow-ups (not fixed; one line each):
1. Dead code: `HostSides.planChecked`'s 5-argument overload; `HostAsserts.written`'s `TypedPrinted` arm (unreachable since prints stay on the judge's road); `writable`'s unused `name` and discarded `why`; `TestKinds`' `read == null` branch; `OrderedAsserts.refusePositionReads` public with no outside caller.
2. Stale text: BUILD.md's "no text parsed" (the templates are parsed by the product's parse door). (`TaggedListProgramTest`'s comment that a raw grid's position read is refused went with main's input, bc3a44d0.)
3. Coverage: (`TaggedListProgramTest` and `PlanHandleAtACompatibilityDoorTest` x2 read by `at(0)` again, main's inputs, since the confirming audit's fixes, 2026-12-06); no test of `readsARawGrid`, `aPlansEnvelope`, `readsActivities` or `positionsOrderFree` itself.
4. `OrderedAsserts.readsActivities` matches the property by name, not by the envelope's type.
5. `TestDoor` writes the body where the asserts are `HostAsserts` (`instanceof` on a judge chosen per door), uncounted by `OneSeamLedgerTest`.
6. The lean-SQL `query::qualifier` 11 -> 10 statements is explained against an intermediate head only (the frame-run side back on the judge's road), not measured against main's own.
7. Order-dependent reads other than by position or list comparison (`joinStrings`, `makeString` of unsorted rows), stabilised by `ScanOrder` until its deletion, are neither refused nor made order-free (no test moved).
8. The door's rewrite and lite's refusal share a predicate (`positionRead`), not one walk: the refusal walks nested asserts, lambdas and a helper's other statements; the door rewrites statement-root asserts.
9. A position read over a to-many navigation from a picked object (`let employee = $firm.employees->at(0)`, `firm` one row picked by place), bound by a let, is not refused yet: its exact form waits on `TypedFrom` being substitutable ("object-space expression node TypedFrom is not substitutable yet"); left to the judge's road as on main (the orchestrator's option (c), 2026-12-06; the corpus's `getter::testGetterTwice`). The pick it starts from is still read and refused where it is a choice (the confirming audit's fix 2, the same day): only the inner read waits.
10. From the confirming audit (2026-12-06): `OrderedAsserts.assertedOne` does not see a source re-bound between the size assert and the read, nor an effect between them that changes the rows; it has no unit test of its own.
11. From the confirming audit: the door's exact forms group written values by value (`valueKey`); a value that key does not read whole is a case to measure.
12. From the confirming audit: a position read bound by a let inside a lambda (a let in a lambda's body, the read in an assert there) is not followed.
13. A record correction (the second audit, 2026-12-06): the merge of step 1, 18b5d69e, says the edge goldens are "regenerated in the next commit"; none was. They were regenerated on the merged tree and came out byte-equal to the textual merge, so nothing was committed; the confirming round's edge golden net is the proof.
14. From the second audit: `OrderedAsserts.aPlansEnvelope` reads the plan's query lambda written in place or bound by a let; a lambda reached another way (a function's answer) is not an envelope, so its position read is refused.
15. H2's equality matrix (the orchestrator, 2026-12-06): "grid: object keyed by a date-time" in a Pair's first, a Pair's second and a Pair in a Pair (the same, another) fails with a DataError in the product's places (statement, not, if, lets, ...) -- which predates 2A -- and since 2A in the host judge's `assert` too, whose one-Boolean side is written as the product's statement. H2's stated target is every non-answer a refusal by name (EqualityPositionsPinTest's BURN_DOWN); a product bug, fixed in the product (the ruling of 2026-11-29).
16. From the final audit (2026-12-06), an exact form that is not exact (none found in the corpus): a `first()` or `head()` of empty rows, under a condition true of an empty value, fails after the rewrite.
17. From the final audit: in legend-engine's edition the comparison moved into the store's filter is the database's equality, so a case-insensitive collation (MariaDB, MySQL) would pass `'a'` against `'A'`.
18. From the final audit: `OrderView` does not see a sort inside `executionPlan(...)`, so the plan's read is made order-free -- weaker, not wrong.
19. From the final audit: a helper call with no arguments reads as DEFINED (`OrderView.leastOrdered` over no inputs), so a position read of its rows is neither refused nor rewritten.
