# B1a: legend-engine's toOne in every place, the edition of no one's deleted, the ledgers made honest (2026-12-06)

Roadmap step B1, first part (`docs/records/ROADMAP-goals-2-and-3-2026-12-06.md` on `claude/c07-wip-z7trsb`), the
orchestrator's brief of 2026-12-06 ~19:53Z. Branch `claude/build-theme-e-a-f4703r`, from `main` at `0d595e79`. The spike
that priced it: `docs/records/spike-theme-e-2026-12-06/SPIKE.md` on `claude/spike-theme-e-f4703r`.

## The numbers

Measured on the head against `main` (`0d595e79`).

**The edition-reads ledgers** (the core's `EditionReadsLedgerTest`; the system's rows, `SystemEditionReadsLedgerTest`).
PlanStyle is counted, not relabelled (the audit's N7, the user's ruling, quoted beside its rows: "agree on b - lets
delete the code and remove that  from going through all the pipleine at all!"):

| Ledger | Before | Deleted | Newly counted | PlanStyle, counted until deleted | After |
|---|---|---|---|---|---|
| Core, all sites | 64 | -1 (`SpecCompiler -> CrossTypeRule.AS_WRITTEN`) | +7 (`OutsideAStoreQuery` 6, `OfTheDatabase` 1) | 20 of the 64 and of the 70 | 70 |
| of which: outside the compiler package (row 1.1's "37", 35 today) | 35 | 0 | +4 (`ClassSources` 2, `StoreResolver` 1, `BodyPlanner` 1) | 20 of the 35 and of the 39 | 39 |
| of which: the compiler package's own | 29 | -1 | +3 (`UserCallInliner`) | 0 | 31 |
| System rows (the test runner's, compatibility's) | 52 | 0 | +1 (`TestPlanner -> SpecCompiler.equalityFunction`) | 5 of the 52 and of the 53 | 53 |

- **Deleted, one read:** `SpecCompiler.unchecked`'s rule. legend-engine's rows' read of the same rule is renamed, not
  counted twice: it moved to the edge as `edge.EngineCrossTypes`.
- **Moved:** nothing, in B1a. B1b moves the 8 newly counted.
- **PlanStyle:** its 25 rows are main's, unchanged, read the same; a pin above B1a's first head (50 and 48), at main's
  own rows, on the user's word quoted beside them. PlanStyle is deleted by its own build, based on this head.
- **The 39 sites outside the compiler package:**
  - the 14 door and rows-provider sites, which stay;
  - PlanStyle's 20;
  - `BodyPlanner -> Feature.answered`;
  - the 4 newly counted calls.

**The one-seam guard** (`OneSeamScoreboardTest`, pinned by #156): calls from outside a hook's place 166, flags 4, hook
types 22 -- unchanged.
- One intermediate form raised it, and was refused: the three-argument `lowerResolved` typing in lite's edition reached
  `EditionRows` from `Compiler`, 147 -> 148 (item 3).
- Named objects 7 -> 6 (`CrossTypeRule.AS_WRITTEN` moved to the edge).
- `CrossTypeRule`'s three implementations: the core's anonymous one swapped for the edge's `EngineCrossTypes`
  (`OneEditionFinishLineTest`).

**The core's contract with the test runner** (`CoreContractLedgerTest`):
- count 9: 1,400 -> 1,398 (`SpecCompiler#unchecked` out; then `SpecCompiler#typeQueryBody`, with the audit's N5);
- count 5's doors: 255, unchanged. The orchestrator's call 1, route (c), took this in place of a raise to 256.

**Main code:** +137 -106 lines. Tests, tools, build and records: +621 -110.

## What changed

1. **S482's real fix.**
   - **The row.** legend-engine's edition makes every `toOne` `toOneAsTheDatabase` (`EngineEditionRows`, `Fact.ALWAYS`),
     not only one of an operand TYPED `[0..1]`. An operand always empty keeps its own function, as before.
     - legend-engine sends `toOne_T_MANY__T_1_` to `processNoOp` by function, whatever the operand's multiplicity
       (`pureToSQLQuery.pure:10793`, 4.145.0).
     - The store resolver makes a `[*]` operand (a filtered to-many) and a `[1]` one (a to-one navigation over a LEFT
       OUTER JOIN) a `[0..1]` read after the type-checker.
     - Outside a store query it is still Pure's own `toOne` (`OUTSIDE`).
   - **The rebuild.** `SyntheticHeads.foldWrappedSpelling` rebuilt such a call over its canonical chain from its callee,
     losing what its code wrote. With the wider row that raised in the corpus's
     `testSavedRootPropogatedCorrectlyThroughFilter` on both lanes. It now uses `TypedNativeCall.with`.
   - **The tests.** `edge/EngineToOneOfNothingTest` pins legend-engine's answer at its door: NULL for a `toOne()` of
     nothing.
     - The cases: the query's own, an operand typed `[*]` and one typed `[1]`; a qualified property's body. Each is run on
       H2 through pure/v1's execute route, and each is typed as `toOneAsTheDatabase`.
     - The constraint under `validate` is typed as `toOneAsTheDatabase`. It is not run here:
       - `validate` is desugared only by the query's front door that test bodies use (`Compiler.resolveQuery`), not by
         pure/v1's route;
       - it takes a `Runtime` VALUE, which a lite model builds over no declared test data.
       - The run is the corpus's two `testConstraintUsageOfThisMilestoningContext2`.
     - **Bite:** all four fail without the row (measured: each "expected toOneAsTheDatabase, was toOne").
   - **The register.** S482 is not on `main` (its row is on the parked PR #154's branch). No answer moved here, so no row
     is written. The corrected diagnosis is this record's and the spike's: model code IS typed in the door's edition; the
     cause was the row's fact read on the typed multiplicity.
2. **`TypedQuery.unchecked()` deleted** (lite's functions with no cross-type check: an edition of no one's).
   - PCT's report-only measurement (`PctPlanRoute.onePlan`) plans the query as its door typed it. The refusal it dodged,
     `PlanEnv.refuseAnothersEdition`, went with build 4.
   - The placement tests' reference side (`EngineTablePlacementTest.inLegendPuresEdition`, was `asWrittenWithNoRow`) is
     legend-pure's edition. Their queries compare an Integer with a Float, which lite's edition refuses and legend-pure's
     answers.
   - The ties tests (`UpstreamTiesTest`) read the door's TYPED call (the orchestrator's call 2): at each upstream door the
     call is an edition's function, and lite's code calls none.
     - The set read is the six ties functions plus `maxOfTwoAsTheDatabase` and `minOfTwoAsTheDatabase`. At legend-engine's
       door `max(3, 3.0)` types as legend-engine's own row for two numbers, which overrides the ties row; outside a store
       query the planner turns it into the ties function.
     - Their one-type check ("the rows add nothing") reads against lite's edition, which has no row.
   - `EngineDateTimeTextRowTest`'s reference is lite's own `toString`, typed in lite's edition (its queries compare
     nothing across types).
3. **`SpecCompiler.unchecked`'s two users.**
   - **`Compiler.lowerResolved`: moved.**
     - The four-argument form takes the enclosing code's spec compiler where it took the model. The planner's one
       product caller, a nested query's column lineage (`PlanAllocations`), passes the query's own, so the nested query
       is typed in its code's edition.
     - The three-argument form is deleted. The product called it nowhere, and typing in an edition there reached the
       edition rows from outside the type-checker (+1 on the one-seam guard, measured and refused).
     - Its 15 callers in tests and the census tool pass a spec compiler; `PlannerSurfaceTest`'s rows are swapped and
       deleted.
   - **`testplan.ProgramFacts.statementEffects`: moved** (the orchestrator's call 1, route (c); the user's focus that day,
     "Really want to focus on getting test and product untangled and editions untangled").
     - The test planner's effect scan reads the program as its door admitted it, with that query's own spec compiler:
       `TestExecution.statementEffects(TypedQuery)`.
     - Each caller already admitted the program once through its door, and the scan moved to that point, so no hook gains
       a call:
       - `PureTestRunner` admits a setup in `runSetups` (the call `runSetup` made, moved), reads its effects there once,
         and remembers an inert setup, as before;
       - `ServiceTestRunner` admits the service's query before choosing its session;
       - the corpus's shared fixture (`MinimalCorpus`, test code) is admitted by its door's `admittedBody`.
     - `SpecCompiler.unchecked` is deleted with its last user. Its rule, `CrossTypeRule.AS_WRITTEN`, had legend-engine's
       rows as its one user left, so it moved to the edge as `edge.EngineCrossTypes`, beside legend-pure's
       `edge.PureCrossTypes`.
     - `CompileLatency` (a core measurement of legend-engine services) types in legend-engine's edition.
4. **The edition-reads ledgers count what they missed.**
   - `OutsideAStoreQuery` and `OfTheDatabase` are carriers, and `SpecCompiler.equalityFunction` a carrier member. The 7
     calls after the type-checker and the test plan's equality name are COUNTED: 8 sites, nothing newly read.
5. **`database.PlanStyle`: the relabel is dropped** (the audit's N7). Its 25 rows (core 20, system 5) are counted
   until PlanStyle is deleted by its own build.

## The moved tests

**The audit's fixes, round on the head (2026-12-06): 27 of 27 targets pass.** The narrow round covers what the fixes
touch:
- `//core:core_edge_tests`;
- the four guard targets;
- `//compatibility/test-runner:tests`;
- `//test-runner:runner_tests` (its 11 targets, the N4 test runner's own);
- both roster suites, whose host passes ran again and whose eight roster files are EXACT.

`//core:core_tests` was not rerun: no product class moved, only `edge.EngineEditionRows`'s message-form row.

**The first head's round:** 44 of 44 targets pass.
- `//spec:corpus_duckdb` and `//spec:corpus_h2`: the host passes ran on the head, and all eight roster files are EXACT.
- `//core:core_tests` (22 targets), `//core:core_edge_tests`, `//compatibility/test-runner:tests`.
- `//core:guardrails`, `//core:guardrails_edge`, `//compatibility/test-runner:guardrails`, `//test-runner:guardrails`.
- PCT channel B on DuckDB, its five suites.

**No test's answer moved.** On the way, measured and fixed in this branch:
- the corpus's `testSavedRootPropogatedCorrectlyThroughFilter`: the resolver's rebuild, item 1;
- five tests that read the deleted `unchecked()` and failed without it, item 2: two placement tests, one DateTime text
  test, two ties tests. A third ties test that read it was re-pointed with them.

## The audit's fixes (2026-12-06, the orchestrator's audit of B1a)

**B1, the blocker: the message form of `toOne` is main's row again.** `toOne(values, message)` keeps
`FIRST_OPERAND_ZERO_OR_ONE` (`EngineEditionRows`). legend-engine registers `processNoOp` for `toOne_T_MANY__T_1_`, the
one-argument form alone (`pureToSQLQuery.pure:10793`); the message form has no SQL translation there
(`pureToSQLQuery.pure:2892`, "No SQL translation exists"). The wider row made it the database's for a `[*]` or `[1]`
operand too, which legend-engine never does.
- **The test:** `EngineToOneOfNothingTest.theMessageFormOfAToOneThatIsNotTypedZeroOrOne_isPuresToOne`. A `[*]` operand
  and a `[1]` operand of `toOne('none')` inside a store query are typed as Pure's `toOne`, not `toOneAsTheDatabase`.
- **A follow-up for the user, main's answer and not changed here:** a `[0..1]` operand of the message form inside a store
  query is `toOneAsTheDatabase` on main, so lite answers NULL for an empty one. legend-engine has no SQL translation for
  the message form and refuses it. This residue is main's (its row, unchanged since L4), and is not changed by this build.

**N1: what legend-engine's door answers for `toOne()` of nothing, measured at run level.** The probe was a temporary test,
never committed. It ran three queries through pure/v1's execute route on H2:
- an operand typed `[*]` (`$p.events->filter(e|$e.kind == 'a').kind->toOne()`);
- one typed `[1]` (`$p.firm.legal->toOne()`, over a LEFT OUTER JOIN);
- a qualified property's body (`kindA()`).

Person `b` has none of the three, so each reads nothing for it.

| Code | `[*]` | `[1]` | qualifier |
|---|---|---|---|
| `main`'s row | NULL | NULL | NULL |
| `main`'s row plus #154's `Coercions` arm (4efa1a94) | NULL | NULL | NULL |
| B1a's row | NULL | NULL | NULL |
| B1a's row plus 4efa1a94's arm | NULL | NULL | NULL |

- **No answer moves without #154's check:** on `main`'s code and on B1a alike, legend-engine's door answers NULL, as
  legend-engine does. Its operand is typed `[*]` or `[1]`, so `main`'s row types Pure's `toOne`, and the lowering writes no
  check for it there. 4efa1a94's arm alone does not change that: it checks the row lane's `[0..1]`, and these operands are
  not typed `[0..1]`.
- **What moves once #154 lands:** #154 also makes a navigated read keep the type-checker's `[0..1]` (7869f69f). With
  that and 4efa1a94, `main`'s row raises "Cannot cast a collection of size 0 to multiplicity [1]" in five corpus tests
  where legend-engine answers NULL. B1a's row keeps NULL there; the spike measured it (`SPIKE.md`, the parked branch at
  4efa1a94, with and without the fix):
  - `isolationTest`;
  - the two `testConstraintUsageOfThisMilestoningContext2`;
  - `testQualifierWithFilterWithDataTypeResult`;
  - `testQualifierFunctionConsistencyWithDataTypeProperty` on H2.
- **S384 (`docs/SEMANTICS_REGISTER.md`, the row at :260) is stale; not edited here.** The row says legend-engine's case
  is "a row of the door's table, `EngineTable`". That table is gone: it is legend-engine's edition row since L4. The row
  also says lite still raises "a computed value empty at run time (legend-engine's answer not yet asked)". Inside a store
  query that is no longer true: legend-engine's edition makes every one-argument `toOne` its database's there, and the
  answer is NULL. Proposed wording for that part of the row's lite column:

  > At legend-engine's door, a `toOne()` inside a store query is legend-engine's edition's `toOneAsTheDatabase`, for
  > every operand, whatever its typed multiplicity (`EngineEditionRows`; legend-engine's `processNoOp`, registered for
  > `toOne_T_MANY__T_1_` by function, `pureToSQLQuery.pure:10793`, 4.145.0). The database writes no check there, so an
  > operand that reads nothing answers legend-engine's `null`: one that is always empty, a filtered to-many, a navigation
  > over an outer join, a qualified property's or a constraint's body (`EngineToOneOfNothingTest`, on H2). An operand
  > always empty is its SQL null (`processValue`, `:714`). Outside a store query it is Pure's own `toOne`, which raises,
  > as legend-engine's own Java does. Still lite's raise at that door: a literal list of two or more (legend-engine
  > refuses it at planning with legend-pure's sentence, the oracle's `raise.toOneOverMany`). The message form,
  > `toOne(values, message)`, has no SQL translation in legend-engine (`:2892`). Inside a store query lite types it as
  > Pure's `toOne` for a `[*]` or `[1]` operand, and as `toOneAsTheDatabase` for a `[0..1]` one, which answers `null`
  > where legend-engine refuses: a follow-up for the user's word.

**N2: tests that compare legend-pure's door's ANSWERS with legend-engine's for the same queries.** None is added; these
exist:
- `UpstreamTiesTest.theCorpussOwnCodeKeepsUpstreamsTies` runs three bodies' plans at both doors, on H2, and compares the
  rows they answer: `sort`, `max` of a list, and `max` of two.
- `EngineTestsStyleTest` compares both doors' test plans, which are equal but for the equality function each names:
  `theTestsOwnCodeIsPures`, `aQuerysOwnStoreFreeLetIsPures` and `aTestsLetReadInsideAQueryIsPures`. Its other two tests
  pin the plans' differences.
- `EngineTablePlacementTest` compares SQL texts: legend-pure's edition is the reference side.

**N3: the corpus's shared fixture (`MinimalCorpus`, test code) calls `DOOR.admittedBody`**, its door's admission, to read
a shared helper's effects in the corpus's edition. A helper that does not type there is now kept as a setup, so running
it names the helper in each test's failure. Before this fix, the typing error was thrown from the corpus's constructor
and killed every test.

**N4: `PureTestRunner`.**
- **The effect scan runs once per setup.** A setup's verdict is read the first time its door admits it; an effectful
  setup is remembered (`effectfulSetups`), as an inert one was already (`inertSetups`). The stale javadoc of
  `deriveSetups` is corrected: it resolves, and the verdict is read where the setup is admitted.
- **Kept: one change of meaning, and why.** On `main`, a setup was typed at session start with no edition's reading
  (`SpecCompiler.unchecked`). An inert setup that types there but not in its code's edition (a cross-type comparison in
  lite's edition, say) was skipped silently.
  - Now its admission fails, and each test of its package fails with "setup <fqn>() => <the typing error>", as an
    effectful setup that fails to type always did.
  - The old meaning is not kept: whether a setup is inert can be read only on a typed program, and the one typing in no
    one's edition is what this build deletes (the user's direction, "editions untangled").
  - A setup its door refuses is code that door refuses, and the failure now names it.
  - Measured: no test moved, rosters EXACT, `//test-runner:runner_tests` green.

**N5: the scan reads the program as the door admitted it.** `ProgramFacts.statementEffects` scans `admitted.body()`, a
door's rewrite included. The build's claim before this fix was not true of the code: it typed the resolved statements
again in the door's edition, so a door's rewrite never reached the scan.

**N6: `ServiceTestRunner` keeps the old failure's words.** The admission, the effect scan, the session's choice and the
run are one block under the run's one catch, as the admission and the run were on `main`. A service query that fails to
type in legend-engine's edition fails with "execute: " and the compile message, as running it did; a `Skip` passes
through. No broad catch is added (`SystemErrorShapeGuardrailTest` pins `ServiceTestRunner` at 4). One wording moves: a
private session that fails to OPEN is now "execute: <message>", where `main` threw it to the suite's loop, "harness:
<class>: <message>".

**N7: the PlanStyle relabel is dropped** (the user's ruling, quoted by the orchestrator: "agree on b - lets delete the code
and remove that  from going through all the pipleine at all!"). `database.PlanStyle` is a carrier again, and its rows
count, marked "COUNTED UNTIL DELETED". It is deleted by its own build, based on this head.

**N9: stale text cleared.**
- `EngineTablePlacementTest`: the orphan javadoc and the stale comments are cleared. The AS_PURE `toOne` case is named
  for what it pins: the same SQL.
- `EngineFloatTextRowTest`: line 68.

## For the user's decision (2026-12-07, put in place with `main`'s merge, `3b336f7c`)

Four things this build brings to the user. Each is in this section in full; the sections above say how each was found.

**1. Four edition-reads ledger pins move up, by counting reads that already existed, never by adding one.** The
ledgers (`EditionReadsLedgerTest`, `SystemEditionReadsLedgerTest`) had not counted the calls into
`compiler.spec.edition.OutsideAStoreQuery` and `OfTheDatabase`, nor the test plan's read of the equality function's
name. B1a made the two classes carriers, and `SpecCompiler.equalityFunction` a carrier member, so the ledgers count
them:

| Pin | Before | After | Why |
|---|---|---|---|
| Core, all sites | 64 | 70 | -1 deleted (`SpecCompiler -> CrossTypeRule.AS_WRITTEN`), +7 newly counted |
| Core, outside the compiler package | 35 | 39 | +4 newly counted |
| Core, the compiler package's own | 29 | 31 | -1 deleted, +3 newly counted |
| System rows | 52 | 53 | +1 newly counted |

The eight newly counted sites, each present on `main` before B1a (checked by `git grep` at `0d595e79`: the same calls,
the same count per file). Lines are as of this merge:
- `core/src/main/java/com/legend/resolver/ClassSources.java:245`: `OutsideAStoreQuery.all`
- `core/src/main/java/com/legend/resolver/ClassSources.java:247`: `OutsideAStoreQuery.node`
- `core/src/main/java/com/legend/resolver/StoreResolver.java:3111`: `OutsideAStoreQuery.all`
- `core/src/main/java/com/legend/planner/BodyPlanner.java:75`: `OfTheDatabase.settle`
- `core/src/main/java/com/legend/compiler/spec/UserCallInliner.java:255`: `OutsideAStoreQuery.placedAlike`
- `core/src/main/java/com/legend/compiler/spec/UserCallInliner.java:363`: `OutsideAStoreQuery.node`
- `core/src/main/java/com/legend/compiler/spec/UserCallInliner.java:420`: `OutsideAStoreQuery.node`
- `test-runner/src/main/java/com/legend/testplan/TestPlanner.java:242`: `SpecCompiler.equalityFunction`, the system rows

The 20 core and 5 system rows of `database.PlanStyle` are `main`'s own, unchanged, and counted until PlanStyle is
deleted. That is the user's ruling, "agree on b - lets delete the code and remove that  from going through all the
pipleine at all!", quoted beside them. B1b moves the 8 newly counted calls into the type-checker.

**2. One failure's wording moves.** In `ServiceTestRunner` (N6), a legend-engine service test whose private session
fails to OPEN now reads "execute: <message>". On `main` that failure was thrown to the suite's loop: "harness: <class>:
<message>". A service query that fails to type keeps `main`'s "execute: " wording.

**3. A follow-up, `main`'s answer, not changed here: the message form of `toOne` over a `[0..1]` operand inside a store
query.** In legend-engine's edition, `toOne(values, 'message')` of an operand typed `[0..1]` is `toOneAsTheDatabase` on
`main` (its row, unchanged since L4). An empty one answers NULL. legend-engine has no SQL translation for the message
form ("No SQL translation exists", `pureToSQLQuery.pure:2892`) and refuses it. A `[*]` or `[1]` operand is Pure's
`toOne` (pinned by `EngineToOneOfNothingTest.theMessageFormOfAToOneThatIsNotTypedZeroOrOne_isPuresToOne`).

**4. S384's proposed wording** (`docs/SEMANTICS_REGISTER.md`, the row at :260, stale since L4; not edited here). For the
part of the row's lite column about legend-engine's door:

> At legend-engine's door, a `toOne()` inside a store query is legend-engine's edition's `toOneAsTheDatabase`, for
> every operand, whatever its typed multiplicity (`EngineEditionRows`; legend-engine's `processNoOp`, registered for
> `toOne_T_MANY__T_1_` by function, `pureToSQLQuery.pure:10793`, 4.145.0). The database writes no check there, so an
> operand that reads nothing answers legend-engine's `null`: one that is always empty, a filtered to-many, a navigation
> over an outer join, a qualified property's or a constraint's body (`EngineToOneOfNothingTest`, on H2). An operand
> always empty is its SQL null (`processValue`, `:714`). Outside a store query it is Pure's own `toOne`, which raises,
> as legend-engine's own Java does. Still lite's raise at that door: a literal list of two or more (legend-engine
> refuses it at planning with legend-pure's sentence, the oracle's `raise.toOneOverMany`). The message form,
> `toOne(values, message)`, has no SQL translation in legend-engine (`:2892`). Inside a store query lite types it as
> Pure's `toOne` for a `[*]` or `[1]` operand, and as `toOneAsTheDatabase` for a `[0..1]` one, which answers `null`
> where legend-engine refuses: item 3 above.

**Also fixed with the merge:** `edge/EngineCrossTypes.java`, the class B1a's route (c) added, is registered in
`JavaEvalLedgerTest`'s funnel class register with its tenet argument. The PlanStyle build found `//core:census` red on
`theFunnelPackagesAreClosedRegisters` on B1a's base.

**The heavy round's one move, fixed (2026-12-07).** Both door-parity lanes (`//spec:door_parity_corpus_duckdb`, `_h2`)
went UNEXPLAINED 73 -> 75 and 70 -> 72 on #159's head (`12246055`), on the same two bodies:
`testAutoInferPKThroughExtend` and `testAutoInferPKThroughExtendThenSelectDroppingPK`.
- **The cause:** B1a's `toOne` row (`Fact.ALWAYS`). A reflected function body is typed in legend-engine's edition at the
  door, where that row makes its `toOne` `toOneAsTheDatabase`, and in lite's on the product side (`DoorParity.compare`
  plans the door's body with the product's spec compiler), where it stays Pure's `toOne`.
- **The scope id:** the body's VALUES rows are registered under a scope id that hashed the raw typed text
  (`FunctionBodyRows.scopeId`), so the same lambda got two names (`fn:9ac5f018:7022` and `fn:42b73a97:7034`).
- **Nothing else:** with the ids masked, the two plans were byte-identical (8,568,657 and 8,564,370 characters); the rows
  record no function's name.
- **The fix (the orchestrator's option A):** the scope id hashes the lambda as its code wrote it. Each call an edition
  chose is printed as the call its code wrote (`TypedNativeCall.asWritten`, read through the call as `writtenId` is),
  so the name is the same in every edition.
- **Lite's ids are byte-identical**: its code holds no call an edition chose.
- **Pinned by `resolver/FunctionBodyScopeIdTest`:** the same lambda in both editions has one scope, though typed apart;
  and lite's scope is the raw text's hash and length, as before.
