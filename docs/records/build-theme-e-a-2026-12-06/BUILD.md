# B1a: legend-engine's toOne in every place, the edition of no one's deleted, the ledgers made honest (2026-12-06)

Roadmap step B1, first part (`docs/records/ROADMAP-goals-2-and-3-2026-12-06.md` on `claude/c07-wip-z7trsb`), the
orchestrator's brief of 2026-12-06 ~19:53Z. Branch `claude/build-theme-e-a-f4703r`, from `main` at `0d595e79`. The spike
that priced it: `docs/records/spike-theme-e-2026-12-06/SPIKE.md` on `claude/spike-theme-e-f4703r`.

## The numbers

Measured on the head against `main` (`0d595e79`).

**The edition-reads ledgers** (the core's `EditionReadsLedgerTest`; the system's rows, `SystemEditionReadsLedgerTest`):

| Ledger | Before | Deleted | Moved | Relabelled | Newly counted | After |
|---|---|---|---|---|---|---|
| Core, all sites | 64 | -1 (`SpecCompiler -> CrossTypeRule.AS_WRITTEN`) | 0 | -20 (`PlanStyle`) | +7 (`OutsideAStoreQuery` 6, `OfTheDatabase` 1) | 50 |
| of which: outside the compiler package (row 1.1's "37", 35 today) | 35 | 0 | 0 | -20 | +4 (`ClassSources` 2, `StoreResolver` 1, `BodyPlanner` 1) | 19 |
| of which: the compiler package's own | 29 | -1 | 0 | 0 | +3 (`UserCallInliner`) | 31 |
| System rows (the test runner's, compatibility's) | 52 | 0 | 0 | -5 (`PlanStyle`) | +1 (`TestPlanner -> SpecCompiler.equalityFunction`) | 48 |

- **Deleted, one read:** `SpecCompiler.unchecked`'s rule. legend-engine's rows' read of the same rule is renamed, not
  counted twice: it moved to the edge as `edge.EngineCrossTypes`.
- **Moved:** nothing, in B1a. B1b moves the 8 newly counted.
- **Relabelled:** 25 rows of connection data.
- **The 19 sites outside the compiler package:**
  - the 14 door and rows-provider sites, which stay;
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
- count 9: 1,400 -> 1,399 (`SpecCompiler#unchecked` out);
- count 5's doors: 255, unchanged. The orchestrator's call 1, route (c), took this in place of a raise to 256.

**Main code:** +118 -100 lines. Tests, tools and build: +330 -99.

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
5. **`database.PlanStyle` RELABELLED as connection data.** Its 25 rows (core 20, system 5) left the ledgers; nothing was
   deleted.
   - It is a record of two fields since the setup-SQL build. It varies by DOOR (`PRODUCT` and `EDGE_CONNECTION`, the
     pure and engine doors sharing the second), never by edition.
   - AGENTS.md's one-seam table names connection data as data the dialect reads, not a hook.

## The moved tests

Round on the head: 44 of 44 targets pass.
- `//spec:corpus_duckdb` and `//spec:corpus_h2`: the host passes ran on the head, and all eight roster files are EXACT.
- `//core:core_tests` (22 targets), `//core:core_edge_tests`, `//compatibility/test-runner:tests`.
- `//core:guardrails`, `//core:guardrails_edge`, `//compatibility/test-runner:guardrails`, `//test-runner:guardrails`.
- PCT channel B on DuckDB, its five suites.

**No test's answer moved.** On the way, measured and fixed in this branch:
- the corpus's `testSavedRootPropogatedCorrectlyThroughFilter`: the resolver's rebuild, item 1;
- five tests that read the deleted `unchecked()` and failed without it, item 2: two placement tests, one DateTime text
  test, two ties tests. A third ties test that read it was re-pointed with them.
