# B1a: legend-engine's toOne in every place, the edition of no one's deleted, the ledgers made honest (2026-12-06)

Roadmap step B1, first part (`docs/records/ROADMAP-goals-2-and-3-2026-12-06.md` on `claude/c07-wip-z7trsb`), the
orchestrator's brief of 2026-12-06 ~19:53Z. Branch `claude/build-theme-e-a-f4703r`, from `main` at `0d595e79`. The spike
that priced it: `docs/records/spike-theme-e-2026-12-06/SPIKE.md` on `claude/spike-theme-e-f4703r`.

## The numbers

Measured on the head (`fb7adf85`) against `main` (`0d595e79`).

**The edition-reads ledgers** (the core's `EditionReadsLedgerTest`; the system's rows, `SystemEditionReadsLedgerTest`):

| Ledger | Before | Deleted | Moved | Relabelled | Newly counted | After |
|---|---|---|---|---|---|---|
| Core, all sites | 64 | 0 | 0 | -20 (`PlanStyle`) | +7 (`OutsideAStoreQuery` 6, `OfTheDatabase` 1) | 51 |
| of which: outside the compiler package (row 1.1's "37", 35 today) | 35 | 0 | 0 | -20 | +4 (`ClassSources` 2, `StoreResolver` 1, `BodyPlanner` 1) | 19 |
| of which: the compiler package's own | 29 | 0 | 0 | 0 | +3 (`UserCallInliner`) | 32 |
| System rows (the test runner's, compatibility's) | 52 | 0 | 0 | -5 (`PlanStyle`) | +1 (`TestPlanner -> SpecCompiler.equalityFunction`) | 48 |

No read of the edition was deleted or moved in B1a: B1b moves the 8 newly counted. The relabelled 25 are connection
data. The 19 sites outside the compiler package are:
- the 14 door and rows-provider sites, which stay;
- `BodyPlanner -> Feature.answered`;
- the 4 newly counted calls.

**The one-seam guard** (`OneSeamScoreboardTest`, pinned by #156): calls from outside a hook's place 166, flags 4, hook
types 22 -- unchanged. One intermediate form raised it, and was refused: the three-argument `lowerResolved` typing in
lite's edition reached `EditionRows` from `Compiler`, 147 -> 148 (item 3).

**Main code:** +30 -33 lines (5 files). Tests, tools and build: +309 -89.

**The core's contract with the test runner** (`CoreContractLedgerTest`):
- count 9 unchanged, 1,400;
- count 5's doors 255 -> 256, PENDING the user's word, in its own commit (`fb7adf85`, droppable). `SpecCompiler#unchecked`
  is the test runner's alone now. B1b deletes it.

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
   - The ties tests (`UpstreamTiesTest`) read the door's TYPED call (the orchestrator's ruling): at each upstream door the
     call is an edition's function (a ties function, or legend-engine's max and min of two), and lite's code calls none.
     Their one-type check reads against lite's edition, which has no row.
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
   - **`testplan.ProgramFacts.statementEffects`: NOT moved; the orchestrator ruled (c) for B1b, and its contract pin is
     PENDING the user's word.**
     - The test planner's effect scan runs on a setup function before any door admits it. It types the bodies it reaches
       with no cross-type check, and lite's edition would refuse an engine library's crossing there.
     - Its callers (the corpus, `PureTestRunner`, `ServiceTestRunner`) reach their door's edition only through the doors'
       hooks (`Audience.admitted`, `EngineProjectAudience`): new call sites the one-seam guard counts.
     - Options:
       - (a) the scan takes the door's `Edition` as a value: a new edition read in the test runner, on the system ledger;
       - (b) the scan runs after admission, on the admitted query's spec compiler: a reorder in `PureTestRunner`'s setup
         derivation, and the corpus's;
       - (c) it stays, named, as the last user of `SpecCompiler.unchecked`.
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
