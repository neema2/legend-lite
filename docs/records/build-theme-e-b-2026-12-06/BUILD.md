# B1b: the edition confined to the type-checker (2026-12-06)

Roadmap step B1, second part (the orchestrator's brief of 2026-12-06 ~21:32Z; the plan:
`docs/records/build-theme-e-b-2026-12-06/PLAN.md`). Branch `claude/build-theme-e-b-f4703r`, on B1a's head `3e634e78`
(`claude/build-theme-e-a-f4703r`). Measured against B1a's head.

## The numbers

**The edition-reads ledgers**, read by the guards (`EditionReadsLedgerTest`, `SystemEditionReadsLedgerTest`), PlanStyle
counted until it is deleted (B1a's N7):

| Ledger | B1a | Deleted | Moved into the type-checker | After |
|---|---|---|---|---|
| Core, all sites | 70 | -8 | +2 | 64 |
| of which: outside the compiler package, PlanStyle aside | 19 | -5 | 0 | **14** |
| of which: PlanStyle's (counted until deleted) | 20 | 0 | 0 | 20 |
| of which: the compiler package's own | 31 | -3 | +2 | 30 |
| System rows | 53 | 0 | 0 | 53 |

- **Deleted, after the type-checker (8 calls):**
  - `OutsideAStoreQuery.all` and `.node` from the resolver (`ClassSources` 2, `StoreResolver` 1);
  - `OutsideAStoreQuery.node` and `.placedAlike` from the inliner (`UserCallInliner` 3);
  - `OfTheDatabase.settle` from the planner (`BodyPlanner` 1);
  - `Feature.answered` from the planner (`BodyPlanner` 1).
- **Moved into the type-checker (2 calls):** `SpecCompiler -> OutsideAStoreQuery.written` and `SpecCompiler ->
  OfTheDatabase.flagsOf`. The type-checker writes each call's answer outside a store query and its answers by database
  on the typed call, at each of its exits.
- **The 14 left outside the compiler package** are the door and rows-provider sites alone. They are measured by
  `EditionReadsLedgerTest` and held by the zero rule below:
  - `Compiler` 3, `server.LiteV1Planning` 1;
  - `edge.EngineComparisons` 3, `edge.PureComparisons` 1, `edge.ModelInput` 2;
  - `edge.EngineEditionRows` 2, `edge.PureEditionRows` 2.
- **The system rows, unchanged at 53:** the test doors' and the harness's admissions, PlanStyle's 5, and `TestPlanner ->
  SpecCompiler.equalityFunction` (the equality function a body's plan names, read off the spec compiler after typing,
  which is the type-checker's choice read, not the edition).

**The zero rule** (`ArchitectureTest.theEditionIsTheTypeCheckersAndItsSeamsAlone`, run again over the system's jars):
- No main class outside the compiler package depends on `compiler.spec.edition` but 10 named seam classes:
  - the doors: `Compiler`, `TypedQuery`, `server.LiteV1Planning`, `edge.EngineComparisons`, `edge.PureComparisons`,
    `edge.ModelInput`;
  - the rows' providers: `edge.EngineEditionRows`, `edge.PureEditionRows` and the two rows they share,
    `edge.UpstreamTies` and `edge.EmptyCellTexts`.
- Its bite: `theZeroRuleBitesAPlantedReader` (the ledger's planted `planner.PlantedEditionReader`).
- The uncounted calls after the type-checker: 0 (the rule passes over the core's and the system's jars).

**The one-seam guard** (`OneSeamScoreboardTest`):
- B1a 166 / 4 / 22 -> **140 / 4 / 22** (the ruled seams' calls / flags / hook types).
- The other totals: raw 320 -> 309, method level 317 -> 286, layer 257 -> 246; counted 23.
- `EditionRows` 147 -> 142 and `CrossTypeRule` down (B1b's step 1: the inliner and the resolver read the typed tree, not
  the rows).
- `ResultSink` 44 -> 43: `Execution.run`'s overload taking legend-engine's flags, deleted.
- **One chain end changed, RULED by the user** (2026-12-06 ~22:20Z, "yes okay to pin moving to type checker"):
  `OutsideAStoreQuery#written`, the type-checker's last pass, in place of `#all` and `#node`, the planner's reads.
- No pin moved up.

**The core's contract with the test runner** (`CoreContractLedgerTest`):
- count 9: 1,398 -> 1,394. Gone are the members that carried legend-engine's flags (`PlanEnv#withFeatures`,
  `PlanEnv#features`, `PlanMaker$Program#features`) and `PlanEnv#frame`, whose one test-runner reader (an accessor in
  `BodyDriver`, read by nothing) went with them.
- count 5's doors: 255, unchanged. `PlanEnv#frame` became test-only when the planner's `featuresOf` went (256), until
  its unused reader was deleted.

**Other pins, all shrinks:** `JavaEvalLedgerTest`'s `BodyPlanner` 289 -> 272; `SystemJavaEvalLedgerTest`'s `BodyDriver`
489 -> 485 (the flags no longer handed to the planning half, and the unread frame accessor).

**Main code:** +521 -294 lines. Most of it is the typed records the type-checker now writes. Tests, tools and records:
+293 -181.

## What changed

1. **Each call's answer outside a store query, on the typed call** (step 1).
   - `TypedNativeCall.Written` (what the code wrote) carries `Outside`: Pure's own function, the CAST marker, `false` or
     `-1`. The type-checker writes it where it chooses the edition's function, and at each of its exits for calls minted
     later (`SpecCompiler.answered`, `OutsideAStoreQuery.written`).
   - `TypedSlice` carries its outside function the same way.
   - The resolver (`ClassSources`, `StoreResolver`) and the inliner (`UserCallInliner`) read the typed tree through
     `compiler.spec.typed.OutsideForms`, never the edition's rows.
2. **The answers by database, and the code's flags, settled in the type-checker** (step 2a).
   - `TypedNativeCall.ByDatabase` holds the database's own function per set of databases, Pure's fallback, and the
     refusal's name. The planner picks by its statement's database (`planner.DatabaseSettled`); it asked the rows itself
     until now (`OfTheDatabase.settle`, deleted).
   - legend-engine's execution flags (`withFeatureFlags`, an execute's context argument) are read where the
     type-checker types the program (`OfTheDatabase.flagsOf`), the program's flags held by the spec compiler for every
     body it reaches. A flag nothing consumes is refused by name there.
3. **The flags' four carriers past the type-checker deleted:**
   - `TypedQuery.executionPlan`'s and `Execution.run`'s flags (their flagged overloads);
   - the planner's state (`PlanEnv.features`, `withFeatures`, `ProgramState`'s, `ProductStatements.env`'s and
     `PlanMaker.program`'s parameters, `BodyPlanner.featuresOf`);
   - the test runner's `PlanningOptions` and `ExecuteOptions` settings;
   - the test door's parameters.
   - A test that set flags on the runner writes them in its query (`withFeatureFlags`): `SubstrIndexingTest`,
     `SubstringRangeTest`.
4. **The zero rule**, above.
5. **The code-shape guards:**
   - the program's flags are a final set the typing frame holds (`CodeShapeGuardrailTest.mutableInstanceStateIsExplicit`);
   - a call's databases are kept in their written order (`NoSaltedIterationOrderTest`).

## The moved tests

**Round on the head: 55 of 55 targets pass.**
- `//core:core_tests` and `//core:core_edge_tests`.
- The four guard targets: `//core:guardrails` (the zero rule and its bite included), `//core:guardrails_edge`,
  `//compatibility/test-runner:guardrails` and `//test-runner:guardrails`.
- `//compatibility/test-runner:tests` and `//test-runner:runner_tests`.
- `//spec:corpus_duckdb` and `//spec:corpus_h2`: the host passes ran on the head, and all eight roster files are EXACT.
- PCT channel B on DuckDB, its five suites.

The system guard's first run on the head failed on two shrinks of the unread accessor's deletion, and they are pinned
down (count 9 1,395 -> 1,394; `BodyDriver` 488 -> 485). Its rerun passes.

**No test's answer moved.**

The test edits (44 files) are call-site moves, with no expected answer changed:
- callers of the deleted flagged overloads (`executionPlan`, `Execution.run`, `TestDoor.planned`, `PlanMaker.program`,
  `ProductStatements.env`), moved to the unflagged forms;
- the two substring tests, whose flags are now written in the query;
- `PlannerSurfaceTest`'s signature rows;
- `DeclaredTextEditionsTest` types its call and reads it through `OutsideForms`;
- the guards' pins and notes above.
