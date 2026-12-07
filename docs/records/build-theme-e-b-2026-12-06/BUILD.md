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

**Main code:** +521 -297 lines. Most of it is the typed records the type-checker now writes. Tests, tools and records:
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

## The audit's fixes (2026-12-06/07, the orchestrator's independent audit of `dddeb7af`: land after fixes)

**The guards, measured on the head:**
- **The one-seam guard:** 140 / 4 / 22, unchanged by the fixes (raw 309, method level 286, layer 246, counted 23). An
  intermediate form raised it, and was refused, not pinned: asking legend-pure's cross-type rule for the across-types
  answer at a second place (`CrossTypeRule` 38 -> 39, `EditionRows` 142 -> 143). Both asks go through one helper,
  `OutsideAStoreQuery.puresAcross`.
- **The edition-reads ledgers:** core 64, system 53, unchanged. An intermediate form read the program's flags at a
  second place (`SpecCompiler -> OfTheDatabase.flagsOf` 1 -> 2), refused; one helper, `SpecCompiler.ownFlags`.
- **The zero rule:** tightened (S3) and green, over the core's jars and the system's.
- **New:** `ArchitectureTest.theCallsAnswersAreReadByTheirReadersAlone` (N1), green over both.
- **The comparison code** (`OneEqualityLedgerTest`): 13,857 -> 13,856, a shrink pinned down. `EqualityClasses`' private
  comparison check is folded into `comparisonOf`; an intermediate form was 12 lines over and was refused.
- **The core's contract with the test runner:** count 9 1,394, count 5's doors 255, unchanged.
- **Main code of the fixes:** +292 -99 lines. Tests, tools and build: +230 -20.

**The round on the head: all green.**
- 55 of 55 on the fixes' first full form, but for the guards' moves above.
- Then on the head:
  - the three guard targets;
  - 51 of 51 of `//core:core_tests`, `//core:core_edge_tests`, `//compatibility/test-runner:tests`,
    `//test-runner:runner_tests`, both roster suites (all eight roster files EXACT) and PCT channel B on DuckDB (its
    five suites).


### Answers that move, for the user

1. **legend-engine's execution flags on an execute's context now change that execute's query (MUST-FIX 1).** The flags
   are those an `execute(f, m, r, ^ExecutionOptionContext(executionOptions = ^FeatureFlagOption(flags = ...)), ext)`
   writes. This is a fix of a defect `main` and B1a already had, not a repair:
   - On B1a (`3e634e78`), the planner read an execute's context flags off the frame it built (`BodyPlanner.featuresOf`,
     `env.frame()`). A temporary print, never committed, showed the frame was never set where the flags were merged
     on legend-engine's test door, so the flags were dropped: "no frame" in all 12 merges, never a frame.
   - Two shapes were measured: a body whose statement is the execute, and a let bound to the execute's result.
   - `main` (`0d595e79`) has the same code there: no change to `BodyPlanner`, `ProductStatements`, `FramePlanner` or
     `ExecuteChainAssembly` between `main` and B1a. Measured by the code, not run.
   - Now the type-checker reads the context where it types the execute, bound through the body's lets, the query a let
     binds included, and writes the flagged functions on the calls of that execute's query
     (`OutsideAStoreQuery.written`, `ExecutionContext.contextFeatures`).
   - **What moves:**
     - `CORRECT_SQL_SUBSTRING_INDEXING` on the context makes legend-engine's `substring` in that execute's query its
       corrected `substr`;
     - `LEGACY_SQL_NULL_UNSAFE_EQUALS` makes its equality the database's plain `=`;
     - a flag nothing consumes (`VARIANT_TYPE_AS_INPUT`, `USE_DB_NATIVE_IMPLICIT_NULL_ORDERING`) is refused by name.
   - **How many tests move: none.** Both roster suites are EXACT and PCT channel B is green. No test of the corpus's,
     PCT's or the core's writes an `ExecutionOptionContext` (the only text that names one is in main code and the
     prelude).
   - Pinned by `EngineTestsStyleTest.aFlagOnAnExecutesContextChangesItsQuerysCalls` (three shapes: the statement, a let
     of the result, a let of the query) and `anUnconsumedFlagOnAnExecutesContextIsRefusedByName`. Both are RED on
     `dddeb7af` and on `3e634e78`, and GREEN here.
2. **A new refusal (S2's residue).** An execute inside a function's body whose context names a flag nothing consumes is
   refused by name when that body is typed, which the model check (`compilation/compile`) does for every body. Before,
   it was refused only if a planned query reached the body. A body's own `withFeatureFlags` is no longer read at all
   (S1), so it never refuses anything there.

### What was fixed

- **MUST-FIX 2: a comparison in a generic body, outside a store query, answered as legend-pure answers it by the call's
  types.**
  - The type-checker writes legend-pure's answer across types on the call (`TypedNativeCall.Outside.acrossTypes`: false,
    or -1), asked of legend-pure's cross-type rule where it chooses the call.
  - The place where code is placed outside a store query (`compiler.spec.OutsideForms`, moved from
    `compiler.spec.typed`, given the model) finishes it once the types are the call's: where `EqualityClasses.crossing`
    finds two types, the answer; otherwise the call.
  - `EqualityClasses` reads types alone. No new hook, flag or edition read outside the type-checker.
  - `same(1, 1.0)` is false again, as on B1a; on `dddeb7af` it was `SELECT 1 = CAST(1.0 AS DOUBLE PRECISION)`, true.
  - Pinned by `PureMeaningEngineTest.aComparisonInAGenericBodyOutsideAStore_legendPuresAnswerByTheCallsTypes`, five
    calls: `same(1, 1.0)`, `same(1, 'a')`, `same(2, 2)`, `has([1, 2], 2.0)`, `at([1, 2], 2.0)`. RED on `dddeb7af`,
    GREEN on `3e634e78` and here.
- **S1, the flags' scope:** the program's flags are those its own statements write (`withFeatureFlags` in the door's
  query), as before B1b. A function's body is under the program's flags alone; its own `withFeatureFlags` is not read.
- **S2, where the refusal fires:** a program's unconsumed flag is refused where the door types the query. A function
  body's `withFeatureFlags` refuses nothing. The one residue is above.
- **S3, the zero rule tightened:**
  - No main class depends on `compiler.spec.edition` but its own package, the type-checker's four readers (`SpecCompiler`,
    `Typer`, `CastChecker`, `GenerateTestDataChecker`; `THE_TYPE_CHECKERS_READERS`) and the 10 seams.
  - The inliner, the chain assembly, the result splice and the typed tree are inside the rule now; none of them reads
    the edition.
- **S4, a missing answer refused by name:**
  - Every call an edition chose carries an answer outside a store query, `SAME` written where it is the call itself.
  - A chosen call that reaches the place where code is placed with no answer (one built after the type-checker's last
    pass) is refused by name (`TypedNativeCall.outsideAStoreQuery`). Before, it read as "the same".
  - A call no edition chose carries no record, and is itself.
- **N4, the spec compiler's mutable flags, bounded:**
  - A spec compiler is made per query (`TypedQuery`'s constructor, `inEdition`, `inEditions`), shared only by that
    query's own rewrites (`withBody`, `withOptions`), and the model check makes its own (`Compiler.bodyFailures`).
  - No held model, server or cache keeps one, so one program's flags cannot reach another's.
  - The set is final and filled once (`typeQueryBodyMarked`); a second program's different flags are refused by name.
  - Not removed: knowing the flags before the first body is typed needs a second reader of the protocol tree, or
    typing the query twice.
- **N5:** the equality function a body's plan names is fixed where the spec compiler is made
  (`SpecCompiler.equalityFunction`, a final field), the type-checker's choice in the admitted edition, no longer read
  off the edition after typing.

### The nits

- **N1:** the call's answers (`outsideAnswer`, `acrossTypesAnswer`, `byDatabase`) are read only by their readers:
  `OutsideForms`, `planner.DatabaseSettled` and the type-checker's pass that writes them. This is held by a new rule,
  `ArchitectureTest.theCallsAnswersAreReadByTheirReadersAlone`, also run over the system's jars.
- **N2:** the edition-reads ledger's two new rows, both the type-checker's own:
  - `compiler.spec.SpecCompiler -> compiler.spec.edition.OutsideAStoreQuery.written`, the last pass that writes the
    answers;
  - `compiler.spec.SpecCompiler -> compiler.spec.edition.OfTheDatabase.flagsOf`, the program's flags.

  They go to the user with the PR.
- **N3:** PCT's `RouteAudience` counts each door's cases, the flag half gone with the flags; the ENGINE lane's check
  reads the door alone.

### The cheap checks

- (a) `LitesCodeWritesNoEditionAnswerTest`: typing lite's programs (13 query shapes the core's tests use, and the
  functions they reach) writes no outside answer and no answer by database on any call.
- (b) **The stress corpus's compile timings**, `bazel run //core:compile_latency -- --corpus stress --passes 3`, 6,087
  cases, B1a (`3e634e78`) against this head. The sums are in milliseconds, over each case's last pass:

  | Run | total | names | type | lower | render | total p50 / p95 |
  |---|---|---|---|---|---|---|
  | B1a | 8,315 | 448 | 396 | 7,105 | 365 | 1.08 / 2.98 |
  | this head, the run beside B1a's | 8,534 | 450 | 447 | 7,254 | 383 | 1.10 / 3.04 |
  | this head, two earlier runs | 9,353 / 9,406 | 483 / 506 | 544 / 499 | 7,917 / 7,999 | 409 / 402 | 1.23 / 1.19 |

  - Measured beside each other, the head is 2.6% slower in all, and 13% slower in typing (+51 ms over 6,087 cases).
    That is the type-checker's new last pass, which writes the answers outside a store query and by database.
  - The machine's own drift between runs is about 12%: the two earlier runs of the same head against the run beside
    B1a's. So only the order of the typing stage's cost is measured, not its exact size.
  - The failures and skips are the same on both, 25 kinds.
  - The tool had refused every service since B1a: its services are typed in legend-engine's edition, whose rows the
    edge installs, and the edge was not on its classpath. It is a manual tool, which no round runs. It is given the
    edge here (`core/BUILD.bazel`), and B1a's run used the same one-line change, never committed there.

## For the user's decision: why a build that confines the edition grows the main code (2026-12-07)

**B1b's main code against B1a (`3e634e78`): +730 -313 lines, net +417.** Of that, code is +465 -232, net +233, and
comments are +218 -79, net +139. Blank lines are the rest.

**Why it grows.** The build trades one call for two halves.
- Before: the planner, the resolver and the inliner each called into the edition after the type-checker. They asked
  `OutsideAStoreQuery.all` and `.node` "what does this call mean outside a store query", asked
  `OfTheDatabase.settle` "which function on this database", and merged legend-engine's flags in
  `BodyPlanner.featuresOf`.
- After: the type-checker writes each answer on the call as typed data, and the planner's side reads that data. A
  question asked in one line at the place of use becomes a record (what can be answered), a writer (the type-checker's
  last pass) and a reader (where code runs).
- What is bought: no class after the type-checker can see the edition (the zero rule, held by a guard), and the
  edition's reads outside the compiler package go from 19 to 14.

| File | Net | Code / comments | What it is | What it deletes or replaces |
|---|---|---|---|---|
| `compiler/spec/typed/TypedNativeCall.java` | +154 | +89 -1 / +49 | The records on the call: `Outside` (Pure's function, a cast, false, -1, `SAME`, and `acrossTypes`), `ByDatabase` (the database's own function per database, Pure's fallback, the refusal's name) and their accessors | The planner's and resolver's questions to the edition's rows after the type-checker, which had no data to read |
| `compiler/spec/edition/OutsideAStoreQuery.java` | +132 | +119 -15 / +29 -6 | The type-checker's last pass (`written`), which writes each call's answers: across types (MUST-FIX 2); the execute context's flags and the let-bound query (MUST-FIX 1) | Its `all`, `node` and `placedAlike`, which the resolver and the inliner called after the type-checker (moved to `OutsideForms`, reading the records); and `BodyPlanner.featuresOf`'s frame read, which never had a frame (MUST-FIX 1) |
| `compiler/spec/SpecCompiler.java` | +65 | +45 -10 / +23 | The pass at each typing exit; the program's flags, set once (N4); the equality function fixed at construction (N5) | `BodyPlanner.featuresOf` (BodyPlanner -19); the flags' four carriers: `PlanEnv` -6, `ProgramState` -6, `Execution` -9, `TypedQuery` -6, `ProductStatements` -4, `PlanMaker` -1, `PlanningOptions` and `ExecuteOptions` -6, `BodyDriver` -4 |
| `compiler/spec/OutsideForms.java` (new) | +52 | +28 / +17 | Where code is placed outside a store query, reading the call's records; the across-types answer finished by the call's types | `OutsideAStoreQuery.all`, `.node` and `.placedAlike`, which read the edition's rows from the resolver and the inliner |
| `planner/DatabaseSettled.java` (new) | +48 | +30 / +13 | The planner picks the call's function for the statement's database from `ByDatabase` | `OfTheDatabase.settle`, which read every installed edition's database rows in the planner (deleted; `OfTheDatabase` +32 -26 code, now its writer `answered` and `flagsOf`) |
| `compiler/spec/typed/TypedSlice.java` | +12 | | A slice's Pure slice as data on it | The resolver's `puresOwn` question for a slice |
| `compiler/spec/typed/ExecutionContext.java` | +8 | | The public reader of an execute context's flags, for the type-checker | (MUST-FIX 1's reading) |
| Everything else | -54 | | The callers moved (the carriers' parameters deleted, the readers re-pointed), `OfTheDatabase` +10 and `Scalars` +1 among them | |

**What the growth buys, in the guards' own numbers:**
- the edition's reads outside the compiler package: 19 -> 14 (`EditionReadsLedgerTest`);
- the zero rule, new: nothing but the type-checker's four classes and the 10 seams depends on the edition;
- the one-seam guard: 166 -> 140;
- the flags no longer travel past the type-checker (four carriers deleted);
- the one new reader rule: the call's answers are read by their readers alone.

What it costs: about +233 lines of code, and 13% more time in the typing stage of the stress corpus, measured beside
B1a (+51 ms over 6,087 cases; the timings above).
