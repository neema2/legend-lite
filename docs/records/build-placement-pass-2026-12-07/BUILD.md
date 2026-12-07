# The placement pass: one place decides where a call runs (2026-12-07)

The orchestrator's brief of 2026-12-07 (goal 2, editions as wrappers around a lean core; the user, ~03:20Z: "if you are
confident it will work and confident that it's better design/architecture let's go for it"). Branch
`claude/build-placement-pass-f4703r`: main `836bd31e` (B1a) merged forward into the venue spike
(`claude/spike-venue-pass-f4703r`, `520d361a`), then this build. Invariants 2.1, 2.4 and 2.7 of
`docs/records/ARCHITECTURE-TARGET-2026-12-07.md` (on `claude/c07-wip-z7trsb`).

## The numbers

**OneSeamScoreboardTest** (compatibility's system guards):
- calls from outside a hook's place, the ruled seams: **166 -> 163, deleted 3, reclassified 0**;
- raw 320 -> 316, method level 317 -> 313, layer 257 -> 253, counted 23;
- flags **4 -> 4**; hook types 22.
- `CrossTypeRule` 43 -> 40 raw, `EditionRows` 147 -> 146 raw. All pinned DOWN, with dated notes.
- **Red on purpose, not pinned (the orchestrator's ruling, the user to rule):** one new chain end, `OutsideAStoreQuery#call`,
  in place of `#all` and `#node` (both gone, their rows taken out).

**OneSeamLedgerTest** — **red on purpose, not pinned (the same ruling).** These are the pass's reads of a function's facts
by the function's id: `EditionRules#puresCrossTypes`, `#puresOwn`, `OfTheDatabase#where`, and
`OutsideAStoreQuery#acrossTypesAsPure`'s two `inBody` calls.

| Hook type | Pinned | Measured |
|---|---|---|
| `EditionRows` | 26 | 29 |
| `CrossTypeRule` | 10 | 11 |

**The edition-reads ledger** (`EditionReadsLedgerTest`): the placement rows go from **6 to 2**.
- Gone, the five calls that decided a call by where it runs as they found it:
  - `UserCallInliner -> OutsideAStoreQuery.node`, 2;
  - `ClassSources -> OutsideAStoreQuery.all` and `.node`, 1 each;
  - `StoreResolver -> OutsideAStoreQuery.all`, 1;
  - `BodyPlanner -> OfTheDatabase.settle`, 1.
- Come, the pass's one call, `StoreResolver -> EditionPass.settle`. `EditionPass` is now a counted carrier, so the ruled
  place is seen; that is the one way this ledger's measure moved.
- Kept: `UserCallInliner -> OutsideAStoreQuery.placedAlike`, **the one early refusal** (below).

**Nothing after the type-checker holds or is handed an edition:** `NoEditionAfterTheTypeCheckerTest` is pinned at **0**,
with two bite tests (a planted holder and a planted call).

**No placement by default:** `NoDefaultPlacementTest` is pinned at **0**, with one bite test.

**Other pins, all moved down with dated notes:**

| Pin | Before | After |
|---|---|---|
| `JavaEvalLedgerTest`, `BodyPlanner` | 288 | 287 |
| `SystemJavaEvalLedgerTest`, `BodyDriver` | 489 | 488 |
| `CoreContractLedgerTest`, count 9 (`StepAfterInlining#checked` no longer called by the test runner) | 1,398 | 1,397 |

The `CodeShapeGuardrailTest` allowlist row `StoreResolver.settled` became `StoreResolver.placementFacts` (renamed, not
added).

**Main code against main `836bd31e`: +631 -196.**

| Part | Lines |
|---|---|
| The spike's own commits | +317 -42 |
| This build | +355 -195 |
| of which option (ii), no default placement (79 sites converted, one line each) | +107 -81 |
| of which the notes record and the speed fixes | +100 -43 |

Why it grows: it adds a stage.
- The pass (`EditionPass`, 131 lines, a third of them javadoc).
- The marks (`Placing`, `Venue`, the record's `Notes` and its factories).
- The one predicate, `NoValueOfTheCores`.

The deletion it pays for is in the guards' numbers above. Five calls that decided where code runs became marks, and one
pass decides them. The resolver's own refusal of a plan handle is deleted.

Tests: +512 -20. The two new guards and their plants, and the spike's ported tests.

**Speed** (the stress corpus, 5,798 cases ok in every run, allocated bytes per stage, against main `836bd31e`; the
method of `docs/records/speed-baselines-2026-12-07/RESULTS.md` section 6):

| Stage | Escape analysis off: deterministic, 2 runs each, identical to 0.01 MB | Escape analysis on: 4 alternating runs each, median |
|---|---|---|
| names | 430.22 -> 430.22 MB, **0.00%** | -0.01% |
| typing (G) | 333.98 -> 333.98 MB, **0.00%** | +3.95% (runs 299.8-311.3 against 295.3-316.0: the JIT's escape analysis, bimodal on both) |
| inlining, store resolution and the pass | 4,848.3 -> 4,855.5 MB, **+0.15%** | **+0.96%** (spread under 1.4%) |
| lowering | 1,035.4 -> 1,046.2 MB, **+1.04%** | +5.15% (spread 4-5%) |
| render | 130.84 -> 130.84 MB, 0.00% | -0.13% |
| **sum** | 6,778.8 -> 6,796.8 MB, **+0.27%** | **+1.70%** |

The budgets (typing +0% within noise; inlining with store resolution plus the pass at most +3%; the sum at most +3%) are
met. Typing is byte-identical where the measure is deterministic. Lowering's share is the escape check, one walk of each
statement at lowering's entry.

The first measurement missed the budgets: typing +2.1%, inlining with resolution and the pass +3.67%, the sum +3.67%.
The fixes, before the second:
- **The record (typing):** two components of their own (`outside`, `across`) made every typed call 8 bytes larger. The
  placement now shares one nullable component with what the code wrote (`TypedNativeCall.Notes`: `Written`, or
  `Placed(written, across)`), so a call that carries neither is the size it was on main.
- **The pass (from the allocation profile):**
  - it asked `ExecuteChainAssembly.executionContextArg` of every call, which made a `FunctionId` on each ask; it is now
    made once;
  - the one predicate's derived-routine lookup scanned a fresh `values()` array; it is now a map;
  - the escape check walked every statement twice; it now runs once, at lowering's entry;
  - the walks use indexed loops.

Wall clock and CPU are not reported as a measure. They moved +12% to +17% in every stage, names included, which this build
does not touch: the container's noise (RESULTS.md section 2 found the same).

## Done

On the final code commit, `57e53f83`: one invocation of every target below, 72 targets, 71 pass. The one red target is
`//compatibility/test-runner:guardrails`, red only on the two ruled tests above. The speed numbers above were measured on
`93a06e5c`. The final commit after it changes no allocation: the one predicate asks `routineOf` again, with no
`Optional` chain, and a test gets its stand-in value.

| Check | Result |
|---|---|
| `//spec:corpus_duckdb`, `//spec:corpus_h2` | the eight `update_rcorpus_*` diff tests pass: the rosters are EXACT, every roster file equal to its committed text, so there is no diff to read |
| The edge corpus ledgers (`update_edge_corpus_duckdb_tests`, `_h2_tests`) | pass |
| `//spec:door_parity_corpus_duckdb` and `_h2` | at their pins |
| PCT channel B (`//pct:pct_channel_b`: the five DuckDB suites at the legend-engine door and at lite's, its ledger, the twice guard, the route tests) | pass |
| `//core:core_tests`, `//core:edge_tests`, `//test-runner:runner_tests`, `//compatibility/test-runner:tests` | pass |
| `//core:guardrails`, `//core:census`, `//core:guardrails_edge`, `//test-runner:guardrails` | pass |
| `//compatibility/test-runner:guardrails` | 331 of 333; the two reds are the ruled ones above (measured on the final commit: `CrossTypeRule` 11, pinned 10; `EditionRows` 29, pinned 26; the new chain end `OutsideAStoreQuery#call`) |
| B1b's ported tests: `PureMeaningEngineTest`'s generic-body test, `EngineTestsStyleTest`'s flag tests, `LitesCodeWritesNoEditionAnswerTest`, `EngineToOneOfNothingTest`, `FunctionBodyScopeIdTest` | pass |

**No test's expected answer changed.** The five tests the refusal's move first broke end with main's answers, unedited:
`PlanHandleAtACompatibilityDoorTest`'s two, `BodyRouterParityTest.deferredTextPrograms`,
`DatabaseHalfDe5Test.aLetsMappingErrorRefusesTheBodyAtPlanningUnderEveryJudge` and
`PureMeaningEngineTest.aUsersPlanTextCallIsRefusedByName`. `PlanHandleAtACompatibilityDoorTest` still pins that the
planner's refusal makes the sentence, and it does. `FrameBoundaryTest.theCodeAroundToSqlStringIsPures`, the test the
brief named, passes.

## What the build is

1. **The type-checker writes a function's name, nothing else** (unchanged from the spike).
   - The placing places mark a call they put outside any store query (`compiler.spec.Placing`), and decide nothing: the
     inliner for a query's own code, the store resolver for model and mapping code.
   - A comparison's two types, where they differ, are recorded with the mark: a type fact, never an answer.
2. **THE ONE PASS** (`compiler.spec.edition.EditionPass.settle`, called once from `StoreResolver.resolve`, after store
   resolution, on every road). It makes one kind of decision: which of a placement-dependent function's bodies to keep
   where the call ended up.
   - It reads the function's own facts by its id: `EditionRules.puresOwn` and `puresCrossTypes`, and the database rows
     through `OfTheDatabase`.
   - It reads the statement's database and the program's flags: one record, `EditionPass.Facts`, the planner's.
   - It is never handed the code's edition. Its one ruled call is `StoreResolver -> EditionPass.settle`.
3. **The escape check** (`compiler.spec.typed.Venue.assertPlaced`, at `Lowerer.lower`'s entry): no call reaches lowering
   still marked, so a road that skipped the pass is refused by name.
4. **The one early refusal**: `UserCallInliner`'s `placedAlike`. A computed function value whose code means different
   things inside and outside a store query is refused before store resolution, because the planner cannot place the two
   apart. It is the only placement question asked before the pass.

### Step 2: the refusal of a plan text, after the pass

The planner's refusal of a call whose value the core does not compute (`planner.StepAfterInlining.checked`; register
S427) ran before store resolution. There it refused `toSQLString`'s call before the pass could delete it: outside a store
query the comparison around it is answered false by the types.

It now runs after the resolver, at its two callers: `ProductStatements`, and `BodyPlanner.stagedSide`, every judged side.
The test runner's own copy before resolution (`BodyDriver`) is deleted.

Moving it surprised us, as the brief allowed for. The resolver then met plan texts and plan handles first, and five tests'
answers moved. That was reported, and the orchestrator ruled option (a):
- **One predicate.** `compiler.spec.NoValueOfTheCores` (moved from `StepAfterInlining`, no copy) is read by the
  refusal and by the resolver.
- **The resolver passes such a call through and decides nothing.** It does not descend into the call's arguments in
  four places, each a pass-through:
  - `StoreResolver.resolveNode`;
  - `Substitution.rewrite`;
  - `Anchors.anchored` and `objectSpine` (an opaque call anchors nothing and is no chain);
  - `StoreEscapees`.
- **The resolver's own refusal of a plan handle is deleted** (`StoreResolver.anchoredNode`'s `executionPlan` case). One
  refusal remains where there were two.

### Steps 3 and 4: what the pass replaces

The five deciding calls above became marks.
- `OfTheDatabase.settle`'s walk is folded into the pass, which settles one call at a time.
- `OutsideAStoreQuery.all` and `.node` remain only as `placedAlike`'s means.
- The pass's one edition-keyed call, `EditionRules.crossTypes(Edition.PURE)`, became `EditionRules.puresCrossTypes()`:
  outside a store query a comparison means Pure's, whoever's code it is, as `puresOwn` is Pure's function there.

### Step 5: the guard

`NoEditionAfterTheTypeCheckerTest` (`//core:guardrails`) reads the core's compiled classes. In the packages `resolver`,
`planner`, `lowering` and `exec`, and in the pass (`EditionPass`, `OutsideAStoreQuery`, `OfTheDatabase`), it looks for:
- a field, parameter or return of type `compiler.spec.edition.Edition`;
- a read of one of its constants or members;
- a call of a method or constructor whose signature takes or returns one.

A local is seen through those: a local is only ever filled by a parameter, a field, a constant or a call. The guard is
pinned at 0. Its bites are a planted holder (`planner.PlantedEditionReader`, already the ledger's plant) and a planted
call that hands a null (`resolver.PlantedEditionCall`).

### The mark has no default (the orchestrator's item 3, option (ii))

After the type-checker a call's mark could be dropped by a rebuild through a constructor that defaults it. The pass would
then keep the call's body for inside a store query: a silent wrong answer (invariant 4). With the mark binary, inside
being the absence of a mark, a dropped mark cannot be told apart at the pass. So the orchestrator ruled for no default at
construction, proven by a guard.
- **The guard.** `NoDefaultPlacementTest` (`//core:guardrails`) reads the compiled classes of `resolver`, `planner`, the
  inliner and the pass:
  - a `TypedNativeCall` is made only through a method that names its placement: `mintedInside`, `placedAs(from)`,
    `placedOutside`, or a rewrite that keeps it (`with`, `calling`, `withChildren`). No constructor of it is called
    there at all, since its one component of notes would be dropped by a constructor handed `c.written()`;
  - a `TypedSlice` is made through its canonical constructor, which states the placement, or `mintedInside`.
  - It is pinned at 0, with one bite (`resolver.PlantedDefaultPlacement`).
- **Converted:** 79 constructions, mechanically, one line each (`new X(` became `X.mintedInside(`).
- **Rebuilds of an existing call or slice, which carry the mark alone** (`placedAs(from)` carries `outside`, and the
  recorded types only where it is the same function over as many operands; never `written`, so no scope id moves):

  | File | Sites |
  |---|---|
  | `ChainNormalizer` | 2 |
  | `GraphEmission` | 1 |
  | `SubQueryLift` | 1 |
  | `Substitution` (`:597`, the equality a `tdsContains` stands for; `:805`) | 2 |
  | `TemporalFrame.normalizeContextDate` | 1 |
  | `DriverPkAppend` | 1 |
  | slices carrying `sl.outside()`: `FlattenOps` 1, `SyntheticHeads` 2, `StoreResolver` 1, `Pipelines` 1 | 5 |

  `Pipelines:871` was found by the guard. My conversion missed it (a name split across two lines), and it was dropping
  the mark.
- **Minted inside where it is not obvious from the line:**
  - `CorrelatedSubselects:1179`, an aggregate's function over a navigation, the reducer of the correlated subselect it
    builds: inside the subquery by construction;
  - `Substitution:1111` and `:2876`, the equality a membership stands for, inside the EXISTS each builds: inside by
    construction;
  - `UserCallInliner:857`, a native call made from a user call (an implementation's intrinsic or form): a user call
    carries no mark, and the inliner reduces before the placing places mark.

  Every other minted call is of a fixed lite or platform function (`and`, `not`, lite's equality, `isNotEmpty`, `toOne`,
  `exists`, `instanceOf`, `plus`, `in`, `concatenate`), whose meaning does not depend on where it runs.
- **Not built:** option (i), INSIDE marked on every road with the pass refusing an unplaced call.

### Also found and fixed

- A slice's record text printed its mark, and a function body's scope id hashes that text (`FunctionBodyRows.scopeId`).
  It is excluded now, as `TypedNativeCall`'s is.

## For the audit

- **The pass's facts by function id.** `EditionRules.puresCrossTypes()` reads legend-pure's installed rows. It is the
  meaning outside a store query, as `puresOwn` is, and takes no edition. The guard holds the pass to that.
- **Placement-dependent functions in the edge's rows.** The pass reads them for every call, and lite's code has none.
  `LitesCodeWritesNoEditionAnswerTest` passes.
- **What the run-time check does not cover.** The mark is still binary, so a mark dropped by code OUTSIDE the guarded
  packages (the type-checker's own rewrites run before placing, so they cannot drop one) would not be seen at run time.
  The guard covers every package between the placing places and the pass.
