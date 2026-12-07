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

## The audit's fixes (2026-12-07, a second session)

The independent audit at `d00e9322` (`docs/records/audits/PLACEMENT-PASS-build-audit-d00e9322.md` on
`claude/c07-wip-z7trsb`) found one blocker and five should-fixes; verdict "land after fixes". Each finding below, what
was done and its test. A test is RED on `d00e9322`'s code and GREEN after, where one could be written; where the
audit's own scenario does not reach the defect in lite, the test asks the defect where it happens, and that is said.

### The numbers

- **Scoreboard** (`OneSeamScoreboardTest`): ruled **163 -> 162, deleted 1, reclassified 0** (main 166: deleted 4 in
  all); raw 316 -> 312, method level 313 -> 309, layer 253 -> 249, counted 23; flags 4 -> 4.
- **`OneSeamLedgerTest`**: `EditionRows` **29 measured on the build -> 25** (main's pin 26, pinned DOWN 26 -> 25);
  `CrossTypeRule` **11 -> 10** (= main's pin).
- **`CrossTypeRule` calls**: raw 40 -> 39, method level and ruled 37 -> 36, layer 40 -> 39. **`EditionRows` calls**:
  146 -> 143.
- **Chain ends**: no new one. The build's `OutsideAStoreQuery#call` is private; the pass decides through
  `OutsideAStoreQuery#node`, main's own row, restored.
- **Edition-reads ledger** (2.5): the build's move was 6 -> 2 placement rows. Read again against main: deleted 5
  (the five deciding calls), added 1 (`StoreResolver -> EditionPass.settle`), and the build's `EditionPass` carrier
  counted besides. These fixes add no read and delete none: they **reclassify 8 rows (9 calls)** that the edition
  package's exemption hid, the pass's own reads, now counted as the ruled place.
- **Every pin moved, down only**: `EditionRows` 26 -> 25 (ledger), 146 -> 143 (scoreboard); `CrossTypeRule` 40 -> 39 /
  37 -> 36; scoreboard totals as above; `StepAfterInlining.java` out of the planner's closed register (the class deleted).
- **Main code**: against main `836bd31e` +843 -381 (the build alone was +631 -196); these fixes against `d00e9322`
  +386 -359, **net +27** (the refusal moved whole from `planner.StepAfterInlining`, deleted, into
  `compiler.spec.NoValueOfTheCores`; the pass's second reading of the execute flags deleted; the duplicated cross-type and
  slice decisions deleted).

### BLOCKER 1: a membership's EXISTS lost the membership's mark

- **Done.** The equality a membership stands for inside the EXISTS it becomes carries the membership's mark
  (`Substitution` in-subquery and `rewriteMembershipExists`: `placedAs(membership)`), and so does the `isNotEmpty` that
  wraps it. Every other call made from a code call now carries it too: `CorrelatedSubselects`' reducer,
  `TemporalFrame`'s adjust swap, `ChainNormalizer`'s `last` -> `first`, `StoreResolver.classExtentCount`'s size, and
  the wrappers that stand for a code call (`tdsContains`' two `isNotEmpty`s, the empty-leaf rewrite's `and` and
  `isNotEmpty`, the exists fold).
- **Test.** `PureMeaningEngineTest.aMembershipPlacedOutsideAStoreQuery_itsExistsEqualityIsPlacedWithIt`: a membership
  over a to-many navigation, placed outside as the resolver's placing marks mapping code, planned at legend-engine's
  door. RED on `d00e9322` (`"t1".ID = CAST(1.0 AS DOUBLE PRECISION)` in the EXISTS), GREEN after (no comparison with
  1.0: legend-pure's answer across types).
- **The audit's end-to-end scenario does not reach the rewrite in lite.** Run on `d00e9322`: a model-to-model
  property `$src.firms.id->contains(1.0)` over an association is not bound ("not mapped"); over a class-mapped
  navigation, a graph fetch takes the scalar-subquery route and answers `false` on both builds (the pass decides it); a
  projection stops at the resolver's undemanded-navigation wall on both. No answer moved.

### SHOULD-FIX 2: kept lets skipped the pass

- **Done.** The lets kept for later reads go through the one pass with the statements (`StoreResolver.resolve`: the
  kept lets prepended as lets, decided, written back to the map the planner seeds from; still one call of
  `EditionPass.settle`). `SeedableLets` checks placement (`Venue.assertPlaced`) before its probe, so a placement bug is
  thrown, never swallowed as "not seedable"; the probe's catch is unchanged and covers lowering alone.
- **Test.** `PureMeaningEngineTest.aValueLetAGraphFetchReads_isDecidedAndSeeded` (the audit's scenario): RED on
  `d00e9322` (`UnfoldableRef: <whole variable>`, the unseeded-let wall), GREEN after (`legalName: "ab"`).

### SHOULD-FIX 3: placedAlike walked into placed code

- **Done.** `OutsideAStoreQuery.all` (now private, `placedAlike`'s means) leaves a call or slice already placed outside
  as it is, its code included.
- **Test.** `PureMeaningEngineTest.aComputedFunctionValueHoldingAnEarlierLetsPlacedCode_isPlacedAlike`, asked of
  `placedAlike` itself: RED on `d00e9322`, GREEN after. The audit's scenario (`->at(0)` of a written list) is folded to
  the lambda, code alone, and is admitted on both builds; a computed function value that reaches `placedAlike`
  (`->reverse()->at(0)`) is now admitted and then stops at the lowering's `TypedEval` wall, as it would on main (lite
  lowers no evaluation of a computed function value).

### SHOULD-FIX 4: the one refusal on every road; invariant 7

- **Done.** The refusal walk moved from `planner.StepAfterInlining` (deleted) to `compiler.spec.NoValueOfTheCores`
  (`refused`, with the one predicate and the plan-execute predicate `executedPlan`/`executedBuild`, which
  `FramePlanner` now reads). It runs at the end of every top-level `StoreResolver.resolve`, after the pass: every road
  that resolves (the product's statements, the judged sides, `PlanAllocations.activityLite`, `Compiler.lowerResolved`).
  Its two callers in the planner are deleted. `ChainNormalizer.normalize`, `runtimeIfsAsUnions`, `SubQueryLift.lift`
  and the pass check the predicate first and do not descend. So no `TypedGetAll` or `TypedUserCall` inside such a call
  survives phase H on any road: the call is refused before the statement leaves resolution.
- **Nested resolutions** (`ClassSources`' `~func` pipeline, `SubQueryLift`'s three) call `resolveNested`, which runs
  neither the pass nor the refusal: what they resolve is spliced into the outer statement, which the pass and the
  refusal walk whole, once (the NIT's "is it needed": no).
- **`BodyPlanner:320`** deleted: every body `prepare` sees is resolved, and resolution refuses such a root.
  **`FramePlanner:136`** stays, live: an execute whose plan is no build the refusal can read (a parameter, say) is
  refused where its chain is planned.
- **Tests.** `PlanHandleAtACompatibilityDoorTest` (the thrower is now `NoValueOfTheCores`; every sentence unchanged),
  `PureMeaningEngineTest.aUsersPlanTextCallIsRefusedByName_asLegendEngineRefusesIt`, `FrameBoundaryTest`.

### SHOULD-FIX 5: the duplication deleted, no pin up

- One `inBody` call and one `puresCrossTypes()` read in `acrossTypesAsPure`; `puresCrossTypes` reads through
  `crossTypes(Edition.PURE)`, the existing reader; the pass decides calls and slices through `OutsideAStoreQuery.node`.
  Numbers above.

### SHOULD-FIX 6: the guards say what is true

- **Marks kept.** A decided call or slice keeps its mark, marked decided (`TypedNativeCall.Placed.decided`,
  `TypedSlice.Placed.SETTLED`); `meaning()` keeps it; the escape check refuses only an undecided mark; a later pass
  never decides a decided call again.
- **`NoDefaultPlacementTest`**: no slice constructor at all in the guarded classes (`TypedSlice.rebuilt` carries the
  slice's mark); `mintedInside` only at the 43 listed sites, each with its reason in `MINTED_INSIDE`, a mint carried by
  `placedAs` in its method not listed; every rebuild keeps the mark (`everyRebuildKeepsTheMark`). Bites: a guessed
  canonical slice and an unlisted mint from a call (the blocker's shape), `PlantedDefaultPlacement`.
- **`NoEditionAfterTheTypeCheckerTest`** sees a read one call away (`theGuardBitesAReadOneCallAway`). It finds one:
  `OutsideAStoreQuery -> EditionRules.puresCrossTypes`, which reads `Edition.PURE` (Pure's cross-type rule outside a
  store query; on main since before the build as `EditionRules.crossTypes(Edition.PURE)`, renamed by it). **The
  orchestrator's ruling (a), 2026-12-07:** the guard reads its one exception from a list (`RULED`), which stays EMPTY
  until the user rules; until then the guard is RED on that row alone, by design. Not pinned up.
- **The function-keyed alternative, estimated (nothing built).** The type-checker, where it writes legend-engine's
  in-place comparison, would write a function whose meaning outside a store query is fixed: legend-engine's row's
  `outsideFunctions` would map each in-place comparison to a comparison function whose answer across types is
  legend-pure's, held as a fact of that function in the core (the answer kinds: an equality false where a side is never
  empty, a membership false, an index -1, an ordering by its numbers; today `edge.PureCrossTypes.answer`, about 45
  lines, would move to the core and the edge's rule read it, so it is written once). The pass then reads the function
  alone, through `puresOwn`. Touched: `builtin.Comparisons` (the outside functions, one per kind, and their signatures
  in the catalogue), `edge.EngineEditionRows` (`outsideFunctions` rows), `edge.PureCrossTypes` (delegates),
  `OutsideAStoreQuery` (`inPlaceAsWritten` and the cross-type branch deleted), `EditionRules.puresCrossTypes` (deleted),
  one new core class for the answer. Roughly +100 -75 lines. Pins: `EditionRows` 25 -> 24, `CrossTypeRule` 10 -> 9 (raw
  39 -> 38), this guard 1 -> 0, the edition-reads ledger's pass rows 8 -> 6; the catalogue's function counts up by the
  new functions (a signature census, not a seam). Its risk: the generic body (`t::same(a: Any, b: Any)`), typed against
  `Any`, must still reach the answer by the types at the call, which the pass reads off the operands as it does now.
- **`EditionReadsLedgerTest`** counts the pass's own reads (`THE_PASS`): 8 rows, reclassified.

### NITs

- **Flags read once.** The pass no longer reads an execute's context argument or the lets it runs: the chain's
  assembly folds the context's flags into the execute's frame (`ExecutionContext.withExecutionContext`), and the pass
  reads the frame. `EngineTestsStyleTest`'s flag tests pass. `ExecutionContext.contextFeatures` deleted.
- **Nested resolves**: see SHOULD-FIX 4.
- **`OrderedAsserts.refuse` before S427**: kept as the build has it. Main's order needs a refusal before store
  resolution, which ruling (a) deleted (one refusal, after the pass). A body holding both an unordered assert and a plan
  text now gets the order rule's sentence; both are refusals by name.
- **Marks outside equality**: checked. `aggReads` is an `IdentityHashMap` (no merge by content);
  `StackBuilder`'s `seen` sets hold route conditions from mapping joins, minted inside, never marked. No merge of an
  inside and an outside call; nothing changed.
- **Stale texts**: `EngineTestsStyleTest`'s DisplayName, `Venue`'s javadoc, `ExecutionContext`'s orphaned javadoc,
  `OutsideAStoreQuery`'s class javadoc.
- **The build's answer-asserting tests on main** (d00e9322's versions of the test files laid over main's sources):
  `PureMeaningEngineTest`, 33 of 33 pass on main (the build moved no answer there). `EngineTestsStyleTest`, 6 of 8:
  `aFlagOnAnExecutesContextChangesItsQuerysCalls` and `anUnconsumedFlagOnAnExecutesContextIsRefusedByName` fail on
  main -- the behaviour the build adds (a flag on an execute's context reaching its query; an unconsumed flag refused by
  name), not a moved answer. `LitesCodeWritesNoEditionAnswerTest` reads the build's marks (`outside()`) and does not
  compile on main; it is a guard on the build's own structure.
- **CI's per-push run on `d00e9322`** (the orchestrator, 2026-12-07: 615 targets, 611 pass): the parser corpus read
  `LitesCodeWritesNoEditionAnswerTest`'s model as four snippets, each refused (a new class, GRAMMAR-REFUSAL-nullmsg=4):
  written as one text block, as B1a did for `EngineToOneOfNothingTest`, and `PureMeaningEngineTest`'s new model too;
  the class is gone and `own_corpus.matched` rose 3457 -> 3460 (a floor rising, the user's standing word). And
  `//core:compile_latency` had taken `:edge` into its deps, so the product's test closure reached the edge
  (`edge_separation_closure_test`, A5): back to main's deps; the speed measure adds the edge locally, uncommitted.

### Allocation (the stress corpus, escape analysis off, two runs each, 5,798 cases ok in every run)

| Stage | main (MB) | d00e9322 | head |
|---|---|---|---|
| names | 428.5 | +0.00% | +0.00% |
| typing | 338.9 | +0.00% | +0.00% |
| inline, resolve, pass, lowering | 5924.1 | +0.30% | +0.14% (-0.15% against the build) |
| render | 125.7 | +0.00% | +0.00% |
| sum | 6817.2 | +0.26% | +0.12% (-0.13% against the build) |

Budgets: typing 0%, the sum under 2%: met. Measured by a probe kept out of the commit; the tools were built at each
commit with `:edge` added locally.

### The final round (2731ea4c54, then f8af170418)

`//gates:lanes`, `//spec:door_parity_corpus_duckdb`, `//spec:door_parity_corpus_h2`: 686 targets, 663 pass. The reds:
- 21 Postgres-backed targets (PCT's five Postgres suites, the warehouse's two live targets, `//core:is_numeric_probe_test`,
  `//datacube:verify_app_test`, the core's and compatibility's Postgres parity tests): the container runs as root. Rerun
  through `tools/postgres/as_unprivileged.sh`: 21 of 21 pass.
- `//parser-equivalence:update_ratchets_test`: the 3457 -> 3460 line was written in the file but not in
  `PeRatchets.HISTORY`, which the regeneration writes it from; added (f8af170418), the test passes.
- `//core:guardrails`: `NoEditionAfterTheTypeCheckerTest`'s main test, on the one row ruling (a) leaves to the user
  (`OutsideAStoreQuery` calls `EditionRules.puresCrossTypes`, which reads `Edition.PURE`). Red by design until the user
  rules; every other guard is green.

Both relational corpora and their rosters exact; door parity on DuckDB, H2 and PCT green.

## Option (b): the function-keyed cross-type answer (2026-12-07, the orchestrator's ruling under decision 11)

Ruling (a) is dropped: it would have been a ruled exception to invariant 2.1. The cross-type answer outside a store query
is a fact of the door's comparison function, read by the pass by the function's id, and no edition is named.
- `compiler.spec.edition.CrossTypesAsPure` (new, core): legend-pure's answer for a comparison across types, `inQuery` and
  `inBody`, moved whole from the edge's `PureCrossTypes`, which now delegates to it (its `inQuery`, `inBody` and
  `atTheCall`).
- `OutsideAStoreQuery.acrossTypesAsPure` asks `CrossTypesAsPure.inBody` for a door's comparison, `Comparisons.lites(id) !=
  id`, a fact of the id.
- `EditionRules.puresCrossTypes` is deleted. `NoEditionAfterTheTypeCheckerTest` is green with `RULED` empty. Its
  one-call-away bite now calls a planted read, `compiler.spec.edition.PlantedEditionRead`, a test class.
- `Comparisons` and `EngineEditionRows.outsideFunctions` were in the estimate and needed no change: the pass already keys
  on the comparison families.
- The risk test: `UpstreamTiesTest.aFunctionWrittenForAnyAnswersByTheCallsTypesAtEachCompatibilityDoor` (`u::alike(a:
  Any, b: Any)`, `u::holds`) at legend-pure's door and legend-engine's. `PureMeaningEngineTest`'s `t::same` test
  already held it at legend-engine's door. legend-engine's PCT door is not in the new test: it writes the program into
  a store query, where the comparison is the database's (`1 == 1.0` true there).
- Main code: +109/-87 (the estimate was +100/-75).

Pins, all down:

| Pin | From | To |
|---|---|---|
| OneSeamLedger CrossTypeRule | 10 | 9 |
| Scoreboard CrossTypeRule | c(39,36,36,0,39) | c(36,13,13,0,36) |
| Scoreboard EditionRows | 143 | 140 |
| Scoreboard ruled total | 162 | 139 |
| Scoreboard raw total | 312 | 306 |
| Scoreboard method total | 309 | 283 |
| Scoreboard layer total | 249 | 243 |
| Flag door rows | 47 | 46 |
| Flag doors of kind DATA | 31 | 30 |
| EditionReadsLedger, the pass's rows | 8 | 6 |

- The chain end `OutsideAStoreQuery#node` is gone.
- In the scoreboard, deleted 1 and reclassified 22. The deletion is the pass's call into the rule. The other 22: the
  rule's body moved from the edge to the core, so the chains through `PureCrossTypes`' private methods no longer end at
  a method the edge implements. No decision was deleted with them.
- The DATA-kind count fell with its row's deletion; no label moved. The guard reserves a label's count for the user's
  word, so it is flagged.
- `OneSeamLedgerTest`'s EditionRows measures 25, unchanged. The estimate's 25 -> 24 did not happen; the scoreboard's
  EditionRows calls fell 143 -> 140 instead.

## Option 2: lite's own never-equal rule outside a store query (2026-12-07, the user's "Okay", relayed)

Option (b), which moved legend-pure's rule into the core, is undone: it relocated the rule rather than deleting it.
`PureCrossTypes` is back in the edge as on 33f09af4; `EditionRules.puresCrossTypes` stays deleted.

For a door's comparison placed outside any store query, `OutsideAStoreQuery.asLitesComparison` does two things:
- **Never equal:** where lite's rule says the two types can never be equal, the comparison answers "never equal",
  both sides still evaluated (`TypedRunTimeComparison.answeredNeverEqual`). That is the case when
  `EqualityClasses.neverEqual` holds; and for `eq`, `in`, `contains` and `indexOf`, also when the two sides are an
  Integer and a Decimal (`compiler.spec.typed.ExactTypes.ofTwoExactTypes`).
- **Otherwise:** an in-place function becomes its `...AsWritten` twin (P6), and every other function keeps its callee.

No edition is read, and no hook is called.

`ExactTypes` is lite's own `eq` question, one statement:
- It moved from `lowering.EqSame` and `EqForm`.
- lite's `eq`, the test runner's `assertEq` and the pass all ask it.
- It is counted with the clean equality classes.
- A written list of Decimal literals now reads as written under the literal rule.

### The engine runner's answers (legend-engine 4.145.0, PlanGenerator then PlanExecutor, outside any store query)

Reproduce:
1. Copy `engine-probe/EqualityProbe.java.txt` to `tools/engine-runner/src/main/java/planoracle/EqualityProbe.java`.
2. Add `("equality_probe", "EqualityProbe")` to the plan oracle's binaries in `tools/engine-runner/BUILD.bazel`.
3. Run `bazel run //tools/engine-runner:equality_probe -- <engine-probe/probe-model.pure.txt> '<lambda>'...`.

None of this is committed as code. The log is `engine-probe/probe-2026-12-07.log`. Each lambda planned as a
`PureExpressionPlatformExecutionNode`, so legend-engine's own Java ran it:

| Lambda | legend-engine | lite (this build, legend-engine's door) |
|---|---|---|
| `1 == 1D` | `constant=true` | true |
| `1->in([1D, 2D])` | `constant=false` | false |
| `[1D, 2D]->contains(1)` | `constant=false` | false |
| `[1D, 2D]->indexOf(1)` | `constant=-1` | -1 |
| `eq(1, 1D)` | `constant=true` | false (S460, ruled legend-pure's) |
| `1 == 1.0` | `constant=true` | false (S462, ruled) |

legend-engine's own Java answers `==` by value, but `in`, `contains` and `indexOf` by type. Lite matches it on all
four, against a written Decimal and a computed one alike since landing train 1's audit (B1, 2026-12-07): until then the
placement pass asked `eq`'s question with lite's literal rule, so a literal `1` against a COMPUTED Decimal
(`[1D, 2D]->filter(x|$x > 0D)->contains(1)`, `1->in(...)`, `indexOf(1)`, `eq(1, ...)`) matched by value (true, true, 0,
true) where main answered false, false, -1, false; the held types are asked now, with no literal exception
(`ExactTypes.ofTwoExactTypesHeld`), and main's answers are back (`UpstreamTiesTest`, `PureMeaningEngineTest`).

### legend-pure's answer, read from the pinned sources (5.99.0)

Read in `$(bazel info output_base)/external/+http_archive+legend_pure_src`.

**The definitions:**
- `==` is native: `legend-pure-m3-core/.../platform/pure/grammar/functions/boolean/equality/equal.pure:18-29`.
- `contains` is defined by `==`:
  `legend-pure-m3-core/.../platform/pure/essential/collection/boolean/contains.pure:42-45`,
  `$collection->exists(x | $value == $x)`.
- `in` is legend-engine's `core_functions_standard/collection/in.pure:18-26`, also `exists(x | $value == $x)`.
- `indexOf` is native: `legend-pure-m3-core/.../essential/collection/index/indexOf.pure:38`.

**Interpreted legend-pure:**
- `==` goes through `Equal.java:45` to `EqualityUtilities.equal`. Two primitives compare through
  `EqualityUtilities.eq`, lines 67-71, which require one primitive type name before comparing values. Integer and
  Decimal differ, so it is false.
- `indexOf` (`natives/essentials/collection/index/IndexOf.java:55`) uses the same `EqualityUtilities.equal`, so it is
  -1.
- `in` and `contains`, defined by `==`, are false.

**Compiled legend-pure:**
- `CompiledSupport.equal`, at `CompiledSupport.java:1086-1088`, sends two Numbers to `eq(Number, Number)`
  (lines 994-1011).
- That method ends `left.equals(right) || left.toString().equals(right.toString())`, so `Long 1` against
  `BigDecimal 1` is `"1".equals("1")`, which is true.
- So compiled legend-pure answers `1 == 1D` true, and `in` and `contains`, defined by `==`, follow it.
- Its `indexOf` (`CoreGen.indexOf`) was not read.

**The two runtimes disagree on `==`.** The register's "legend-pure answers not equal" is the interpreted runtime's
answer.

### No register row: the user's ruling (2026-12-07)

The user, 2026-12-07 ~12:50Z: "Legend-pure we should only care about compiled". The register row proposed here for
`==` alone (an Integer and a Decimal of one value, outside any store query, at legend-engine's door) is therefore not
written, and no S-number is taken for it in `docs/SEMANTICS_REGISTER.md` or `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`.
Compiled legend-pure (`CompiledSupport.eq(Number, Number)`, lines 994-1011), legend-engine 4.145.0 (asked through the
engine runner, `1 == 1D` `constant=true`) and lite all answer `1 == 1D` true outside a store query, so there is no
difference to record. Interpreted legend-pure's false (`EqualityUtilities.eq`, lines 67-71, above) is not the measure.
(Recorded at landing train 1's merge of this build.)

### Moved answers against 33f09af4, by door (the focused suites)

**legend-engine's door:**
- `1 == 1D` is now true; it was false.
- `FrameBoundaryTest.theCodeAroundToSqlStringIsPures`: `toSQLString(...)->size() == 1.0` now evaluates its side and
  meets the plan-text refusal, by name. It was a passing assert.
- A side that raises is evaluated and raises, where it was a constant false.

**legend-pure's door:** nothing moves (corrected by landing train 1's audit, B2, 2026-12-07: it was not so as built --
two pairs or lists whose types differ only inside them, `pair(1, 'a') == pair(1.0, 'a')`, were answered false at
legend-pure's door and legend-engine's, where main left them to the database's `=`, true on DuckDB; the pass leaves
them to the database again. And an equality of two types neither of whose sides always holds a value, computed
(`[1, 2]->filter(x|$x * 2 > 3)->first() == [2.0]->filter(x|$x * 2.0 > 3.0)->first()`, a String against a number
likewise), was answered "never equal", false, at legend-engine's door and in a body at legend-pure's door, where main
left it to the database's null-safe `=`, true; it is the database's again (the audit of 33d72e4f: the first test of it
compared `[1]->first() == [1.0]->first()`, which the inliner's unroll makes `1 == 1.0` before the pass, so it tested
nothing). So nothing moves, measured on main first (`UpstreamTiesTest.containersAndSidesThatMayBeEmptyOutsideAStore_areTheDatabases`).
