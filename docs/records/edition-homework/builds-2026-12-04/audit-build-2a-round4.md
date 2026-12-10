# Audit of build 2A, round 4: `33a8e326` against `87b198c8` (one preparation in the planner)

Read-only. Branch `origin/claude/build-2a-road-f4703r` at `33a8e326`. Whole change: `git diff 87b198c8 33a8e326 -- . ':!docs'`
(29 files, +911 -264). Round commits `0df82e53`..`d2567057`, then `bf7381cd`, `33a8e326` after the merge at `533ed14f`.
I wrote sections 1 to 7 before reading the branch's records. Section 8 checks them. No Bazel was run, so every claim
below comes from reading the code.

**Verdict on the mechanism: NOT "one preparation, no road kept".** There is now one inliner set-up and one call of
the S427 check. But two of the four convergences are one rule only in the text:
- **C1, the lets.** A side resolves in the body's shared accumulator; a statement resolves in its own environment.
- **C2, the second inlining.** On the database judge it is counted per side, but the statement is the fused batch.
  On the host judge it can never fire, because the frames there are never planned.

So road behaviour remains, now carried by the environment and by the frame data rather than by a parameter.

---

## 1. Is it one now? (Q1)

**`StepAfterInlining.checked`** has one main-code caller: `BodyPlanner.inlined` (BodyPlanner.java:262).

**Callers of `BodyPlanner.inlined`** (BodyPlanner.java:231):
- `ProductStatements.prepared` (:149). This is the statement road: product statements, test-body statements, and
  frame statements with `frame=true`.
- `BodyPlanner.side` (:403). It serves:
  - `BodyDriver.helperAssertRoot` (:280), `planHostSide` (:731) and `planBare` (:776);
  - `BodyPlanner.sideBody` (:201), which is called by `BodyPlanner.bare` (:619). That is the frame's CTE planning
    (`FramePlanner.bareLowering`).
- `BodyPlanner.resolvedQuery` (:377). It serves `PlanAllocations.activityLite` (:151) and `Compiler.lowerResolved`
  (Compiler.java:955).

**Places in main code that still inline, settle flags, work out the lets read, or refuse by themselves:**

| Site | Copy or different operation |
|---|---|
| `PlanAllocations.activityLite`, `Compiler.lowerResolved` | **Now through the one preparation** (C4). The third audit's M2 is closed for these two. |
| `ExecuteChainAssembly.chain` (:536-540): `ofTestBody(...).inlineFrameQuery(letPrefix + lambda)`, then `queryLetsSink.putAll(inliner.queryLets())` | A different operation: the frame chain. **Its let rule is keep-all.** On the judges' road the sink IS the body's shared `PlanEnv.queryLets` (BodyDriver.buildFrame:393, then `FramePlanner.chain(..., env0.plan())`, then FramePlanner:206). Every prefix let therefore enters the environment every later side resolves in. On the statement road the Recorder's `inlineExecute` (ProgramFrames, `FramePlanner.chain(..., env, ...)`) also puts every prefix let into the statement's own environment. See section 3, C1. |
| The inliners in `INLINER_SITES` / `SYSTEM_INLINER_SITES`: runtime arguments, renames, unrolls, `PlanMaker.runtimeOf`, resolver beta-reductions; compat's `SqlTextAtTheDoor` :770/:945, `SqlTextVerdicts` :211, `UpstreamPrints` :189/:227 | Different operations (analysis or data). They plan nothing themselves. |
| S427 thrown by itself: `BodyPlanner.prepare`'s root check (:507-508); `FramePlanner.chain` (:143-144); `Seeds` (:154); `NoUpstreamPlans` (:31, :37) | Other throws of the same refusal, all pre-existing. They are not reached through `checked`, and the guard does not cover them. |
| Flags: `BodyPlanner.settled` (:111), called by `ProductStatements`:139, `side` and `resolvedQuery` | **One form.** The resolver reads `featuresOf(env, [])` (:77). `lowererFor` re-reads `featuresOf(env, body)` (:183), which can only refuse. |
| The lets read: `inlined`'s filter (:247-260) | One filter. But the environment it filters into differs by road (section 3, C1). `ProductStatements.seeded` (lowering) filters again with `FreeVars.ofBody`, without trees (pre-existing). |

## 2. No road kept behind a setting? (Q2)

**`inlined(statements, mark, testBody, frameAnswered, frames, framesLets, specs, env)`:**

| Parameter | Statement (ProductStatements:149) | Side (:403) | Query (resolvedQuery :377) | Encodes the road? |
|---|---|---|---|---|
| `mark` | the program index, or null | null | null | Input. |
| `testBody` | `!frame && frames.ofATestBody()` | `true` | `false` | A program-shape fact, unchanged from round 3. **NOTE:** a frame's own query is `false` on the statement road (`frame=true`) but `true` when its CTE is planned through `bare`, `sideBody` and `side`. Same thing, two values; pre-existing. |
| `frameAnswered` | the caller's (`PlanMaker:675`, `last && kinds.answersAsATest()`) | `false` | `false` | **Yes:** a test-program versus product flag, unchanged and named in `inlined`'s javadoc. Left for the next piece, as told. |
| `frames` | the `Recorder` | the judges' `SpliceHook` | null | **See below.** |
| `framesLets` | `frames.consumedLets()` | `Map.of()` | `Map.of()` | Looks like input, but it hides the road. On the judges' road the frames' consumed lets are not handed here: they are already in the side's environment, unfiltered (section 3, C1). |
| `specs`, `env` | input | the body's SHARED env | fresh env (lineage), or the caller's (activity) | **The env's ownership differs by road** (section 3, C1). |

**The other entry points' parameters:**
- `side(value, letPrefix, specs, env, frames)`: every caller passes input, and `env` is always `env.plan()`, the
  body's shared environment.
- `settled(env, statements)`: input.
- `resolvedQuery(statements, mappingFqn, specs, env)`: input. Its public overload adds `style`, and `Compiler` passes
  `PlanStyle.PRODUCT`. That is constant on every door, including the lineage of a legend-engine door's query; it is
  pre-existing.

**`Frames#readingAsCte`, implementation by implementation:**
- **Recorder** (ProgramFrames:283). Answers per frame: `Frame.readsAsCte()`, which is `cte.plan != null &&
  (relationRooted || extentRows != null)`.
- **Judges' `SpliceHook`** (BodyDriver:522). Answers per frame with the same predicate plus `env.verdictBatch() != null`.
- **`Pasted`** (BodyPlanner:335). Forwards.
- **The two splice views** (ResultEnvelopeSplice:197, :649). Throw `IllegalStateException`. Types make them
  unreachable: `inlined` is handed only a Recorder, a `SpliceHook` or null.

None is a constant method. **But the frame data differs by road:**
- **Host judge:** frames are never planned. `BodyDriver.buildFrame`:407 plans a CTE only when `eager &&
  env.verdictBatch() != null`, and `HostAsserts` never sets a batch. `readingAsCte` therefore answers null for every
  frame. "A side is inlined once" is still true on the host road. It now comes from data rather than from round 3's
  constant `inlineAgain` false. That is the "ifs moved to data" the owner ruled out.
- **Database judge:** answers per frame.
- **Program road:** answers per frame.

## 3. What each change can move (Q3), by reading

### C1: a side keeps only the lets it reads

- **Lost errors: none.** The lowering's seeds were already filtered by read (`ProductStatements.seeded`, :340). The
  resolver's `letBindings` (BodyPlanner:80) and `RootComparison.over` only look up names the body reads. No let that
  would raise stops being evaluated.
- **Answers that move:** anything that reads a let by name outside `FreeVars.ofBodyReadingTrees`. The one known case is
  a JSON URL's `${name}` (`JsonSourceFrame.substituteUrlParams`, reading the resolver's `letBindings` only, :178).
  - Shape: `{| let n = 'b'; assertEquals(1, m::P.all()->from(m::MM, ^Runtime(... url='...${n}...'))->filter(p|$p.name ==
    'b')->size()); }`.
  - On the base the side substituted `b`. On the head `n` is consumed, not read, and not put, so `${n}` stays and the
    side counts 0.
  - **This contradicts round 4's own C0 pin**, `BodyRouterParityTest#aSidesUrlTemplateIsWrittenFromTheBodysLetAsOnTheBase`
    (added at `0df82e53`, before C1 at `c9253ded`, never edited). Its first half expects 1. By reading, it fails on the
    head. If it passes, something binds `n` that I could not find. Either way the head's run of this test must be
    shown.
- **NOT one behaviour.**
  - A statement resolves in its own environment. `ProductStatements.env` calls `PlanEnv.of`, which builds a new
    `LinkedHashMap`; frames' lets arrive filtered.
  - A side resolves in `env.plan()`, the body's shared accumulator. `PlanEnv`'s javadoc says "shared by every
    environment derived from the body's", and `withFeatures` shares the map. That accumulator already holds:
    - (a) the lets every earlier side read;
    - (b) every prefix let that any frame built earlier in the body consumed. This is keep-all, through
      `ExecuteChainAssembly.chain`'s `putAll`, reached from `DatabaseAsserts:140` and `HostAsserts:151`
      (`plannedFrame` on the body env);
    - (c) every prefix let consumed by an inline execute in the side itself (the judges' `inlineExecute`, then
      `buildFrame`, the same map), which bypasses `inlined`'s filter.
  - So the URL side above substitutes if any `let r = execute(...)` precedes it in the body, and does not otherwise.
    (Build 2's old record says the same: "its let is the frame's".) A side's lets depend on what was planned before it.

### C2: the second inlining

- **Program road: step for step identical to the base.**
  - `Pasted` records `v.chain()`; the Recorder returns `f.chain()`, so the identity is the same.
  - The count is the same; `readsAsCte` is checked after; `forgetOwn` is kept.
  - `ownStamp` carries over, as the base copied it.
  - `definitions` is empty after the first inlining, because `asCte` is empty.
- **Host judge: unchanged.** No frame is planned, so there is never a second inlining.
- **Database judge: MOVES.**
  - On the base, a planned frame was read by reference wherever a side read it: `frame_r` was defined once per body
    on the `VerdictBatch` (`defineFrame`, VerdictBatch:262) and shared by every member of the fused `UNION ALL`
    (VerdictBatch:24-47, `Fusion`).
  - Now a side that reads it once pastes the chain. Pastes are counted per side, but the statement the database runs is
    the batch.
  - Shape: `{| let r = execute(|T.all()->project(~[a]), M, RT); assertEquals(3, $r.values->size()); assertEquals('x',
    $r.values->at(0).a); }`. On the base: one CTE, two references. On the head: the chain pasted twice in one statement.
  - **COMPUTES A VALUE TWICE:** a frame with `random()` or `generateGuid()`, or an unsorted `limit`/`take`, read by two
    asserts. Within one statement this is exactly what `UserCallInliner.readOnce` refuses (UserCallInliner:415-420).
    Across asserts in one batch, nothing sees it.
  - It also lengthens the batch text, which affects `statementBudget` splits. It spends the frame's CTE planning for
    nothing. The `FrameRead` census (BodyDriver:413-416, printed by `MinimalCorpusTest`:660) now says CTE for frames
    that are pasted.
  - Pasting a planned (static-schema or class-extent) frame on the database judge is a path the base never took. It is
    unmeasured.

### C3: a side's flags settled as a statement's

`settled(env, letPrefix + value)` reads `treeFeatures` over the whole prefix (ContextReading:400).
- **A flag ignored? No; the opposite.** More flags apply.
  - Shape, on legend-engine's door: `let r = execute(|..., m, rt, ^ExecutionContext()->withFeatureFlags(
    LEGACY_SQL_NULL_UNSAFE_EQUALS)); assertEquals(2, $r.values->filter(x|$x.a == $x.b)->size());`.
  - The flag written for one execute now settles the side's own equality inside a store query. A NULL = NULL row
    counted on the base is not counted now.
  - A side's own `withFeatureFlags` on legend-engine's door now applies where the base ignored it.
- **New refusals.** A flag with no consumer (`VARIANT_TYPE_AS_INPUT`) on any prefix let, read or not, or on a folded
  literal side, is refused at preparation. Shape: `{| let q = T.all()->withFeatureFlags(VARIANT_TYPE_AS_INPUT);
  assertEquals(1, 1 + 0); }`. On the base it passed (folded, never lowered). On the head it is refused. The sentence is
  the same (`Feature.answered`); the place and order are earlier, before the fold and the S427 check.
- **The frame's CTE.** It is also planned through `side` (`bare`), so it now settles the prefix's flags too.
- On lite's own edition the flags are the identity; legend-engine's door alone moves.

### C4: activity and lineage

**Activity** (`PlanAllocations.activityLite`):
- Before: `new UserCallInliner(specs).inlineBody(raw)`, with `stampStoreFree=false`, resolved under `StampedCode.NONE`
  and the env's flags.
- Now: `inlineBody(..., null, true)`, which is store-free stamping, plus `ProductStatements.stampOf(body)`, `settled`
  (the chain's own tree flags) and the S427 check.
- The activity SQL of a legend-engine-edition chain through an M2M chain or a graph fetch can move. It now matches the
  statement that runs, which also uses `stampedCode`: an improvement, but an answer a test reads (`activities->...->sql`).
- `raw` is `[chain]` with no lets, so no lets leak into the statement's env.

**Lineage, and every caller of `Compiler.lowerResolved`:**
- Before: a bare `StoreResolver(ctx, specs)`, with no `withDatabaseSettled`, no `letBindings`, no handle registrar and
  no stamp.
- Now it has all of them, plus the S427 check and the flag refusal.
- So legend-engine functions that depend on the database are now settled. A lineage query whose graph-tree argument
  reads a let now resolves. A plan-text call now refuses with S427's sentence rather than the lowering's.
- The other callers of `lowerResolved` (StressTest*, `ScaleCostsDuckDbTest`, `CorpusDifferentialTest`, `RenderCensus`,
  `StoreTypesTest`) run lite's edition, where the stamps and settles are the identity. They should not move, but that
  is unmeasured.
- No error is lost; errors are added.

## 4. The guard (C5) (Q4)

**What `ArchitectureTest.onePreparation(sites)` forbids** (ArchitectureTest:2420-2457):
- `StepAfterInlining#checked` outside `BodyPlanner#inlined`;
- `UserCallInliner#ofTestBody` outside `inlined` and `ExecuteChainAssembly#chain`;
- `new UserCallInliner` or `forVerdictSource` outside the named `class#method` sites.

**Its plants bite.** `PlantedConstructorRoad` (`new UserCallInliner`) and `PlantedSecondPreparation` (`ofTestBody` and
`checked`) are both caught.

**A road back to a private copy through any route does NOT necessarily fail it:**
- **It does not read the edge or compatibility.** Both rules check `CORE_PROD_CLASSES = importJars("legend.product.jars")`.
  - The core's run reads `//core:core_jars`. `com.legend.edge` is its own jar (core/BUILD.bazel:445, `:edge`;
    ArchitectureTest:47-50).
  - The system run reads `:system_product_jars`, which is `//core:core_jars + //test-runner:jars`
    (compatibility/test-runner/BUILD.bazel:411-415). Compatibility's classes are in `:system_edge_jars`, which this rule
    does not read.
  - So the exemptions for `edge.RuntimeContexts#boundContext`, `compat.SqlTextAtTheDoor#producerOver`/`#helperFrame`,
    `SqlTextVerdicts#lookThrough` and `UpstreamPrints#throughHelpers`/`#holdsAPrintAsPlanned` are never exercised.
  - A private preparation in the edge or in compatibility (`SqlTextAtTheDoor`:945 already inlines a whole helper body)
    passes. The javadocs "every module's main code" (SystemArchitectureTest, ArchitectureTest:2366) are false.
- **The exemptions are by method name.** Any new private preparation written inside `ExecuteChainAssembly#chain` (which
  is allowed both `ofTestBody` and the constructor), `FramePlanner#chain`, `PlanMaker#runtimeOf`, and so on passes. So
  do overloads.
- **`BodyPlanner.Inlined` is a public record with a public constructor**, and `resolvedSide(Inlined, specs)` is public. A
  caller can fabricate an unchecked "prepared" body and resolve it without ever reaching `inlined`. The guard does not
  forbid that construction.
- The rule checks call sites, not behaviour. It cannot see C1's environment or C2's unit.

## 5. Pins (Q5)

| Pin | `87b198c8` | `33a8e326` | Direction and cause | Ruled? |
|---|---|---|---|---|
| `JavaEvalLedgerTest` `BodyPlanner` | 290 | **402** | **UP +112.** Round 3's move (+39), plus `Pasted`/`pastes` +55, `resolvedQuery` +18 and `settled` +3, less 3 | **No.** The comment says "a GROWTH, put to the user with its numbers". Nothing on the branch or in the working tree puts it. Effectively pending, unmarked. |
| `JavaEvalLedgerTest` `ProductStatements` | unpinned (313) | 270 | new pin, holds -43 | -- |
| `SystemJavaEvalLedgerTest` `BodyDriver` | 490 | **502** | **UP +12**: `readingAsCte` and `spliceHook`'s overload | **No.** Same "put to the user" wording. |
| `SystemJavaEvalLedgerTest` `AssertVerdicts` | 1,184 | 1,181 | down | -- |
| `OneEqualityLedgerTest` `LINES` | 13,857 | 13,854 | down | -- |
| `CoreContractLedgerTest` count 9 / test-only doors | 1,368 / 253 | 1,367 / 252 | down | -- |
| `EditionReadsLedgerTest` `Compiler -> PlanStyle.PRODUCT` | 2 | 1 | down | -- |
| `PeRatchets` / `ratchets.tsv` `own_corpus.matched` | 3,411 | 3,420 | floor up, regenerated | the standing word |
| `tests.bzl` | -- | a comment only (the system twin runs the rule) | -- | -- |

**Unpinned changes from the pin notes:**
- Growth: `ResultEnvelopeSplice`, about +9 (the interface member and two throwing overrides).
- Shrinks: `ProgramFrames` -18, `Compiler` -2, `PlanAllocations` -3.

**Net main code is UP, about +70 stripped lines,** for a step called consolidation.

## 6. Tests (Q6)

- **`OnePreparationTest`.**
  - `aSideKeepsTheLetsItReads` calls `side` on a FRESH env (`ProductStatements.env`). It bites if `side` goes back to
    keep-all. It cannot see the shared-accumulator road (section 3, C1).
  - `aFramePastedTwiceIs...` calls `inlined` directly with synthetic frames. It pins the count inside `inlined`, not
    any road's `readingAsCte`. If the judges' hook went back to answering null (round 3), or the database judge went
    back to CTE-on-first-read (the base), nothing would fail.
- **`TestDoorTest`.** The two product SQL pins are the statement road only. They bite on a lost second inlining there.
- **`JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorIsSentAsWrittenAsOnTheBase`.** The statement road. It holds
  before and after 2A; it pins 2B's future move.
- **`BodyRouterParityTest`:**
  - `aSidesUrlTemplateIsWrittenFromTheBodysLetAsOnTheBase` contradicts C1 by reading (section 3).
  - `aSidesUnreadLetNamedLikeItsLambdasParameterMovesNoAnswer` answers the same on the base and the head, so it does
    not bite.
  - **`theDoorsNodePlannedThroughTheTestPlanner` is weakened.** Its unlisted-failure half now calls
    `EdgeJudgedPlans.listedFailure(unlisted)` directly, so it no longer proves that `plan` routes a carried side's
    failure there. (A throwing `Frames` would have kept the test.)
- **Untested:**
  - C3 (a side's flags): round 3's flag tests are gone and none was added. Reverting C3 fails nothing.
  - C4's behaviours (activity and lineage under flags, stamp, S427).
  - C2 on either judge.

## 7. Anything else (Q7)

- The branch's only record, `build-2.md`, still describes `178122d14c`: `inlineAgain`, `Inlined#flags`, the URL rule,
  deleted tests, and pins 334/492 PENDING. There is no round-4 record.
  - `FOR-THE-USER.md` (unchanged from `87b198c8`) has no row for C1 to C4's moves or for the UP pins. Its A4 and A5
    still credit the URL move to "build 2".
  - No round on `33a8e326`, or on any round-4 commit, is reported. C2 (database judge), C3 (legend-engine door flags)
    and C4 (activity, lineage) can move corpus and PCT answers.
- `BodyDriver.helperAssertRoot`'s comment (:276-279) still says "every one it consumed kept for the resolver". C1 made
  that stale.
- On a second inlining, the judges re-run `buildFrame` for an inline execute: rows registered twice and the census
  counted twice, with no `forgetOwn` counterpart. This is harmless now and was never exercised on the base.

## 8. The author's records, read after the findings

- The commit messages describe C1 to C5 accurately as far as they go. None mentions:
  - the shared body environment;
  - the batch unit on the database judge;
  - the host judge's unplanned frames;
  - the guard's unread jars.
- C2's message admits the judges' change ("a planned frame was read by reference wherever a side read it") but not its
  cost in the fused batch.
- The pin comments cite the orchestrator's "the one behaviour is the product statement road's". The owner has since
  said the better behaviour wins per difference. The direction is not mine to judge, but the moves above are what that
  direction costs, and none of them is on the owner's list.

## 9. Findings

### MUST-FIX
- **M1. C1 is not one behaviour, and its own C0 pin contradicts it.**
  - Sides resolve in the body's shared `queryLets`. That map accumulates earlier sides' reads and every frame or inline
    execute's prefix lets, keep-all (`ExecuteChainAssembly.chain`:536-540, via `BodyDriver.buildFrame`).
  - Statements resolve in their own environment.
  - `aSidesUrlTemplateIsWrittenFromTheBodysLetAsOnTheBase` should fail on the head by reading. Show its run, or fix
    one of the two.
- **M2. C2's rule counts per side on the database judge, whose statement is the fused batch.**
  - A frame read once by each of two asserts is now pasted twice in one statement, where the base used one CTE.
  - This can compute a non-deterministic frame twice. It lengthens the batch, and it falsifies the `FrameRead` census.
  - On the host judge the rule can never act, because frames are never planned there. That is the third audit's
    constant moved into data.
- **M3. The guard does not read `com.legend.edge` or compatibility,** yet lists exemptions there and claims "every
  module's main code".
  - The method-name exemptions cover any new code inside those methods.
  - The public `Inlined` constructor plus the public `resolvedSide` bypasses `inlined`.
- **M4. No round-4 record, no owner rows, no measured round on `33a8e326`.**
  - `build-2.md` describes another commit.
  - C2, C3 and C4 move SQL or answers that are unmeasured (section 3).

### SHOULD-FIX
- **S1.** UP pins: `BodyPlanner` 290 -> 402 and `BodyDriver` 490 -> 502. Both say "put to the user", but are not on
  record and not ruled. Main code is net about +70 lines.
- **S2.** Add tests for C3 (a side's own flag, and a prefix flag), for C2 on each judge (read once, and read twice in
  one side and across two asserts), and for C4 (activity under flags and stamp).
- **S3.** Restore `theDoorsNodePlannedThroughTheTestPlanner`'s proof that `plan` routes a carried side's failure.
- **S4.** Measure `lowerResolved`'s callers (stress tests, `ScaleCostsDuckDbTest`, `CorpusDifferentialTest`) and the
  legend-engine door's activity SQL after C4.
- **S5.** Fix the stale comment at BodyDriver:276-279.

### NOTE
- **N1.** The other S427 throws remain: BodyPlanner:507-508, FramePlanner:143-144, Seeds:154, NoUpstreamPlans:31/37.
  Flags are read again in the resolver (:77) and in `lowererFor` (:183), which can only refuse.
- **N2.** `testBody` and `frameAnswered` are unchanged and named. `testBody` is true for a frame's CTE (through `bare`)
  and false for the frame's own statement: same thing, two values, pre-existing.
- **N3.** The two splice views throw on `readingAsCte`. Types make them unreachable.
- **N4.** C2 on the program road is identical to the base. C1 loses no error, because seeding was already filtered.
- **N5.** On a second inlining the judges rebuild inline frames, registering them twice.

**Verdict on the mechanism: not "one preparation, no road kept".** There is one inliner set-up and one S427 call. But
the let environment (the body's accumulator against a statement's own) and the second inlining's unit and data (the
fused batch, and the host's unplanned frames) still differ by road. The guard cannot see the edge or compatibility.
