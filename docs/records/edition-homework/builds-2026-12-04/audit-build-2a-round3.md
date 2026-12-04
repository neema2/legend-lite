# Audit of build 2A, round 3: `8c5e5ee7` against `bb6eb29c` (one preparation in the planner)

Read-only. Branch `origin/claude/build-one-prep-f4703r` at `8c5e5ee7`; whole change `git diff bb6eb29c 8c5e5ee7 -- . ':!docs'`
(22 files, +527 -192); since the second audit `git diff 178122d14c 8c5e5ee7`. Line counts use the ledgers' rule (comments
stripped, blank lines dropped). My findings were written before I read the branch's `build-2.md` and `FOR-THE-USER.md`;
section 9 checks them.

**Verdict: NOT READY.** The code moves no answer that I can find, and the inliner set-up and the S427 check are now one.
Three things block it:
- The "one" claim, and its new guard, are false for the allocations road.
- Three behaviours still differ by road, one of them behind a new interface member that answers a constant. None is put
  to the owner.
- The branch's record and the owner's list describe a different commit.

---

## 1. Is it one? (Q1)

**Callers of `BodyPlanner.inlined` (BodyPlanner.java:225), at `8c5e5ee7`:**
- `ProductStatements.prepared` (ProductStatements.java:149), the statement road. It also serves a test body's
  statements, frame-run chains (`TestKinds:392/403` through `ProductStatements.prepare`, `frame=true`) and
  `PlanMaker`'s product programs.
- `BodyPlanner.side` (BodyPlanner.java:285). It serves:
  - `BodyDriver.helperAssertRoot` (BodyDriver.java:280);
  - `planHostSide` (:719, then `resolvedSide` :729);
  - `planBare` (:764);
  - `BodyPlanner.sideBody` (:191; used at :507, frames null).

**`StepAfterInlining.checked`:** exactly one main-code caller, `BodyPlanner.java:255`. Its test-only callers are
`PlantedLowering` and `PlantedSecondPreparation`.

**Main code that still inlines, settles flags, works out the lets read, or refuses by itself:**

| Site | Copy or different operation |
|---|---|
| `PlanAllocations.activityLite` (PlanAllocations.java:146-155): `new UserCallInliner(specs).inlineBody(raw)`, then `resolver(..., StampedCode.NONE)`, then `lowerAndPrepare` | **A COPY.** Its javadoc says the chain is "inlined, resolved and lowered as a product statement is". The activity SQL it writes is an answer a test reads (`activities->...->sql`). It has no S427 check, no flags settled, no let rule, and a different stamp from the statement road (`StampedCode.NONE` against `stampedCode(body)`). The brief names allocations as one of the copies 2A was to make one. |
| `Compiler.lowerResolved` (Compiler.java:940-965), called from `PlanAllocations:344` (the lineage `scanColumns` rows) | **A COPY:** inline, resolve, `CrossStoreGuard`, lower. Its output is the lineage rows a test reads. It has no S427 check and no flags. |
| `ExecuteChainAssembly.chain` (:538-540): `ofTestBody(specs, null, false).inlineFrameQuery(...)`, then `putAll` of every consumed let into the frame env | **Different:** it builds an execute's chain from its lambda and the let prefix. The chain is then prepared by `inlined`: pasted into a statement, or run through `ProductStatements.prepare`. It keeps every let in the frame env, as on the base: a third let rule, but in an environment no statement resolves in. Named in the guard. |
| `PlanMaker.runtimeOf` (:1224-1235), with its own `new UserCallInliner(specs)` | Different: it scans `from()`s for a runtime name and plans nothing. |
| `TestKinds:342`, `AssertConditions.unrolledElement` (:358), `UserCallInliner.forVerdictSource` | Different: analysis or unrolling. Their output is prepared again by `side`. |
| `FramePlanner:179/226`, `ExecuteChainAssembly:89/177/476/558/652`, resolver (`ClassSources`, `Pipelines`, `RoutingContext`), `edge.RuntimeContexts`, the compat door's `SqlTextAtTheDoor`/`SqlTextVerdicts`/`UpstreamPrints` | Different: they bring a sub-value (a runtime argument, a column value) to its value, or analyse at the door. |
| Flags: `ProductStatements:139` settles a statement's own flags BEFORE `inlined`. A side never settles its own: the resolver reads `featuresOf(env, [])` (BodyPlanner:76), and the lowering refuses an unconsumed flag (:175). | **NOT in the one preparation.** Two regimes, as on the base (section 2). |

**So:**
- One for: the inliner set-up and the S427 check of statements, sides and helper roots; frame chains reach it
  downstream.
- Not one for: allocations (two private preparations) and flag settling.

## 2. "A side's flags and lets as on the base" (Q2)

**Every parameter of `inlined(statements, mark, testBody, frameAnswered, frames, framesLets, specs, env)`**, and what
each caller passes:

| Parameter | Statement road (ProductStatements:149) | Side (`side`, BodyPlanner:288) | Encodes "which road am I"? |
|---|---|---|---|
| `mark` | the program's statement index, or null | `null`, constant | Mostly input (a side is no program statement). The constant sits in the side-only wrapper. |
| `testBody` | `!frame && frames.ofATestBody()` | `true`, constant | A program-shape fact: a side is always a test body's code. As on the base. |
| `frameAnswered` | the caller's choice; true only for a TEST program's answer (ProductStatements:107-110: "the product's query door ... keeps refusing it") | `false`, constant | **Yes, a test-vs-product flag**, carried unchanged from the base into the one preparation. |
| `frames` | the program's `Recorder`, which computes `inlineAgain` (ProgramFrames:305) | the judges' `SpliceHook`, whose `inlineAgain` is constant `false` (BodyDriver:518) | **Yes.** The road difference "a side is inlined once" lives in which implementation answers. `Frames#inlineAgain` is a NEW abstract member added by 2A (ResultEnvelopeSplice:147). On the base the side road had no such question. |
| `framesLets` | `frames.consumedLets()` | `Map.of()`, constant | Input: the judges' frames hand no consumed lets. |
| `specs`, `env` | input | input | No. |

What `inlined` calls:
- `ofTestBody(specs, hook(frames), testBody)`;
- `inlineBody(list, mark, true)` (the `true` is inert under `testBody`);
- `frameAnswered(...)`, `frames.inlineAgain(body)`, `FreeVars.ofBodyReadingTrees`, `StepAfterInlining.checked`.

**Behaviours that still differ by road, each chosen by the caller, not by the program's content:**
1. **The let rule.** Inside `inlined`, a consumed let enters the environment only if the body reads it (:244-253). Then
   `side` alone overrides that with `env.queryLets().putAll(side.consumed())` (:290). So the one preparation carries one
   rule, and the side-only wrapper replaces it with a second.
2. **The second inlining.** The program's frames compute it; the test runner's frames answer a constant `false`. In the
   owner's words, this is "an if moved behind an interface", and the interface member is new in 2A.
3. **Flags.** A statement's own `withFeatureFlags` are settled, and a consumed flag such as
   `LEGACY_SQL_NULL_UNSAFE_EQUALS` applies. On a side the same expression's own flag is never applied (only the
   environment's are), and an unconsumed one is refused at the lowering instead of before preparation. That is visible in
   answers and refusal order. It is as on the base.

None of the three is a difference in the input each road legitimately has. They are behaviours the base had on two
roads, kept to move no answer. Keeping them is correct for 2A. Calling the result "the one preparation" without saying
that these three are not converged is not. The code names them:
- the javadocs of `inlined` (:213-218), `side` (:277-283) and `BodyDriver`'s `inlineAgain` (:513-516);
- the commit message.

Nothing gives the owner each one's before and after, or says whether it is visible in an answer (section 9).

## 3. Does it move no answer? (Q3)

- **The URL template rule is entirely gone.** `git diff bb6eb29c 8c5e5ee7 --` over `JsonSourceFrame.java`,
  `TypedFrom.java`, `FreeVars.java` and `JsonM2MIntegrationTest.java` is empty. The scan is the base's, so
  `${name}` is not a read. A let read only by a URL is kept on a side (keep-all) and not on a statement, exactly as on
  the base. Lite's query door sends `${who}` as written, as on the base. `LetPlanner`, `GeneratorSplice` and
  `SqlTextAtTheDoor` are untouched.
- **Side flags are as on the base.** `resolvedSide` resolves in `side.env()`, the same `PlanEnv` the base's `stagedSide`
  used: the resolver reads `featuresOf(env, [])` and the lowering refuses. `Inlined#flags`, `carried` and `settled` are
  deleted. No new refusal on an unread prefix let; a side's consumed flags do not apply.

**The statement road, step for step against the base: identical.**
- The settle happens before the call.
- The recorder is made on the settled env.
- Same `ofTestBody(..., testBody)`, then `inlineBody(..., mark, true)`, then `frameAnswered`.
- The second inlining:
  - `Recorder.inlineAgain` does what `again` did: `rows.forgetOwn()`, `asCte` = twice (it was empty), `asked` and
    `definitions` cleared, `ownStamp` kept;
  - a fresh inliner and hook (`ResultEnvelopeSplice.hook` is a stateless lambda, :159-165).
- The read filter, then `putIfAbsent` of the frames' lets. `consumedLets()` is a live unmodifiable view
  (ProgramFrames:146), so taking it before the inlining is equivalent.
- `checked` after the puts, as on the base.
- `reads()` is read after `inlined` returns. Nothing in between touches the recorder.

**The side road, step for step:**
- `ofTestBody(..., true)` as before. The stamp argument changes from false to true; it is inert because `testBody` wins
  in `stampedIfStoreFree` (UserCallInliner:274-279).
- `mark` null, as before. Same hook.
- `inlineAgain` returns false, so there is one inlining, as before.
- The final map contents equal the base's `putAll`.
- The check now runs before the fold in `planHostSide`. It cannot refuse a side that folds: the fold accepts only
  literals, lets, `+`, `joinStrings` and `replace` (`Literals.tokens`/`joined`), and S427's targets are calls.

**Residual differences, none moving an answer (NOTEs):**
- (a) The side env's `queryLets` insertion order changes: read lets first, then unread. Its consumers are
  order-insensitive for what they use: `seeded` filters to read lets and keeps their relative order; the resolver uses
  `keySet()` as a set and lookups (StoreResolver:235-236, SubQueryLift:82/92).
- (b) When the check refuses a side, the side's unread consumed lets are not put into the shared body env before the
  throw (the base put them). Any later side puts its own prefix again.
- (c) The new `requireNonNull` in `frameAnswered` is unreachable.

Refusal sentences: none changed.

## 4. The new guard (Q4)

`ArchitectureTest.ONE_PREPARATION` (:2379) forbids:
- any access to `StepAfterInlining#checked` whose origin is not a method named `inlined` in `BodyPlanner`;
- any access to `UserCallInliner#ofTestBody` from anywhere else, except `ExecuteChainAssembly#chain`.

It runs on the core's classes and, through `tests.bzl`'s `GENERIC_ARCHITECTURE_RULES`, on every module's.
`theOnePreparationRuleBites` imports `PlantedSecondPreparation`, which calls both methods, and asserts "was violated".
It does bite, but only on those two names.

**It is a call-site rule on two named methods, not a rule on "a statement prepared for planning":**
- **A road going back to a private copy through the public constructor passes it.** `new UserCallInliner(specs, hook)`
  is `ofTestBody(specs, hook, false)` (UserCallInliner:150-152). A copy built that way, with no S427 check (the product
  road for a product program, where `testBody` is false), would be green. Only `testBody=true` copies are caught,
  because that constructor is private.
- **Two such copies live in main code today** (section 1): `PlanAllocations.activityLite` and `Compiler.lowerResolved`.
  The guard does not see them.
- **Its javadoc claims more than it enforces.** It says "the planner's point after inlining is reached through
  `planner.BodyPlanner.inlined` alone" and names only `ExecuteChainAssembly.chain` as an exception. That is false.
- It does not check that `inlined` itself calls `checked`. A test does that
  (`aSidesNestedPlanTextIsRefusedByThePreparation`).

## 5. Pins (Q5), measured with the ledgers' rule

| Pin | Base | Head | Direction, cause | Pending? |
|---|---|---|---|---|
| `JavaEvalLedgerTest` `BodyPlanner` | 290 | 329 (measured 329) | **UP +39.** A move from `ProductStatements`. | **No mark.** The previous round's "PENDING THE USER'S WORD" was dropped without a ruling. |
| `JavaEvalLedgerTest` `ProductStatements` (new row) | unpinned, 313 | 270 (measured 270) | new pin, holds the -43 | — |
| `SystemJavaEvalLedgerTest` `AssertVerdicts` | 1,184 | 1,181 (measured) | down | — |
| `SystemJavaEvalLedgerTest` `BodyDriver` | 490 | 490 (measured 490) | held | — |
| `CoreContractLedgerTest` CONTRACT_MEMBERS / TEST_ONLY_DOORS | 1,368 / 253 | 1,367 / 252 | down, both | — |
| `PeRatchets` / `ratchets.tsv` `own_corpus.matched` | 3,405 | 3,406 | a floor rising, under the standing word | — |
| `tests.bzl` | — | +1 rule in `GENERIC_ARCHITECTURE_RULES` | — | — |

**Does the core's contract with the test runner grow?** No:
- the test runner reaches `BodyPlanner#side`, `#resolvedSide` and `Inlined#body` in place of `#inlinedSide`,
  `#stagedSide`, `#sideBody` and `StepAfterInlining#checked`;
- it now implements `Frames#inlineAgain`, an interface it already implemented.

I could not run the guard, so the exact counts are the author's.

**Unpinned growth:**
- `ResultEnvelopeSplice` +9: `inlineAgain` and two forwarders that are never called (:196 in `shadowed`, :648 in
  `chainsOnly`; the member is asked only of the top-level frames in `inlined`);
- `ProgramFrames` +1.

Main code over the touched files is net **+1** line: 5,555 lines on the base, against which 2A's main code is +1.

## 6. Tests (Q6)

- **`OnePreparationTest`** (one test) calls `BodyPlanner.side` directly and asserts the side keeps an unread let. It pins
  the keep-all rule. It cannot fail if a road goes back to a private copy.
- **`BodyRouterParityTest`:**
  - `Watching` makes the `EdgeJudgedPlans` "planned once" test depend on `inlineAgain` being asked. That happens only
    inside `inlined`, so a side path that bypassed `inlined` would fail it. This is the one test that bites on a private
    copy, and only for that path.
  - `aSidesUnreadLetNamedLikeItsLambdasParameterMovesNoAnswer`, `aLiteralSide...` and `aLetReadInAQuantifiedAssertIsKept`
    pin answers that are the same on the base and the head.
  - `aSidesNestedPlanTextIsRefusedByThePreparation` bites if the check leaves `inlined`.
- **`TestDoorTest`:**
  - `theProductsSqlIsPinned_aQueryAndAProgramReadingAFrameTwice` bites on a lost second inlining. A symptom check, not a
    guard on the road.
  - `...anInlinedFunctionAndAnUnreadLet` does not bite on the let rule.
- **The deleted tests.** `JsonSourceUrlTemplateTest` and the `JsonM2MIntegrationTest` URL test do not exist on
  `bb6eb29c`: they were build 2's own, so no base coverage left with them. But they were also the only pins of the
  base's URL behaviour that 2B will move: a side substitutes a bound `${name}`, a statement on lite's query door sends
  it as written. Nothing now holds that 2A leaves it as on the base, or would make 2B's move visible.

## 7. The second audit's other points (Q7)

| Point | Status |
|---|---|
| F1, moved answers | Moot: none moves now. |
| F2, side flags | Fixed (as on the base). |
| F3, a round on the exact commit | Still none on `8c5e5ee7`; nothing on the branch reports one. |
| F4, the URL scan | Moot. |
| F5, `inlineAgain` put to the owner | **Open**: not in `FOR-THE-USER.md`. |
| F6, `BodyDriver`'s javadoc | Fixed (BodyDriver:513-516 now says "a side keeps the base's one inlining ... stays pasted twice"). |
| F7, frames and `activityLite` | Frames are named, in the guard. `activityLite` is **not**, nor is `lowerResolved`. |
| F8, the `ProductStatements` pin and a structural rule | Pinned at 270. The rule is added, but narrow (section 4). |
| F9, the dead forwarders | Still there. |
| "Pending" marks on 2A's lines | None in the code. But the UP pin lost its mark without a ruling. |

## 8. Findings

### MUST-FIX

- **M1. The branch's record and the owner's list describe a different commit.**
  `docs/records/edition-homework/builds-2026-12-04/build-2.md` (last changed in 38fde408) describes `178122d14c` with the
  URL rule:
  - "ONE let rule ... a JSON source URL's `${name}` included", and "a side's feature flags settled the statement's way";
  - `Inlined#flags`, and tests that no longer exist (`aSidesFlagsAreSettled...`, `aSidesOwnFlagApplies...`,
    `aLetTheSideNoLongerReads...`, `JsonSourceUrlTemplateTest`);
  - pins of 334 and 492, both "PENDING", asked of the user.

  `FOR-THE-USER.md` A4 and A5 still attribute the `${firmName}` move and the new refusal to "build 2". Those are 2B's.
  No record gives 2A's numbers or a round on `8c5e5ee7`. Write the 2A record, and move A4 and A5 to 2B.
- **M2. "One preparation" is false for allocations, and the guard says otherwise.**
  - `PlanAllocations.activityLite` (PlanAllocations:146-155) and `Compiler.lowerResolved` (Compiler:940-965, via
    PlanAllocations:344) are private inline-resolve-lower roads with no S427 check. They write answers: activity SQL and
    lineage rows.
  - The brief lists allocations in 2A's scope.
  - The guard cannot see them, because they use the public constructor, and its javadoc says the point after inlining is
    reached through `inlined` alone.

  Either bring them through `inlined`, or:
  - make the rule cover `UserCallInliner.<init>`;
  - list each remaining preparation by name as an exemption, with why it is a different operation;
  - record them as 2A's known remaining copies for the owner.
- **M3. The three behaviours that still differ by road are not put to the owner.** They are:
  1. the side-only keep-all let rule, layered over `inlined`'s read filter;
  2. the second inlining, carried by the NEW member `Frames#inlineAgain`, which the test runner answers with a constant
     `false`;
  3. a statement's own flags settled while a side's never are.

  By the owner's standard ("an if moved behind an interface is not consolidation"; "actually converging the product and
  test planning for real"), these are not consolidated. The brief requires each answer-visible difference to be NAMED
  with its before and after:
  - item 3 is answer-visible (a consumed flag such as `LEGACY_SQL_NULL_UNSAFE_EQUALS` applies on a statement and not on
    a side);
  - item 2 is visible for a non-deterministic frame pasted twice;
  - for item 1 the code claims "only where a JSON URL's template reads a let" (below).

  Put them on the owner's list, with the inlineAgain member by name (the second audit's F5), and stop presenting 2A as
  converging them.

### SHOULD-FIX

- **S1.** `JavaEvalLedgerTest` `BodyPlanner` 290 -> 329 is an UP pin. Its "PENDING" mark was dropped without the
  owner's word. Either list it as a move on the owner's list (net -4 with `ProductStatements`), or keep the mark until
  ruled.
- **S2.** Delete the two forwarders of `inlineAgain`, which nothing calls (ResultEnvelopeSplice:196, :648), or pin the
  file. The build's main code is net +1 line: no shrink.
- **S3.** Add a test pinning the base's URL behaviour as 2A leaves it, so 2B's move shows:
  - a side substitutes a bound `${name}`;
  - a statement on lite's query door sends it as written.
- **S4.** The claim "the two let rules differ observably only where a JSON URL's template reads a let; they converge with
  2B" (commit, `side` javadoc :280-283, BodyRouterParityTest) is unproven.
  - A kept unread let enters the resolver's reserved names and `letBindings`. One shape is tested.
  - 2B as written (`bbef3d82`) changes the scan, not `side`'s `putAll`, so it would not by itself make the two rules
    converge.

  Narrow the claim or prove it.

### NOTE

- **N1.** The side env's `queryLets` order and the refused side's lets (section 3, residuals a and b): no answer moves.
- **N2.** `frameAnswered` is a test-program-vs-product flag carried from the base into the one preparation's parameters.
  `testBody=true` and `mark=null` on sides are program-shape facts.
- **N3.** `ExecuteChainAssembly.chain`, `PlanMaker.runtimeOf` and the analysis inlinings are genuinely different
  operations (section 1).
- **N4.** No round has run on `8c5e5ee7`. That is acceptable before the full round, but it must run before landing.

## 9. The author's records, checked

- The commit message's claims hold:
  - the URL work out;
  - side flags and lets as on the base;
  - the guard added;
  - the pins: BodyPlanner 329, ProductStatements 270, net -4 between them; BodyDriver held at 490; own_corpus 3,406.
- The commit message's "the one preparation" holds only in the narrow sense of section 1.
- The guard's description is wider than the rule (section 4).
- The branch's `build-2.md` and `FOR-THE-USER.md` are stale and wrong for this head (M1).

## Verdict

**Not ready.** The code moves no answer, but the "one preparation" is not one:
- allocations keep two private preparations, which the new guard cannot see and its javadoc denies;
- three road behaviours remain, one behind a new constant-answering interface member, and none is put to the owner;
- the branch's record and the owner's list describe another commit.

The fixes are to the guard and the records, and touch no code that carries an answer, unless M2 is answered by
bringing allocations in. The full round can therefore run on the fix commit.
