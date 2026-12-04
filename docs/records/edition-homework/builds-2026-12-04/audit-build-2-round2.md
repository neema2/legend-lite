# Audit of build 2, round 2: `178122d14c` against `bb6eb29c` (one preparation in the planner)

Read-only. Read with `git show <rev>:<path>`. Line counts use the ledger's own rule (block and line comments stripped,
blank lines dropped). I read the author's records (`build-2.md` at 178122d14c and at 38fde408,
`build-2-url-template.md` at bbef3d82, `FOR-THE-USER.md`) only after writing findings A to F.

**Verdict: NOT READY TO MERGE.** The consolidation itself is real and the product's statement road is the base's sequence
step for step. Three things block the merge:
1. Answers move that the owner has not been shown.
2. The commit message makes two claims that are false.
3. No confirming round ran on this exact commit.

---

## A. One preparation, really? (Q1)

**The callers of `BodyPlanner.inlined`, package-private, at 178122d14c:**
- `ProductStatements.prepared`, the statement road (ProductStatements.java ~151). A test body's statements and its
  frame-run statements come here too.
- `BodyPlanner.side`, which is the only public way in. It serves:
  - `BodyDriver.helperAssertRoot` (~279);
  - `BodyDriver.planHostSide` (~718);
  - `BodyDriver.planBare` (~765, through `resolvedSide(side(...))`);
  - `BodyPlanner.sideBody`, which is now package-private.

**`StepAfterInlining.checked`:** it has ONE main-code caller, `BodyPlanner.java:264`. The base had three:
`ProductStatements`, `BodyPlanner.stagedSide` and `BodyDriver.helperAssertRoot`. Confirmed.

**`Frames#inlineAgain`:** asked once, at `BodyPlanner.java:243`.

**The product road, step for step against the base:** the same sequence with the same arguments.
- Same steps:
  - `settled(made, statements)` is `made.withFeatures(featuresOf(made, statements))`.
  - The recorder is made on the settled environment.
  - `ofTestBody(specs, hook(recorder), !frame && ofATestBody())` and `inlineBody(statements, mark, true)`, then
    `frameAnswered`. The code moved verbatim; `frames` is the recorder.
  - A second inlining where frames are pasted twice. The recorder is now mutated in place (`forgetOwn`, `asCte += twice`,
    `asked`/`definitions` cleared, `ownStamp` kept). That is field-for-field the base's fresh `again` recorder.
  - The last inliner's `queryLets` filtered by `FreeVars.ofBodyReadingTrees`: `put`, then the frames' consumed lets
    with `putIfAbsent`. `consumedLets()` is an unmodifiable LIVE view, so evaluating it before the inlining loses
    nothing.
  - `checked(body)`.
  - `recorder.reads()` is now read after the puts and the check. Nothing in between touches the recorder.
- One difference: the read set now includes JSON-URL template names (section C).

**Side roads against the base:**
- Same `ofTestBody(..., true)`.
- `stampStoreFree` changes from false to true, which is inert: `testBody` overrides it in `stampedIfStoreFree`.
- Same hook. `ResultEnvelopeSplice.hook(frames)` is a stateless lambda, so wrapping it fresh per use in
  `AssertVerdicts` (1184, 1294, 1415) is equivalent.
- Two differences, each intended, each moving behaviour (section F):
  1. Only the lets the side reads are put into the body's SHARED `queryLets` map. The base put all of them.
  2. A side's flags, including those of every let in its prefix, read or not, are now settled and refused where the
     side is resolved. On the base, the side's resolver used `featuresOf(env, [])`, and only the lowering checked the
     resolved body.

**Roads that still inline or check by themselves.** None of these is in the brief's done list, but the brief names
"frames" as a road:
- **Frame chains** (`FramePlanner.chain`, `ExecuteChainAssembly.chain`:538-540): their own
  `ofTestBody(specs, null, false).inlineFrameQuery(...)`, with EVERY consumed let `putAll` into `env.queryLets()`. No
  let-read filter and no S427 check of their own.
- **`PlanAllocations.activityLite`** (:150): its own inline, resolve and lower for an activity's SQL, with no S427 check.
- **Analysis-only inlinings** that plan nothing:
  - `AssertConditions.unrolledElement` and `UserCallInliner.forVerdictSource`: their output is prepared again by
    `side`, so they are harmless;
  - `TestKinds:342`;
  - `PlanMaker.runtimeOf`.
- **Flag settling is NOT inside the one preparation.** It sits in two places in two orders:
  - the product road settles (and refuses) BEFORE inlining (ProductStatements:139);
  - a side settles AFTER inlining, the S427 check and the fold (`resolvedSide`).

  So a body with both an unconsumed flag and an S427 call reports the flag on a statement and S427 on a side. The
  reason given (the recorder reads the environment while inlining; a folded side must not be refused) is plausible.
  But "one preparation" covers inlining, the let rule and the S427 check, not the flags.

## B. The first audit's findings (Q2)

| Finding | Status at 178122d14c |
|---|---|
| `Inlined.lets` never read | FIXED. The record is `(body, flags, env)` (BodyPlanner ~211). |
| Third-inlining throw unreachable | FIXED. Deleted; `inlineAgain` is asked once. |
| Reads frozen inside `inlined` (order not by construction) | PARTLY. Read right after `inlined` returns (ProductStatements ~154). Still by placement, not by construction; the recorder is now mutable. |
| URL refusals (unbound or non-literal name) moving answers, no register row | MOVED OUT to bbef3d82. But the String-literal substitution, which moves answers, stays here (section C). |
| URL scope mismatch (the scan honoured lambda binders, the substitution did not) | FIXED. The scan now ignores binders (FreeVars ~253-257), matching the substitution. |
| The scan's widening reaches `LetPlanner.unreadAsStatements:120`, `GeneratorSplice:410` and compatibility's `SqlTextAtTheDoor` | NOT ADDRESSED. Still in this commit (section C). |
| Performance: a regex over whole `data:` payloads on every TREES walk; LetPlanner quadratic | NOT ADDRESSED. Unmeasured. |
| `activityLite` raising during inlining | MOOT (no refusal here). |
| A side's flags refused even where the side folds or is never resolved | FIXED as described: settled only in `resolvedSide`. But the rule moves answers (F2). |
| `inlineAgain`: the test runner's constant `false` ("which frames am I") | NOT put to the user (F5). Its new javadoc is inaccurate (F6). |
| CoreContractLedgerTest measured against d0dd56e's lists | The record says it was re-measured on 178122d14c; the in-code comment still names d0dd56e. Not verifiable without a run. |
| Folded-side test over-claims | FIXED. Renamed `aLiteralSideIsComputedInTheVerdictBatchAndJudgedAsWritten`. |
| Missing tests (side flags, side let rule both ways, quantified unroll, lite door URL) | ADDED (section D). Several do not bite on the thing named, which the record admits. |

## C. The URL template split (Q3)

**What is unchanged.** `JsonSourceFrame.substituteUrlParams` is byte-equivalent to the base. Only the regex moved, to
`TypedFrom.URL_PARAMETER`, the same pattern `\$\{(\w+)\}`. A `${name}` whose binding in the resolver's `letBindings`
is a `TypedCString` is replaced; anything else stays as written.

**What changes** is which lets reach `letBindings`. `FreeVars.ofBodyReadingTrees` now counts every URL `${name}` of a
`TypedFrom` as a read, whatever the binders.

**Not exactly the base apart from the named fix:**
1. **A product answer moves on lite's own query door,** not just one corpus SQL text. With `{| let who = 'Ann'; <a
   connection built in the query reading ${who}> }`, the base answered `${who} Smith` and 178122d14c answers
   `Ann Smith`. `JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorReadsTheQuerysLet` pins it. This is the same
   correction as `testSourcingJsonResultToQueryWithParametersInUrl`, generalised to every statement-road query, but:
   - `FOR-THE-USER.md` A4 names only the corpus SQL text;
   - `build-2-url-template.md`'s table says "Base and `178122d14c`" agree, and simply omits this case;
   - it claims "one revert takes it out; build 2's own tests then pin the base's behaviour". That is false: build 2's
     own test pins `Ann Smith`.

   If the owner declines A5 and the rule commit is reverted, this move remains.
2. **The test road's `LetPlanner.unreadAsStatements`** now treats a body-level let read only by a URL as read:
   - it stays a let instead of running as the statement it binds;
   - for a String literal, that only adds the substitution;
   - for a non-String value (which the substitution never reads), the value is now never evaluated, so an error it
     would raise is lost. That contradicts the 2026-11-02 let ruling ("let x = e with x unread IS e: it runs").
3. **A non-String let read by a URL** now enters `env.queryLets`. That is the resolver's `letBindings`, which renames
   any binder of that name. The URL text is unchanged; the SQL aliases may change. The product's seeding uses
   `FreeVars.ofBody` (the plain walk) and is unaffected.
4. **`GeneratorSplice:410` and the compatibility harness's `SqlTextAtTheDoor`** (210/341/376) read the widened scan too.
   No measured move is reported.

**Why the scan stays.** It is what keeps the side road at the base's answers, given build 2's new read-filter on sides:
the base substituted on sides because it kept every let. The split is therefore real for the refusals but not for the
substitution.

## D. Tests (Q6)

| Test | What it really shows | Would it fail if a road went back to a private copy? |
|---|---|---|
| `OnePreparationTest` | Unit tests of `BodyPlanner.side` / `resolvedSide` directly. `aLetTheSideNoLongerReads...` pins a CHANGE from the base. The two flag tests pin a refusal the base did not make for a flag on an unread prefix let (F2). | No: they call the preparation itself. |
| `BodyRouterParityTest#aJsonSourcesUrlTemplateIsBoundOnASideAndAnUnboundNameSentAsWritten` | The bound half's let lives inside the execute lambda: it is the FRAME's let (unfiltered `putAll` in `ExecuteChainAssembly`), and it passes on the base too. The record admits it does not bite. The name over-claims "bound on a side". The as-written half pins the base. | No. |
| `aLiteralSideIs...` | Pins an answer. | No. |
| `aSidesNestedPlanTextIsRefusedByThePreparation` | Bites if the check is removed from `inlined`. | Not if a private copy also checked. |
| `aLetReadInAQuantifiedAssertIsKept` | Does not bite (admitted). | No. |
| `TestDoorTest#theProductsSqlIsPinned_aQueryAndAProgramReadingAFrameTwice` | Bites on a lost second inlining. | Only via that symptom. |
| `TestDoorTest#...anInlinedFunctionAndAnUnreadLet` | Does not bite on the let rule (admitted). | No. |
| `JsonSourceUrlTemplateTest` | Unit-pins `substituteUrlParams`, whose logic is unchanged. Nothing on the scan. | No. |
| `JsonM2MIntegrationTest` | Pins the MOVED product answer. | No. |
| `BodyRouterParityTest.Watching` | Turns `inlineAgain` into an observer. Acceptable in a test. | — |

**Structural guard.** Nothing structural holds "one preparation". No rule says `StepAfterInlining.checked` (still
`public`) or `UserCallInliner.ofTestBody` with a hook has one caller. Only the test runner's reach is pinned, by
`CoreContractLedgerTest`. Core code could regrow a private set-up in `ProductStatements` (unpinned) with nothing red.

## E. Pins (Q4)

**Measured by me with the ledger's rule:**

| File | Base | 178122d14c | Change | Pinned? |
|---|---|---|---|---|
| `BodyPlanner` | 290 | 334 | +44 | Pin 290 -> 334 |
| `ProductStatements` | 313 | 270 | -43 | Unpinned |
| `BodyDriver` | 490 | 492 | +2 | Pin 490 -> 492, PENDING |
| `AssertVerdicts` | 1,184 | 1,181 | -3 | Re-pinned, shrink |
| `JudgePlans` | 367 | 365 | -2 | Unpinned |
| `TypedFrom` | 72 | 83 | +11 | Unpinned |
| `ResultEnvelopeSplice` | 459 | 468 | +9 | Unpinned |
| `FreeVars` | 206 | 209 | +3 | Unpinned |
| `ProgramFrames` | 245 | 246 | +1 | Unpinned |
| `JsonSourceFrame` | 149 | 148 | -1 | Unpinned |

- **The pending pin.** The commit's "290 -> 335, PENDING" is now 334 (`JavaEvalLedgerTest:394`). The growth IS a move:
  +44 against `ProductStatements`' -43, net +1. But `ProductStatements` carries no pin, so its shrink is not held.
- **`BodyDriver` 490 -> 492:** upward, PENDING. Of the +4 for `inlineAgain`, most is the constant `false`.
- **Net main code:** +21 lines in a consolidation build, of which +24 is unpinned growth.
- **`CoreContractLedgerTest`:** 1,368 -> 1,367 and 253 -> 252, both shrinks.
- **`PeRatchets` / `ratchets.tsv` `own_corpus.matched`:** 3,405 -> 3,412, a floor rising under the standing word. Fine.
- **Untouched:** `OneSeamLedgerTest` and `OneEqualityLedgerTest`.
- **What the ledgers permit:** both upward pins are moved in code before the owner's word. That is the program's
  "PENDING" practice for the working branch, but they must be ruled before any landing, and neither appears in
  `FOR-THE-USER.md`.

## F. Hidden switches (Q5), and the findings

**The eight checklist lines:**
1. **New interface members:** `ResultEnvelopeSplice.Frames#inlineAgain`, abstract.
   - It is implemented by the core's program recorder (it computes) and by the test runner's judges' hook (constant
     `false`, `BodyDriver:517`). Two decorators forward it (196, 648), and nothing ever calls those forwarders.
   - `SpliceHook` now extends `Frames` instead of `BiFunction`: a JDK function-type hook is gone. Good.
   - No door, edge or compatibility implementer. This is the finding F5.
2. **Booleans and nullables** `inlined(mark, testBody, frameAnswered, frames, framesLets)`: callers set them per road.
   - The product passes `(mark, !frame && ofATestBody(), frameAnswered, recorder, consumedLets)`.
   - A side passes `(null, true, false, hook, {})`.
   - All are carried from the base's two set-ups (program-shape facts, not who is asking). No new flag.
   - It is, structurally, one preparation with a per-road argument set.
3. **New `instanceof` or casts:** none of a compatibility-only type.
4. **"What am I":** `BodyDriver.inlineAgain` returns `false` always (F5).
5. **Edition reads:** none.
6. **Name comparisons:** none new.
7. **Catches and defaults:** no catch and no default arm. One new throw, `requireNonNull` in `frameAnswered`, which is
   unreachable.
8. **Guards:** section E.

**The findings:**
- **F1, MUST-FIX: the owner has not been shown the moved answers.**
  - Lite's query door: `${who} Smith` -> `Ann Smith` (C1).
  - The test road's `LetPlanner` change (C2).
  - The side rule changes (F2).

  The plan (section 2, "with build 2: any answer the side's feature flags or let scope moves") and the standing rule
  require these to be in the owner's list. `build-2.md` says "nothing else is left open by build 2 itself".
  `FOR-THE-USER.md` A4 names one corpus SQL text only. A5 and the URL-rule record imply the rule commit alone moves
  `${who}`.
- **F2, MUST-FIX: the commit message's "No new refusal: every error raised where and in the order the base raises it"
  is false for the side road.**
  - A flag nothing consumes, on a let in the side's prefix that the side does not read, is refused where the side is
    resolved. `OnePreparationTest#aSidesFlagsAreSettledWhereItIsResolvedAndOnlyThere` asserts it. The base never
    refused it on a side: its resolver read `featuresOf(env, [])`, and the lowering's check saw no dissolved let.
  - A side's own CONSUMED flags (`LEGACY_SQL_NULL_UNSAFE_EQUALS`, `CORRECT_SQL_SUBSTRING_INDEXING`) now settle its
    functions, which can move legend-engine-door answers.
  - A side's own unconsumed flag is now refused before resolution, where the base refused it at lowering: an order
    change.
  - Measured zero on the corpus and PCT (on `db0a2ebf70`, not this commit), but the behaviour is new. Correct the claim
    and list it for the owner.
- **F3, MUST-FIX: no confirming round on 178122d14c.**
  - The record says the full round was "started and stopped when build 2 was parked". The round cited ran on
    `db0a2ebf70`. That object is not in this repository, so I could not check it, and it differs in the flag-settling
    code.
  - Only five guard and test targets ran on this commit.
  - The plan requires both corpus lanes, PCT and the focused round on the commit merged.
- **F4, SHOULD-FIX: the URL scan counts a name as read even where the substitution will not read the let** (a
  non-String value). On the test road this suppresses the let's evaluation (C2). Count a URL read only where it can be
  consumed, or say it is accepted.
- **F5, SHOULD-FIX: the checklist requires `Frames#inlineAgain` to be put to the user by name** (its test-runner
  implementation is a constant answer). It is not in `FOR-THE-USER.md`. The same goes for the two PENDING pins.
- **F6, SHOULD-FIX: `BodyDriver`'s `inlineAgain` javadoc ("a side reads each frame through the frame's own CTE ... a
  side pastes no frame's chain twice") is untrue.** `frame()` pastes an unplanned frame's chain (`f.plan()==null`, no
  batch, a non-relation frame without extent rows), and `inlineExecute` always pastes. `false` is correct only as
  "keep the base's single inlining for sides". Say that.
- **F7, SHOULD-FIX: frame chains and `activityLite` keep their own inliner set-ups** (unfiltered lets, no S427 check).
  The record's "every road" reading of the done criterion is not met for frames. Name them as out of scope, or bring
  them in.
- **F8, SHOULD-FIX: pin `ProductStatements` at 270,** so that the +44 "move" into `BodyPlanner` is held. Add a
  structural rule that `StepAfterInlining.checked` and the hooked `ofTestBody` have one caller.
- **F9, NOTE.**
  - `build-2.md` as committed IN 178122d14c's tree still describes the withdrawn refusals and the deleted
    third-inlining throw; the corrected text is in 38fde408.
  - The `CoreContractLedgerTest` comment names d0dd56e.
  - The forwarding decorators of `inlineAgain` are dead code.
  - The `urlParameters` regex scans whole `data:` payloads on every TREES walk.
  - 178122d14c does not depend on bbef3d82: it is its parent.

## Summary
- **What is real:** one preparation for statements, sides and helper roots; one S427 caller; one `inlineAgain`
  question. The product statement road is the base's sequence but for the URL names in the read set.
- **What is not:**
  - answers moved that the owner was not shown (lite's query door `${who}` -> `Ann`, the LetPlanner effect, the side
    flags);
  - a false "no new refusal" claim;
  - no round on this exact commit.

Not ready to merge until F1 to F3 are done.
