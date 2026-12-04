# Audit of build 2 (one preparation in the planner) -- worktree /home/user/ll-audit-b2 @ b0d79d0a, base bb6eb29c
Findings written as found.

## A. Product road, step for step (ProductStatements.prepared base:120-169 vs build:120-152 + BodyPlanner.inlined:224-259)
- env: base `made.withFeatures(featuresOf(made, statements))`; build `BodyPlanner.settled(made, statements)` (ProductStatements:136) and AGAIN inside inlined:227. featuresOf (BodyPlanner:94-104) is a union + Feature.answered (Feature.java:62-70: throws or returns the set as is): idempotent, same refusal at the same point (the first call). PlanEnv.withFeatures (PlanEnv:118-119) passes queryLets/planRows by reference, so the puts into inlined's env land in ProductStatements' env. SAME.
- inliner: base ofTestBody(specs, hook(recorder), testBody=!frame&&frames.ofATestBody()), inlineBody(stmts, mark, true); build identical args (ProductStatements:151, BodyPlanner:228-230). SAME.
- second inlining: base `recorder.again(body)` -> NEW Recorder(letPrefix,specs,env,rows,ownStamp,twice); build mutates the same recorder (ProgramFrames:308-327: forgetOwn, asCte+=twice, asked.clear, definitions.clear, ownStamp kept). Field-by-field equivalent (the constructor sets only those). Condition for a 2nd pass: twice non-empty, same. 3rd pass: Recorder answers false because asCte non-empty (308-311): the IllegalStateException at BodyPlanner:237-240 is unreachable for every implementer today. SAME.
- let filter: same list (last inliner's queryLets, order kept), same `put` for read lets then `putIfAbsent` for frames' consumed lets, same env. DIFFERENT ONLY IN `read`: FreeVars.ofBodyReadingTrees now adds JSON-URL template names (FreeVars:253-259). -> a product statement whose runtime JSON URL reads ${x} for a query let x now BINDS x (base: let unbound, URL sent as written). Product answer CAN move (a correction).
- check: StepAfterInlining.checked after the puts, before stampedCode/resolver, both. SAME position. One caller now (BodyPlanner:258).
- Reads: base froze recorder.reads() right after inlining; build reads it at ProductStatements:530-ish (after resolve, CrossStoreGuard, FramePlanner.renames). Nothing between holds the recorder (resolver gets env/specs only; renames reads ProgramFrames) -> no difference today; audit F's "freeze inside inlined" NOT done (order not by construction).
- Errors/order: new refusals in the resolver (JsonSourceFrame:65-75) fire in Phase H before Compiler.executesOn/CrossStoreGuard (ProductStatements:158-163): a query with an unbound ${name} AND another later error now reports the URL refusal first.
- Pre-existing, unchanged, noted: on the second inlining, inlineExecute registers activity rows under newStamp() (ownStamp already set, own==null) -- same on base.

## Inlined.lets: never read by any caller (dead record component).
## B. Test-runner roads
- (i) side lets: base inlinedSide put EVERY consumed let into env.plan().queryLets() (the body's shared map); build puts only the lets FreeVars.ofBodyReadingTrees reads (BodyPlanner:247-251), into the SAME shared map (env.queryLets() of settled(env.plan()) shares the map, PlanEnv:118-119). A later side/statement therefore no longer sees a let an earlier side merely consumed; every reader I found that takes a let by name reads a TypedVariable FreeVars sees (StoreResolver.letBound:99-101, SubQueryLift:76, TemporalFrame.letEnv only in a message :1335) or is now scanned (JSON URL). Frame chains still put their lets unfiltered (ExecuteChainAssembly:540 via FramePlanner:160/197), unchanged.
- (ii) by-name readers: URL template -> modelled + refused; plan lambda free parameter -> its reader (engineSql) deleted by build 3, moot; quantified unroll per-element let -> a read let is `put` (overwrites), so no stale value for any reader FreeVars sees. Residual mismatch: FreeVars treats a URL name shadowed by an enclosing lambda parameter as not free (FreeVars:255 `!bound.contains`), the substitution ignores scope (JsonSourceFrame:65) -> such a let is not bound and the query is refused as "no let of that name".
- (iii) fold: planHostSide (BodyDriver:711-725) now checks BEFORE the fold. A fold-accepted side holds only literals/vars/+/joinStrings/replace; noValueOfTheCores matches none -> no folded side can be refused. NEW before the fold too: featuresOf(env, letPrefix+value) via settled() (BodyPlanner:227) -- an unconsumed flag in ANY let of the prefix, read or not, is now refused on a side that folds or is never resolved (helperAssertRoot), where the base checked only the resolved side's flags (lowererFor:175). Same rule as the statement road; can move an error on legend-engine's door; not tested.
- (iv) inlineAgain: abstract (ResultEnvelopeSplice:145), no default. Implementers: ProgramFrames.Recorder (paste count, false on 2nd), BodyDriver.spliceHook (constant false, :516), shadowed/chainsOnly decorators (forward, :194, :646); tests: ReadThroughExecuteValuesTest (false), BodyRouterParityTest.Watching (observer, false). None in edge/compat. Third-pass throw unreachable.

## C. URL template
- One pattern: TypedFrom.URL_PARAMETER (TypedFrom:81) used by TypedFrom.urlParameters (:84-92, the scan, FreeVars:253-259) and JsonSourceFrame.substituteUrlParams (:57). CONFIRMED one pattern; NOT one scope rule (above).
- Refused: unbound name ("...no let of that name is in scope where the query runs: an unbound name is never sent as written"), bound to a non-TypedCString ("...bound to a value that is no String literal..."), both NotImplementedException.
- Product moves: (a) `${x}` with a query/program let x = String literal: base sent verbatim (scan blind) where the let was only reachable via the filter; now substituted -- answer moves (correction). (b) let bound to a non-literal (`'a'+'b'`, a parameter, an Integer): base verbatim, now REFUSED. (c) a data: URL whose payload contains a literal `${word}` and no such let: base sent, now REFUSED. (d) `${a.b}`, `${ x }`, `${x!'d'}`: not matched by \w+, still sent verbatim silently -- the "never sent as written" claim holds only for \w+ names. (e) function/lambda parameter names: never bound before, refused now.
- legend-engine (read by me, NOT by the author): StoreStreamReadingExecutionNodeContext.createUrl -> FreeMarkerExecutor.process(url, state) (in-memory store); FreeMarker 2.3.30 default handler rethrows on an undefined name ("Issue processing freemarker function") -> (c) and unbound (a) agree in kind (an error). But FreeMarker SUBSTITUTES any ConstantResult variable (numbers formatted "computer", computed Strings) and evaluates full expressions -> (b) and (d) differ from legend-engine. No register row in the diff. Gap.
- Widening also reaches every other caller of ofBodyReadingTrees: LetPlanner.unreadAsStatements:120 (test planner: an "unread" let read only by a URL now stays a let), GeneratorSplice:410, compat SqlTextAtTheDoor:210/341/376. Not mentioned by the brief; direction-correct.
- Perf: urlParameters() regex-scans every JSON URL (whole data: payloads) on every TREES walk; LetPlanner calls it per unread let over the tail (quadratic). Unmeasured.
- Secondary resolvers now refuse too: substituteUrlParams runs in EVERY resolver that meets the from (StoreResolver:3703). PlanAllocations.activityLite (:146-156) resolves a frame's chain with the statement env DURING inlining (Recorder.relationalActivitySql, ProgramFrames ~400), before the filtered puts (BodyPlanner:247-256): a read of `$r.activities` on a JSON-sourced frame whose URL reads a chain let now raises (activityOrNone catches only DialectCapability, :117-128) where the base returned a text with ${n}. Rare; untested.

## D. Hidden-switch checklist (main-code diff)
1. Interfaces/function types: NEW abstract member Frames#inlineAgain (ResultEnvelopeSplice:145). Implemented differently by the core program planner (ProgramFrames:308, by paste count) and the TEST RUNNER (BodyDriver:516, constant false). Not a door, edition, harness or edge difference; but the test runner's answer is a constant -- in effect "which frames am I". SpliceHook (AssertVerdicts:50) now extends Frames instead of the JDK BiFunction: JDK function-type mentions in main code 98 -> 83. No new function-typed field/param. -> report to the user by name; not a violation of the ruled seams.
2. Booleans/nullables: BodyPlanner.inlined(testBody, frameAnswered, @Nullable frames, @Nullable mark) (:224-226). testBody/frameAnswered MOVED from ProductStatements.inline (pre-existing, set by the program kind and the caller of prepare; side() hard-codes true/false); `frames == null` (:228-229, :233) new branch, null = no frames (base: null hook inside the inliner). No new flag set by a door/harness/edition.
3. instanceof of compat-only types: none (frameAnswered's TypedNativeCall/EXECUTE check moved verbatim).
4. "What am I"/do-nothing: BodyDriver's inlineAgain is a constant-answer implementation (see 1). No do-nothing object in place of a null.
5. Edition reads: none.
6. Name comparisons selecting behaviour: none new (NativeFn.Handle id compare moved). The URL pattern selects names to bind, not behaviour.
7. Catches/defaults: no new catch, no default arm. New throws: IllegalStateException third inlining (BodyPlanner:237-240, unreachable), two refusals (JsonSourceFrame:65-75), requireNonNull (:280). Ternary "rawHook == null ? null : hook(rawHook)" x3 in AssertVerdicts (1184, 1295, 1416): pass-through.
8. Guards: see E.

## E. Guards (stripped lines, my count with the ledger's rule)
- BodyPlanner 290 -> 335 (+45, PENDING marked), ProductStatements 313 -> 269 (-44, unpinned): the MOVE claim checks out, net +1.
- BodyDriver 490 -> 492 (+2, PENDING marked); AssertVerdicts 1184 -> 1181 (shrink, re-pinned).
- Unpinned growth elsewhere: ProgramFrames 245->252, ResultEnvelopeSplice 459->468, JsonSourceFrame 149->155, FreeVars 206->213, TypedFrom 72->83. The build adds ~40 stripped lines of main code net; "a move" is true of the two planner files only.
- CoreContractLedgerTest 1368->1367 and TEST_ONLY_DOORS 253->252: shrinks; the note says measured "against d0dd56e's lists", i.e. before the final merge of bb6eb29c -- must be the final tree's measure.
- PeRatchets own_corpus.matched 3405->3409: a floor rising (stricter), standing word.
- No rule loosened; no OneSeamLedgerTest/HookRuling row touched (Frames is not an edge/compat type).

## F. Tests
- TestDoorTest.theProductsSqlIsPinned_...: the program half bites on a lost 2nd inlining (no WITH frame_r). The query half (no let, no user call, no frame) exercises nothing of the preparation. Lives in test-runner's suite, not core's.
- JsonSourceUrlTemplateTest: 3 unit tests of substituteUrlParams; each bites. Nothing on the scan, the scope mismatch, non-\w forms, or a value holding `$`/`\`.
- BodyRouterParityTest.aJsonSourcesUrlTemplateIsBound...: the refused half bites (base: verbatim -> assert fails without "${m}"). The bound half bites on the scan only if the frame-run statement (TestKinds:392/403 -> ProductStatements) depends on the consumedLets filter -- likely, not verified by a run.
- aFoldedSideIsCheckedByTheRefusalAndRaisesNothing: passes with the check removed or after the fold; tests only "no false refusal on a literal side". The name over-claims.
- Watching (planned-once test): turns inlineAgain into an observer; acceptable in a test.
- NO test for: a side's own withFeatureFlags now settled (the brief's item, audit F's condition); the side let rule both ways; quantified-unroll per-element let; a product query with an unread let / an inlined user function pinned; the URL template on lite's own door (statement road).

## G. audit-spike-f conditions
- URL reads modelled or refused by name: CLOSED (both), with C's gaps.
- Plan parameters never bind: MOOT (engineSql deleted by build 3).
- Own copy of the map per side OR model the reads: ANSWERED (modelled; shared map kept).
- inlineAgain abstract; judges answer explicitly; decorators forward: CLOSED.
- Freeze Reads inside inlined: OPEN (read after resolve, ProductStatements return; harmless today).
- Stale names: CLOSED in code.
- Side feature flags settled the statement's way, measured, moves to the user: BUILT (BodyPlanner:227); no test; measurement not visible to me.
- Tests (1) moot, (2) partly (SQL pin), (3) OPEN, (4) CLOSED, (5) OPEN, (6) weak, (7) CLOSED in part.

## Verdict: READY WITH FIXES (product road equivalent but for the URL template; fixes and user items in the report)
