# The one-seam program's build 2: one preparation in the planner (2026-12-04)

Branch `claude/build-one-prep-f4703r`. Built on build 1's head (`a5542f5`), then merged with build 1's audit fixes
(`4f41c585e0`), build 4 (`d44b2afc`: the first tree with builds 1 and 4 together), the working branch at `4412a9e9`,
build 3 at `d0dd56e` (X, the plan generator's deletion; Z, the step after inlining deleted whole), the working branch at
`c7c00f1d97`, build 3's head `9bb12d0f` (Y, the generated files, its audit's fixes) and the working branch at `bb6eb29c`
(builds 4, 1 and 3). Build B was dropped; nothing of it is ported.

The confirming round is on `dfe748c969` against `bb6eb29c`: the two differ by build 2's 13 main files (+276 -177), its
tests and its guard rows alone. A measure taken on an earlier tree names it: `211df50ae2` against a local base,
`5facf176c2` (`d0dd56e` merged with the working branch at `c7c00f1d97`, never pushed), which differ the same way but for
the refusal's call (one line since build 3's audit, three before).

## The numbers

| Measure | Base `bb6eb29c` | Build 2 `dfe748c969` |
|---|---|---|
| Corpus, DuckDB (pass / fail / skipped) | 2,282 / 277 / 5 | 2,282 / 277 / 5 |
| Corpus, H2 | 2,153 / 412 / 5 | 2,153 / 412 / 5 |
| Rosters, failure messages, host judge ledger, statement origins | -- | identical on both lanes |
| SQL text moved (`211df50ae2` against `5facf176c2`, a temporary print) | `${firmName}` sent as written in 4 statement-road JSON source templates a lane (its 2 sides already `Apple`) | all 6 a lane `Apple`: `resultSourcing::testSourcingJsonResultToQueryWithParametersInUrl`, which passes on both |
| Calls into the step after inlining from outside its place | 5 at build 1's head (`prepared`, `stagedSide`, `helperAssertRoot`, `Seeds.ddlTexts`, `registerPlanRows`); 2 on build 2 before the merges | 0: the step is deleted (Z). Its refusal, `StepAfterInlining.checked(body)`, has ONE caller, `BodyPlanner.inlined` (on the base: 3, `ProductStatements.prepared`, `BodyPlanner.stagedSide`, `BodyDriver.helperAssertRoot`) |
| `OneSeamLedgerTest`, the first guard (hooks; call sites) | 25; 216 (29; 246 at build 1's head) | 25; 216 (Z's deletion of the step's hook took build 2's 6 -> 3) |
| The scoreboard (a spike, copied in for the measurement, never committed; `211df50ae2` against `5facf176c2`): calls into a hook from outside its place; hook types; flags; ways in | 174; 27; 24; 41 | 174; 27; 24; 41 (the same lines but for line numbers) |
| `JavaEvalLedgerTest` `BodyPlanner` | 290 | 335: a MOVE, the one preparation from `ProductStatements` (313 -> 269, unpinned), net +1. PENDING THE USER'S WORD |
| `SystemJavaEvalLedgerTest` `BodyDriver` / `AssertVerdicts` | 490 / 1,184 | 492 (+2, PENDING THE USER'S WORD) / 1,181 (-3) |
| `OneEqualityLedgerTest` (red by design until the user rules; ceiling 12,070) | 12,112 | 12,109: -3 against the base, +39 against the ceiling; not re-pinned |
| `CoreContractLedgerTest` count 9 / count 5's test-only doors | 1,368 / 253 | 1,367 / 252 |
| The product's SQL size pins (`cast_case_census`, `lean_sql_baseline`, `query_capture`, `lean_sql_corpus_duckdb`, `lean_sql_corpus_h2`) | red: 23, 38, 1, 560, 543 lines off the committed pins | red: the same lines at the same numbers -- build 2 moves none |
| `PeRatchets` `own_corpus.matched` | 3,405 | 3,409 (build 2's test models; UP, the user's standing word) |
| Main code, stripped code lines (the ledger's count) | 5,555 | 5,593 (+38) |

The round on `dfe748c969`:
- PCT channels A and B on DuckDB and H2 (`//pct:pct_duckdb`, `//pct:pct_h2`, `//pct:pct_channel_b`,
  `//pct:pct_channel_b_h2`): green. On `211df50ae2`: the same, 27 of 27, and Postgres channel A (`//pct:pct_postgres`,
  through `tools/postgres/as_unprivileged.sh ubuntu`): 5 of 5 green.
- `//core:core_tests`: green.
- The guard targets: `//core:guardrails`, `//core:guardrails_edge`, `//core:census`, `//test-runner:guardrails` green;
  `//compatibility/test-runner:guardrails` green but `OneEqualityLedgerTest` (by design).
- The focused round (42 targets): green but the size pins and the corpus roster verdicts, red on the base alike.
- `//:generated`: green but `//spec:update_ratchets_test`, red on the base alike (the implementation table's counts that
  the working branch's two walls move: re-pinned at the landing, not here).
- `testAdjustDateTranslationInMappingAndQuery`, both lanes, base and build alike: S427's refusal ("legend-engine's
  plan-text functions (toSQLString, ...) are not a user's to call ..."). The vector rule is not ported.
- Commit Y (lite's edition refuses `executionPlan` where it is typed): nothing of build 2 depends on it.

## What went with the step, and what the one preparation is now

- **Went (about 29 stripped code lines of build 2's own):** build 2's way of handing each DDL element to the step,
  `TestKinds.ddlTexts` and `Seeds.ddlText` (20; build 3's `Seeds.ddlTexts` reads the literals the door wrote); the
  recorder's reads frozen before the step (7: `ProgramFrames.Recorder`'s frozen list, its refusal of an early read, its
  two adds); the two-form record (`Inlined#written` beside `#body`, 1; the host judge's fold reads the one form); the
  step's call in `BodyPlanner.inlined`, the refusal in its place (1). The folded-side test is re-pointed at the refusal
  that is left (`aFoldedSideIsCheckedByTheRefusalAndRaisesNothing`). The merge with Z (`cb4352ff48`) and the removal
  (`e341d1f720`, 24 lines in, 32 out with comments) are separate commits.
- **The one preparation now:** `BodyPlanner.inlined` is ONE inliner set-up for a statement, an assert's side and a
  helper's root, its frames asked after each inlining whether to inline once more (twice at most); ONE let rule (a
  consumed let enters the environment only where the inlined body reads it, a JSON source URL's `${name}` included), a
  side's feature flags settled the statement's way; then the body checked once by the planner's refusal
  (`StepAfterInlining.checked(body)`, register S427, each statement with the lets before it), which answers nothing in
  place, so the body has one form, the one the host judge's fold and the resolver both read.
- **Other throws of the same sentence** (`StepAfterInlining.refusal()`), none a way into a preparation: the base's check
  of a prepared root (`BodyPlanner.prepare`), the product's upstream-plans object (`testplan.NoUpstreamPlans`) and build
  3's refusal of a DDL call left in an element (`Seeds.ddlTexts`).

## What was built

1. One preparation, `BodyPlanner.inlined` (spike F): a statement's set-up (`ProductStatements.inline`) and a side's
   (`inlinedSide`) were two.
2. A side's feature flags settled the statement's way (`BodyPlanner.settled`).
3. The let rule for sides (a side kept every let its inliner consumed, read or not); a JSON source URL's template names
   read by the free-variable scan (`TypedFrom.urlParameters`, `FreeVars`); an unbound `${name}`, or one bound to no
   String literal, refused by name (`JsonSourceFrame.substituteUrlParams`; written into the URL as it stood until then).
4. `Frames.inlineAgain` abstract: the program's recorder answers it (its second recorder, `again`, is gone), the judges'
   hook answers no, the two decorators forward it. The judges' hook is the frames type itself (`AssertVerdicts.SpliceHook`,
   a `BiFunction` subinterface until then); build 1's planned-once test (`8ac5258`) built it as a lambda and now uses a
   test-local frames class (`BodyRouterParityTest.Watching`), its three claims unchanged.
5. The two-form fold: needed while the step stood (the fold read the side as the inliner left it, never a text the step
   answered); gone with the step.
6. Tests, each shown to fail with its fix removed (on `211df50ae2`, each mutation reverted after its run; the four
   mutated sites are unchanged since):
   - no second inlining (`ProgramFrames.Recorder#inlineAgain` answering no at once): `TestDoorTest`'s
     `theProductsSqlIsPinned_aQueryAndAProgramReadingAFrameTwice` and `aFrameReadTwiceInAStatementIsItsCteAndReadOncePasted` fail;
   - the let rule reading no graph-tree argument (`FreeVars.ofBody` in `BodyPlanner.inlined`):
     `BodyRouterParityTest#graphFramePrograms` fails on both backends;
   - an unbound or non-literal name written as it stood (`JsonSourceFrame`): `JsonSourceUrlTemplateTest`'s two refusals
     and the parity test's refused half fail;
   - the scan reading no URL name (`FreeVars`): the parity test's bound half fails (its let dropped, then refused).
   - The SQL pins (`TestDoorTest`) and the folded side passed on build 1's head too (run before the merges): they pin
     what is kept.
   - (3a), a dissolved let named like a plan parameter, cannot be written: `toSQLString` takes no parametrized lambda,
     a parametrized `executionPlan` is refused, and since X and Z every plan text and handle but the plan an execute runs
     is refused by S427's sentence at planning, so no side reaches a plan parameter.
   - (5), a quantified unroll's element let read by a later side, cannot be written: the unroll writes no let (it
     substitutes the element into the side; F2 counted none on either lane), so there is no binding to go stale.
7. The vector rule: not ported (above).

## The hidden-switch checklist (the whole main-code diff: 13 files, +276 -177)

1. **Interfaces, function-typed fields or parameters:** none new. `AssertVerdicts.SpliceHook` (it existed) is retyped
   from a `BiFunction` subinterface to the frames type; the `BiFunction` hook parameters of `BodyPlanner.inlinedSide`,
   `sideBody` and the test planner's sides are gone. One abstract member on an existing interface,
   `ResultEnvelopeSplice.Frames#inlineAgain`: implemented by the program's recorder (core), answered no by the judges'
   hook (test runner), forwarded by the two decorators; no door, harness or edge class implements it. `OneSeamLedgerTest`
   does not count `Frames` as a hook, and passes.
2. **Booleans, enums or nullables code branches on:** none new. `testBody` and `frameAnswered` moved unchanged from
   `ProductStatements.inline` (the program's kind, not who is asking); `frames` nullable as the base's hook was; the
   recorder's `asCte` (first or second inlining) is its own state, set by nothing outside it. No door or edition sets one.
3. **instanceof of a compatibility-only type:** none (`TypedFrom`, `TypedCString`, `TypedNativeCall`: core types).
4. **A "what am I" method:** none. `inlineAgain` asks about the body just inlined; the judges' no is the protocol's
   answer for frames read by reference (they paste no frame).
5. **A do-nothing object or default:** none added. `inlineAgain` is abstract so that no default answers for an
   implementation; the judges' explicit no is a real answer (above).
6. **A name comparison that selects behaviour:** none.
7. **A catch that continues on another path:** none. One silent path removed (an unbound URL template name written as
   it stood); one new throw (a third inlining).
8. **Guard rows:** below.

## Guard rows touched (each with its dated note)

- Build 2's own: `JavaEvalLedgerTest` `BodyPlanner` 290 -> 335 (PENDING); `SystemJavaEvalLedgerTest` `BodyDriver` 490 ->
  492 (PENDING) and `AssertVerdicts` 1,184 -> 1,181; `CoreContractLedgerTest` 1,368 -> 1,367 and 253 -> 252;
  `PeRatchets` `own_corpus.matched` 3,405 -> 3,409 (UP, the user's standing word, "parser bumps are always okay").
- Merge resolutions, not build 2's own (measured on the merged trees, both builds' notes kept): `CoreContractLedgerTest`
  (builds 1 and 4; the working branch's resolution taken at `4412a9e9`); `SystemJavaEvalLedgerTest` `SqlTextAtTheDoor` 864
  (build 3's 796 and build 1's 865, PENDING as build 1's; the working branch's notes taken at `9bb12d0f`);
  `HookRulingsAgreeTest` (`RULED_NOT_HOOKS` empty, both pinned non-hooks deleted; the cross-check's planted non-hook
  names `planner.BodyPlanner`, an existing class; no absent-on-purpose name added); `PeRatchets` (build 3's two moves
  kept under build 2's).
- Not moved: `OneEqualityLedgerTest` (by design).

## Pending the user's word

1. `BodyPlanner` 290 -> 335: a move; with `ProductStatements` 313 -> 269 the net is +1.
2. `BodyDriver` 490 -> 492: the judges' frames answer `inlineAgain` explicitly (+4), the hook parameters one line each
   (-3), the hook built as the frames type (-1), three sides through the one preparation (+2).
3. The moved SQL text, `${firmName}` -> `Apple` (above): a template's name now read where its let is.
4. The new refusal by name of a JSON source URL template's unbound `${name}`, or one bound to no String literal (until
   now sent as written). Whether legend-engine answers the same was not read: if it differs, a register row.
5. The comparison code 12,112 -> 12,109 (-3), under `OneEqualityLedgerTest`'s ruling.

## Not run

- Channel B on Postgres; the other server and cloud database lanes; `//gates:local`; CI (no pull request; the branch is
  pushed).
- On `dfe748c969` itself: Postgres, the scoreboard, the `${firmName}` print and the bites (each on `211df50ae2`, above).
- The corpus's SQL-characters census: build 1's audit removed the line that printed it, so the `${firmName}` move was
  read with a temporary print (`JsonSourceFrame.substituteUrlParams`, before its `out.put`, in the build tree only,
  reverted after the run) and the narrow runner (`//spec:corpus_one`) on both trees.
- Build 3's follow-up commit (texts, tests, one refusal's sentence) and anything after `bb6eb29c`.
