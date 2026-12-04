# The one-seam program's build 2: one preparation in the planner (2026-12-04)

Branch `claude/build-one-prep-f4703r`. Built on build 1's head (`a5542f5`), then merged with build 1's audit fixes
(`4f41c585e0`), build 4 (`d44b2afc`: the first tree with builds 1 and 4 together), the working branch at `4412a9e9`,
build 3 at `d0dd56e` (X, the plan generator's deletion; Z, the step after inlining deleted whole), the working branch at
`c7c00f1d97`, build 3's head `9bb12d0f` (Y, the generated files, its audit's fixes) and the working branch at `bb6eb29c`
(builds 4, 1 and 3). Build B was dropped; nothing of it is ported.

**The audit (READY WITH FIXES, items 1 to 7) is answered by `178122d14c`** (below, "The audit's fixes"), against
`bb6eb29c`: the two differ by build 2's 13 main files (+276 -175), its tests and its guard rows alone. Its confirming
round ran on `db0a2ebf70`, the same code but three fixes its guards found: a side's flags settled by the statement's
own settle (one `Feature.answered` call, `EditionReadsLedgerTest`), an ordered copy of them (`NoSaltedIterationOrderTest`)
and the parser ratchet's rise (3,409 -> 3,412). Those were checked on `178122d14c`'s tree by the five guard targets,
`//parser-equivalence:update_ratchets_test`, `//core:core_tests_planner`, `//core:core_tests_integration`,
`//compatibility/test-runner:tests` and `//test-runner:runner_tests_testplan` (green but `OneEqualityLedgerTest`, by
design); the full round on `178122d14c` was started and stopped when build 2 was parked (the orchestrator, 2026-12-04:
the program goes one piece at a time, build 2 next after the landing of builds 1, 3 and 4; it is measured again on that
base). The URL template
rule, which refuses and differs from legend-engine, is the commit after it, with a record of its own
(`build-2-url-template.md`), waiting for the user's word. The first confirming round, before the audit, was on
`dfe748c969` against `bb6eb29c` (13 main files, +276 -177). A measure taken on an earlier tree names it: `211df50ae2` against a local base,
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

On `db0a2ebf70` (the audit's fixes before the three found by its guards), against `bb6eb29c`:

| Measure | Base `bb6eb29c` | Build 2 `db0a2ebf70` |
|---|---|---|
| Corpus, DuckDB / H2 (pass / fail / skipped) | 2,282 / 277 / 5; 2,153 / 412 / 5 | the same |
| Rosters, failure messages, host judge ledger, statement origins, SQL census | -- | identical on both lanes |
| PCT channels A and B on DuckDB and H2 | 26 of 26 green | 26 of 26 green |
| `//core:core_tests` | 23 of 23 | 23 of 23 |
| `JavaEvalLedgerTest` `BodyPlanner` | 290 | 334 (PENDING THE USER'S WORD; the pin 335 -> 334, a shrink) |
| `SystemJavaEvalLedgerTest` `BodyDriver` / `AssertVerdicts` | 490 / 1,184 | 492 (PENDING) / 1,181 |
| `OneSeamLedgerTest` (hooks; call sites) | 25; 216 | 25; 216 |
| `CoreContractLedgerTest` count 9 / count 5 (measured on this tree, the pins exact) | 1,368 / 253 | 1,367 / 252 |
| `OneEqualityLedgerTest` (red by design; ceiling 12,070) | 12,112 | 12,109 |
| The product's SQL size pins (five targets) | red: 23, 38, 1, 560, 543 lines off | red: the same lines |
| `PeRatchets` `own_corpus.matched` | 3,405 | 3,412 on `178122d14c` (the audit's test models; UP, the user's standing word) |
| Main code, stripped code lines over the 13 files | 5,555 | 5,576 (+21) |

The round on `dfe748c969`, before the audit:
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
  that is left (`aFoldedSideIsCheckedByTheRefusalAndRaisesNothing`; renamed by the audit for what it tests, item 4 below). The merge with Z (`cb4352ff48`) and the removal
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
   The audit's item 1 took the two refusals out of build 2 into the URL template rule's commit: build 2 sends them as
   the base does (below).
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

## The audit's fixes (READY WITH FIXES, items 1 to 7; 2026-12-04)

Answered by two commits, split on the orchestrator's word the same day: `178122d14c`, build 2's own (this record), and the
URL template rule, which refuses and differs from legend-engine and so waits for the user's word on its register row
(its own record, `build-2-url-template.md`; one revert takes it out).

1. **The URL template, the part the let rule itself brings** (`compiler.spec.typed.TypedFrom`, `FreeVars`,
   `resolver.JsonSourceFrame`). The free-variable scan reads a JSON source URL's names with ONE pattern
   (`TypedFrom.URL_PARAMETER`, the base's `${name}`, the substitution's too) and ONE scope rule (the query's top-level
   lets, whatever lambda the template stands in: the bound-name filter the scan had is gone), so a let only a URL reads
   is kept for the resolver, and a name bound by a let to a String literal is substituted, as the base's substitution
   meant. Everything else is as on the base, sent as written, and pinned by a test each so that the rule's commit shows
   exactly what it moves: a name no let binds, a let bound to anything but a String (an Integer, a Boolean, a Float),
   every template that is not `${name}` (spaces about a name, `${a.b}`, `${x!'d'}`, an unclosed `${`, `#{...}`,
   FreeMarker's directives), and a runtime element's template, bound or not (`JsonSourceUrlTemplateTest`,
   `JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorReadsTheQuerysLet`,
   `BodyRouterParityTest#aJsonSourcesUrlTemplateIsBoundOnASideAndAnUnboundNameSentAsWritten`). A `$` that opens no
   `${` is text (`$5 $${firmName}` is `$5 $Apple`), and a payload's own `${firmName}` is a template (the let's value).
   The pre-audit build 2's two refusals (an unbound name, a let bound to no String) are withdrawn into the rule's
   commit. The answers this moves: on both corpus lanes none (rosters, failure messages, the host judge's ledger, statement origins and
   the SQL census identical); the SQL text of `resultSourcing::testSourcingJsonResultToQueryWithParametersInUrl`'s
   statement-road JSON sources, `${firmName}` -> `Apple` (read with a temporary print on `211df50ae2`, above; the test
   passes either way); PCT none. On lite's own query door, one product answer, run on `bb6eb29c`: a connection built in
   the query reading `${who}` under `let who = 'Ann'` answered `${who} Smith` and now answers `Ann Smith` -- the base's
   own substitution, whose let the scan never kept.
2. **Error order.** No new refusal in this commit: every error is raised where and in the order the base raises it.
   (The rule's commit refuses where the base read the URL, before the runtime is decided and the cross-store check,
   and pins the one order it moves.)
3. **A side's feature flags.** A side's flags are the flags its statements carry as written (its own, its lets', the
   frame's and the environment's: the statement's rule), carried on the prepared side (`BodyPlanner.Inlined#flags`)
   and settled ONLY where the side is resolved (`BodyPlanner.resolvedSide`): a side that folds, or a helper's root,
   is prepared and never resolved, so a flag nothing consumes refuses nothing there. Tests (`OnePreparationTest`):
   `aSidesOwnFlagAppliesWhereItIsResolved` (a side whose own `withFeatureFlags` applies: carried, refused by name where
   resolved) and `aSidesFlagsAreSettledWhereItIsResolvedAndOnlyThere` (a flag on a let the side does not read: preparing
   refuses nothing; resolving refuses it by name, as a statement's unread let's flag does).
4. **Tests that did not bite, or were missing:**
   - `aFoldedSideIsCheckedByTheRefusalAndRaisesNothing` renamed for what it tests,
     `BodyRouterParityTest#aLiteralSideIsComputedInTheVerdictBatchAndJudgedAsWritten`: a literal side is computed in
     the verdict batch (its `concat('a', 'b')`) and judged as written. (The refusal after inlining has nothing to refuse
     there; the side is not folded: the batch computes it, the host judge compares.)
   - The SQL pins, now through the preparation: `TestDoorTest#theProductsSqlIsPinned_anInlinedFunctionAndAnUnreadLet`
     (a product query calling a user function, inlined; one with a let named like the filter's parameter, unread).
   - The let rule both ways: `OnePreparationTest#aLetTheSideNoLongerReadsIsNotKeptForTheResolver` (not kept) and
     `#aUrlTemplateReadsTheQuerysTopLevelLetWhateverLambdaItStandsIn` (kept, read only by a URL inside a lambda whose
     parameter has its name); with `BodyRouterParityTest#graphFramePrograms` and the side's URL test (kept, read
     through a graph tree and a URL).
   - A let read by name in a quantified unroll: `BodyRouterParityTest#aLetReadInAQuantifiedAssertIsKept`
     (`['Acme', 'Abc']->forAll(n | assertEquals(true, $n->startsWith($k)))`, the verdict `$k`'s).
   - The URL template on lite's own query door: `JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorReadsTheQuerysLet`.
   - The refusal after inlining at a side: `BodyRouterParityTest#aSidesNestedPlanTextIsRefusedByThePreparation`.
   - Each shown to fail with its fix removed: on `178122d14c` (the audit's code before the
     split was the same at each site: `6b3a6de187`), each fix removed by a temporary mutation in the build tree only,
     reverted after its run, never committed:
     - no refusal after inlining (`BodyPlanner.inlined` returns the body unchecked): `aSidesNestedPlanTextIsRefusedByThePreparation`
       fails on both backends (the side reaches the lowering: "no scalar lowering registered for ... toSQLString");
     - every consumed let kept: `aLetTheSideNoLongerReadsIsNotKeptForTheResolver` fails (`f` kept). The SQL pin with an
       unread let does NOT move under it: keeping that let changes nothing in that query's SQL, so the pin pins the
       preparation's output and the let rule's bite is the planner test's;
     - a side's flags settled where it is prepared: `aSidesFlagsAreSettledWhereItIsResolvedAndOnlyThere` and
       `aSidesOwnFlagAppliesWhereItIsResolved` fail (refused at preparation);
     - a side's own flags not carried (`carried` without the statements' own flags): both flag tests fail (`[]`);
     - a URL template's name hidden by a lambda's parameter of its name (the bound filter the scan had):
       `aUrlTemplateReadsTheQuerysTopLevelLetWhateverLambdaItStandsIn` fails;
     - no consumed let kept: the URL scope test, the lite-door test (`${who} Smith` where `Ann Smith` is expected) and
       `graphFramePrograms` (both backends) fail. `aLetReadInAQuantifiedAssertIsKept` does NOT fail under it: the unroll
       binds the element and the caller's lets into the side, which the inliner dissolves, so no let is left to keep; it
       pins the verdict. The side's URL test does not fail either: its let is the frame's (`framesLets`), not the
       statement's.
     - The literal side's test and the SQL pins pin answers; the base-behaviour pins of the URL (`JsonSourceUrlTemplateTest`,
       the lite door's unbound and runtime-element halves) are what the rule's commit moves.
5. **`Frames#inlineAgain`:** asked once, after the first inlining; its javadoc (and the judges' answer's in
   `BodyDriver`) says in the product's terms what the no means: a side reads each frame through the frame's own CTE,
   planned once, so it pastes no frame twice. The third-inlining throw is deleted: the frames are not asked again.
6. **The recorder's reads** are read where the inlining ends, right after `BodyPlanner.inlined` returns and before the
   resolver (`ProductStatements.prepared`); `inlined` itself takes any frames (a side's read nothing), so it returns
   none, rather than a new member on `Frames` for one caller. `Inlined.lets` is deleted (the record is the body, the
   flags and the environment).
7. **Pins,** measured on the commit against `bb6eb29c` (stripped code lines, the ledgers' count).
   - Pinned: `BodyPlanner` 290 -> 334 (the pin 335 -> 334, a shrink, dated; PENDING THE USER'S WORD for the move),
     `BodyDriver` 490 -> 492 (PENDING), `AssertVerdicts` 1,184 -> 1,181.
   - **Grown with no pin, +24 in all:** `TypedFrom` +11 (the one pattern and the names a URL reads),
     `ResultEnvelopeSplice` +9 (`Frames#inlineAgain` and its forwarding), `FreeVars` +3 (a URL's names read),
     `ProgramFrames` +1. Shrunk with no pin: `ProductStatements` -43 (its preparation moved to `BodyPlanner`),
     `JudgePlans` -2, `JsonSourceFrame` -1. Main code over the 13 files: +21.
   - `CoreContractLedgerTest`, measured on this tree: 1,367 / 252, its pins exact (build 2's -1 / -1 against the base;
     the audit moved neither).

Found while writing the lite-door test, not build 2's: a runtime element's JSON connection is written into every
mapping its runtime lists (`MappingClosures.withJsonIdentitySets`), for every query, whatever runtime the query runs on;
a connection the query builds for the same class is then not read (the class is mapped). The test gives the
query-built case a runtime element with no JSON connection of its own.

## The hidden-switch checklist (the whole main-code diff against `bb6eb29c`: 13 files, +276 -175)

1. **Interfaces, function-typed fields or parameters:** none new. `AssertVerdicts.SpliceHook` (it existed) is retyped
   from a `BiFunction` subinterface to the frames type; the `BiFunction` hook parameters of `BodyPlanner.inlinedSide`,
   `sideBody` and the test planner's sides are gone. One abstract member on an existing interface,
   `ResultEnvelopeSplice.Frames#inlineAgain`: implemented by the program's recorder (core), answered no by the judges'
   hook (test runner), forwarded by the two decorators; no door, harness or edge class implements it. `OneSeamLedgerTest`
   does not count `Frames` as a hook, and passes.
2. **Booleans, enums or nullables code branches on:** none new. `testBody` and `frameAnswered` moved unchanged from
   `ProductStatements.inline` (the program's kind, not who is asking); `frames` nullable as the base's hook was. The
   recorder's `asCte` constructor argument and `ownStamp` are gone (the audit's item 5). No door or edition sets one.
3. **instanceof of a compatibility-only type:** none (`TypedFrom`, `TypedCString`, `TypedNativeCall`: core types).
4. **A "what am I" method:** none. `inlineAgain` asks about the body just inlined; the judges' no is the protocol's
   answer for frames read by reference (they paste no frame).
5. **A do-nothing object or default:** none added. `inlineAgain` is abstract so that no default answers for an
   implementation; the judges' explicit no is a real answer (above).
6. **A name comparison that selects behaviour:** none.
7. **A catch that continues on another path:** none, and no new throw: the third-inlining throw is deleted (the frames
   are asked once). A side's flags are settled by the statement's own settle (`BodyPlanner.settled`, the one place the
   flags are read, `featuresOf`), so `Feature.answered` keeps its one call (`EditionReadsLedgerTest`).
8. **Guard rows:** below.

## Guard rows touched (each with its dated note)

- Build 2's own: `JavaEvalLedgerTest` `BodyPlanner` 290 -> 335 (PENDING), then 335 -> 334 (the audit, a shrink);
  `SystemJavaEvalLedgerTest` `BodyDriver` 490 -> 492 (PENDING) and `AssertVerdicts` 1,184 -> 1,181;
  `CoreContractLedgerTest` 1,368 -> 1,367 and 253 -> 252 (re-measured on `178122d14c`: unchanged by the audit);
  `PeRatchets` `own_corpus.matched` 3,405 -> 3,409, then 3,409 -> 3,412 (the audit's test models; UP, the user's
  standing word, "parser bumps are always okay").
- Merge resolutions, not build 2's own (measured on the merged trees, both builds' notes kept): `CoreContractLedgerTest`
  (builds 1 and 4; the working branch's resolution taken at `4412a9e9`); `SystemJavaEvalLedgerTest` `SqlTextAtTheDoor` 864
  (build 3's 796 and build 1's 865, PENDING as build 1's; the working branch's notes taken at `9bb12d0f`);
  `HookRulingsAgreeTest` (`RULED_NOT_HOOKS` empty, both pinned non-hooks deleted; the cross-check's planted non-hook
  names `planner.BodyPlanner`, an existing class; no absent-on-purpose name added); `PeRatchets` (build 3's two moves
  kept under build 2's).
- Not moved: `OneEqualityLedgerTest` (by design).

## Rulings asked of the user

Two, and nothing else is left open by build 2 itself (the URL template rule's register row is its own commit's, in
`build-2-url-template.md`):

1. **`JavaEvalLedgerTest` `BodyPlanner` 290 -> 334**: a MOVE, the planner's one preparation from `ProductStatements`
   (313 -> 270, unpinned); the two files net +1.
2. **`SystemJavaEvalLedgerTest` `BodyDriver` 490 -> 492**: the judges' frames answer `inlineAgain` explicitly (+4), the
   hook parameters one line each (-3), the hook built as the frames type (-1), three sides through the one preparation
   (+2).

(`OneEqualityLedgerTest`'s comparison code, 12,112 -> 12,109, stays under that ledger's own ruling, red by design and not
re-pinned.)

## Not run

- Channel B on Postgres; the other server and cloud database lanes; `//gates:local`; CI (no pull request; the branch is
  pushed).
- The full round on `178122d14c` itself (stopped at the park; above).
- On `dfe748c969` itself: Postgres, the scoreboard, the `${firmName}` print and the bites (each on `211df50ae2`, above).
- The corpus's SQL-characters census: build 1's audit removed the line that printed it, so the `${firmName}` move was
  read with a temporary print (`JsonSourceFrame.substituteUrlParams`, before its `out.put`, in the build tree only,
  reverted after the run) and the narrow runner (`//spec:corpus_one`) on both trees.
- Build 3's follow-up commit (texts, tests, one refusal's sentence) and anything after `bb6eb29c`.
- `//parser-equivalence:parser_parity` (no round runs it): run on `178122d14c`'s fixups and on `bb6eb29c`, red on both
  alike, build 2's neither -- the own corpus's `PURE-DIALECT-generics` 17 -> 19 and two snippets of
  `core/src/test/java/com/legend/edge/EditionRowsTest.java` outside a marked extension host.
