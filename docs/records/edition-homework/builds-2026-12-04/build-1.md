# Build 1 of the one-seam program: the SQL-text assert in its final form (2026-12-04)

Branch `claude/build-sqltext-f4703r`, from `claude/c07-wip-z7trsb` at 2a4d5ed. Commits: c79354c (stage 1), a5542f5
(stages 2 and 3), 2eca1c7 (stage 4: the focused round's test fixes), 973d66d (the record at stage 4), 4f41c58 (the
independent audit's eleven fixes), 71908c3 (three defects the fixed tree's lanes found in those fixes, the last guard
rows, the numbers on the fixed tree), 62546aa (the second audit's six items), 174a3eb (build 4 merged), the
record's commit (the numbers on the merged tree), and the commit that adds the section below (the third audit's six items). The plan is `../one-edition-BUILD-PLAN-2026-12-04.md`;
the orchestrator's GO added amendments 1 to 7, quoted where they apply. Sections after "Before the audit" are the
stage-4 record, kept as it was measured, each statement the fixes changed marked where it stands.

## After the third audit: its six items (the commit that adds this section)

The orchestrator's third audit read 62546aa and the merge. Its six items, each answered in one new commit; then the
guard targets, compatibility's and the runner's tests, and both corpus lanes once.

| Measure | On the merged tree (36f7cde) | After the third audit's items |
|---|---|---|
| Corpus, DuckDB / H2: pass / fail | 2,287 / 270; 2,158 / 405 | 2,287 / 270; 2,158 / 405: the same; the same six lane targets red as on the merged tree (the generated rosters against the base's committed ones: the build's ten up and one down, never edited) |
| Failure messages that differ, test for test | | 0 on each lane: every failing test and its message identical to the merged tree's |
| SQL-text asserts unclaimed, by reason | 120 a lane | 121 a lane: `no shape the door claims: assert` 25 -> 26, every other reason the same (item 1 below) |
| Nodes the door writes | 1,774 a lane | 1,774 a lane, the same |
| Guard targets, compatibility's and the runner's tests | | `//core:guardrails`, `//core:census`, `//test-runner:guardrails` green; `//compatibility/test-runner:guardrails` red on the comparison ledger alone (12,112, unchanged, the user's); `//compatibility/test-runner:tests` and `:tests_as_legend_engine` green; `//test-runner:runner_tests` (11 targets) green |

1. **The map unroll's count.** A reason is counted only for an assert that reads SQL text (as the top level asks it,
   `SqlTextVerdicts.readsSqlText`, through the lets before it and the lambda's or the element's own): an element with
   a let of its own was counted whatever its assert read. An element that reads SQL text and whose route names no
   reason, a lambda the door cannot unroll (a statement before its last that is no let) and a list it cannot (no
   literal elements) now take the top level's bucket, `no shape the door claims: <name>` (one function, `noShape`,
   for both levels). An empty list runs no assert and is not counted. One count a map statement, as one a top-level
   statement. Measured: one such element a lane, an `assert` that reads SQL text in a map the door could not claim,
   left uncounted until now (the census's `no shape the door claims: assert` 25 -> 26); no lambda or list the door
   cannot unroll reads SQL text in the corpus, and no element with a let of its own (the count it made was never
   non-zero here).
2. **The let rule's two halves.** "Read" is asked the same two ways before and after the rewrite: the typed tree's
   reads, and the SOURCE's readers (`sourceReaders`: for each let, the source statements after it that read it until a
   source let binds its name again, each as the typed statement it stands for; lets pair by name and occurrence, the
   other statements one for one, since the typer parks a deferred let and lifts an island's lets). Read before: a let
   has a reader. Still read after: one of its readers is a statement the door did not replace and has not dropped. A
   source statement no typed statement stands for (a parked let; every reader where the statements do not pair)
   counts as a reader always: the door drops only what a read shows it may. The door's verbatim copy of
   `LetPlanner.readInSource` is gone: `sourceReaders` is its per-reader form ("has a reader" is exactly its answer),
   and both javadocs say so. I TOUCHED THE PLANNER for this, a javadoc line in `LetPlanner.readInSource` naming the
   restatement, nothing else: telling you, as asked. Test:
   `BodyRouterParityTest.theDoorKeepsALetAStatementItLeftReadsInTheSourceAlone` (a let-bound mapping read by a
   `from()` the door leaves; the typer adopts the mapping, so the typed statement reads no `$m`; the let stays, where
   until now it was dropped).
3. **The count's home.** Kept in the core's census, PENDING THE USER'S WORD (`Census#incKeyed`, one contract member).
   `TestCensus` counts a closed list of keys and holds one list, the fused verdict's fallbacks: a count by an open set
   of reasons would be a member of its own there. The test plan's `VerdictCensus.sqlRoute` counts by key, but it also
   sets the flag its run reads (`CHANNEL_SEEN`, which `sqlRaised` reads) and words its row as an assert judged by a
   route with no byte channel: counting the door's reasons through it would write a flag the run reads, and misname
   the count. Said in the door's javadoc.
4. **Labels.** `SqlTextVerdicts` 317 -> 312 is a MOVE in part: `lookThroughPlanProducer` (5 stripped lines) deleted,
   its two calls written in the door's `planText` reading `lookThrough`'s producer (+2) and its reason (+3); the
   move's net across the two files -3. The two static-state rows (`UNCLAIMED`, `WHY`) are a MOVE into the core census's
   keyed family, not a shrink. The stale "null" javadocs of `unrolledOrNull`, `judgedOrNull`, `frameOf` and
   `helperFrame` say what each returns now. The record's own line saying "a shrink" for both is corrected below.
5. **Tests through `EdgeJudgedPlans.plan`.** `BodyRouterParityTest.theDoorsNodePlannedThroughTheTestPlanner`, on a
   node the door wrote: planned once end to end (the planner's hook sees the carried side's nodes when the node is
   planned and none when the step's sides are planned from the asks it handed on, `HostSides.plan`; were the planned
   side not handed on, that planning would see them again); and an unlisted planning failure of the test's own class
   (no JDK class), thrown from the hook on the carried side, raises from `EdgeJudgedPlans.plan` as itself.
6. **Once a body.** A test body is admitted, and so read by the door, ONCE: `PureTestRunner` types and admits it at one
   place (line 303, "typed and admitted ONCE", 2026-12-01), states its facts from that query and hands the same query
   to `judge`, which plans it (line 365); nothing else in the runner admits a test body. A package's setup functions
   are admitted where they run (line 237): on a shared session once a package, on a private one once a test, so a
   setup holding an SQL-text assert would be counted once each time it runs. The corpus's setups hold none. Nothing
   mechanical holds the once: it is the runner's structure, not a guard.

7. **The door's `nonExecutable` (the orchestrator's item 7, found by the new guard's measure of flags carried as
   data): measured, NOT changed; the user's.** `planText` copies the frame (or none) with legend-engine's
   `nonExecutable` post-processor set when the producer is `toNonExecutableSQLString`, and wraps our rows query in a
   `from` over that copy. (a) The planner then applies one IR pass, `SqlPostProcessors.nonExecutable`, where a side's
   or statement's SQL is post-processed (`BodyPlanner.lowerAndPrepare`, `ProductStatements.postProcessed`): every
   SELECT gets `AND 1 = 2`, so it returns no rows; and `ProductStatements.storeWrite` refuses a store write under it,
   by name. (b) One corpus body reaches the door's setter, `testNonExecutableSQLString`, the corpus's only call of
   the function. legend-engine defines it as `toSQLString` with the post-processor `{select | nonExecutable(select,
   extensions)}` (toSQLString.pure:83-86), so its rows are none by definition; under the flag ours are none too, and
   the test passes as an empty-against-empty match. (c) A program sets it too: `ContextReading` reads a connection's
   `{query | nonExecutable($query, extensions)}` (`testReplaceTablePostProcessorWithSubQueries`); `edge/EnginePlans`
   applies the pass to the text it writes and sets no flag (it goes with build 3). So the door is not the last setter,
   and the planner's branch stays after build 3 for a program's own post-processor. (d) With the door not setting
   it (planted in the build tree only, both full lanes): exactly one test moves on each lane,
   `testNonExecutableSQLString` PASS -> FAIL ("golden SQL on H2 gave 0 row(s), our pipeline gave 1 row(s); ...
   ours-only [CUSIP1|345]"), DuckDB 2,286 / 271 and H2 2,157 / 406; the program-written control passes. A verdict
   moves, so it is legend-engine's meaning of the function. RULED by the orchestrator the same day: the door KEEPS it,
   and it is not a flag by who is asking -- the door writes the program the function's definition denotes, on the
   typed tree's own context, as the type-checker writes it for a program whose connection installs the
   post-processor, and the planner's pass is the product's and knows no door (the reason in the door's javadoc at
   `nonExecutable`). The type-checker writing the function as its definition is a recorded follow-up, not built: after
   build 3 `toSQLString` has no value in any edition.

**The hidden-switch checklist for this commit's main code** (the door and one planner javadoc line).
1. No new interface or function type: `SourceReads` is a record of the door's own, read inside the door.
2. No new value a door writes that the test runner or the product reads.
3. No new `instanceof` outside compatibility.
4. to 6. None.
7. No catch, no default arm; the let rule assumes no read it cannot show, and counts an unpaired reader as a reader.
8. Guard rows: the door's eval size 797 -> 865, PENDING THE USER'S WORD (the let rule +54 net, its copy of the
   planner's reading deleted in it; the unroll's counts +12; the bucket one function +4; the top level -2); two labels
   made moves. No other pin moved.

hidden switches added: none.

## After the second audit: its six items (62546aa) and build 4 merged (174a3eb)

The orchestrator's second independent audit read 4f41c58 against the eleven fixes, given the list and the diff: seven
done as asked, one done differently (the typed-tree liveness, which 71908c3 had already replaced: it lost a verdict),
and six items left. Each is a new commit's; then build 4 (`d44b2afc`) merged in, a merge commit, and the tree
re-measured with both builds in.

| Measure, on the merged tree | Base 2a4d5ed | Build 1 with build 4 |
|---|---|---|
| Corpus, DuckDB / H2: pass / fail | 2,277 / 279; 2,148 / 414 | 2,287 / 270; 2,158 / 405 (as on 71908c3) |
| Verdicts up / down, each lane | | 10 up (the same ten); 1 down, `testToSqlGenerationFirstDayOfWeek` (an accepted row whose witness the caller's message no longer carries) |
| Moved failure messages | | 109 DuckDB, 108 H2: the same tests, causes and words as on 71908c3 (0 failure messages differ, test for test) |
| SQL-text asserts unclaimed, by reason | | 120 a lane, the same reasons, read from the core's census now |
| Nodes the door writes | | 1,774 a lane; every one of the 36 asserts behind the base arm's 38 judgments claimed |
| Scoreboard: calls from outside a hook's place; hook types; flags | 244; 35; 27 | 178; 30; 24 (build 1 alone 195; 31; 25) |
| Old measure: hook types / call sites | 33 / 294 | 28 / 229 (build 1 alone 29 / 246; build 4 alone 32 / 277) |
| Focused round (42 targets), `spec_tests`, PCT (17 targets) | | 58 of 60 targets green; red: compatibility's guardrails (the equality ledger alone, by design, below) and `spec_tests` (its native-registry census: the same three checks fail identically on the base 2a4d5ed, measured -- `SpecBodyCensusTest`, `ImplementationTableTest` (Intrinsic 843 against 841), `CatalogUpstreamDiffTest` (181 overloads); neither build touches the registry) |
| `OneEqualityLedgerTest` | 12,070 | RED by design: 12,112 measured against the base's pin (below) |

1. **The comparison ledger.** The pin a note raised (12,038 -> 12,112) is back at the base's 12,070: that ledger moves
   up on the user's quoted word alone. No comparison code the build made dead was left to delete (no method of the
   counted files lost its last caller), so `OneEqualityLedgerTest` is RED, named, for the user: measured 12,112, +42 =
   `EdgeJudgedPlans` +86 and `SqlTextReads` +144 (counted where they landed), `AssertVerdicts` -105, `JudgmentFacts`
   -83; the SQL-text assert's own files fell 1,290 lines net (3,009 -> 1,719). The `JudgmentFacts` (193 -> 123) and
   `AssertVerdicts` (1,269 -> 1,184) eval pins and the value-text census row are labelled as MOVES with their nets
   (+2 and +6 stripped lines across the files; the census site net 0).
2. **No silent path.** A `map` the door could not unroll is counted by its reason (it was set and never read); a
   helper the inliner refuses keeps its own reason (a more general one overwrote it); `lookThrough` catches a named
   refusal alone and returns its reason, any other error raising as itself (invariant 4); `EdgeCodec`'s element casts
   fail by name. A plan text a helper produces, which `readsSqlText` does not look through, is left to build 3's
   refusal by name (said in the door's javadoc). The dual golden has been counted before its rewrite since 71908c3.
3. **No side channel.** The recognition RETURNS its reason as a value (`Claim`: the node, or why not; `Unroll`;
   `FrameRead`), and the count lives in the core's census, `diagnostics.Census` -- the one census owner, where the
   corpus's other per-run counts live -- family `SqlTextAtTheDoor.UNCLAIMED_CENSUS`. The thread-local `WHY` and the
   static `UNCLAIMED` map are deleted, their two static-state rows with them. No hook and no parameter through the test
   runner were needed; the cost, PENDING THE USER'S WORD: one core-contract member (`Census#incKeyed`) and the door's
   size, 766 -> 797 stripped lines.
4. **The zone shift's defect.** The referee shifts only a value written as an ISO timestamp; a `Year` or a year and
   month in a date-time in-list is seeded as written, as before the move (shifted, `2014` raised a
   `DateTimeParseException`). `ReplayRefereeSeedsTest`.
5. **The missing tests.** `EdgeJudgedPlansTest`: an unlisted planning failure of a class of lite's own (no JDK class)
   raises as itself; a carried side planned once is handed on and not planned again. `BodyRouterParityTest`: a
   caller's message that raises at run on a holding SQL-text assert leaves it passing; a message lite cannot plan is
   answered as the same message on any assert is (where it is refused, refused at planning by the BE audit's rule of
   2026-11-21; where it plans, it raises at run and the holding assert passes).
6. **Clean-up.** The door's javadoc (the message a planned child read where the assert fails; why a dual golden is
   rewritten at the top level only); `JudgmentFacts` and `AssertVerdicts` name `SqlTextReads`; the unused
   `RefereeVerify.REFEREE_OURS` deleted; `PlanTypesAreData`'s zone row pending (since 71908c3).

**Build 4 merged** (`d44b2afc`, a merge commit; the working branch's tip, 862b8ae, adds only two record files after
it). Seven files conflicted, each resolved from both sides' intent: `HarnessText` (build 4's wording, the deleted arm
named as deleted); `TestPlanner` (build 4's deletion of the edition check, build 1's system-routed refusal, the
deleted arm's appeals read dropped); `PlantedHostDoors` (both builds' plants); `HookRulingsAgreeTest` (both deleted
non-hooks gone, the map empty, its bite unchanged); `DoorParity` (build 4's style rebuilt part by part with neither the
two-form parts nor the deleted arm's); `SystemArchitectureTest` (build 1's two guards, build 4's plant rename);
`CoreContractLedgerTest` (both builds' notes; the merged tree's measure, count 9 1,379 and count 5's doors 249).

**The hidden-switch checklist for 62546aa's main code and the merge's.**
1. No new interface or function type: `Claim`, `Unroll` and `FrameRead` are the door's own records (`Claim.after` a
   method on one), read inside the door alone.
2. No new value a door writes that the test runner or the product branches on: the three records' fields are read in
   the door; the census's family name is a constant the corpus reads.
3. No new `instanceof` outside compatibility.
4. to 6. None.
7. `SqlTextVerdicts.lookThrough`'s catch narrowed to a named refusal (a reason, the statement left as written; any
   other error raises); no default arm; the liveness never assumes a read.
8. Guard rows: the equality pin back to 12,070 (red, for the user); the core contract +1 (`Census#incKeyed`), then the
   merged tree's measure; the door's size 797 (+31, pending); `SqlTextVerdicts` 317 -> 312 and two static-state rows
   deleted (each called "a shrink" here; both are MOVES, relabelled after the third audit, above); three rows labelled
   as moves with their nets.
The merge added no main code beyond its resolutions (`TestPlanner` keeps both sides' deletions and build 1's refusal;
`HarnessText` a javadoc). Build 4's own main code is its own audit's.

**The names guard caught one merge defect**, fixed in the merge commit: `HookRulingsAgreeTest`'s bite plant named
`PlanStyleFacets`, which build 4 deleted; it names a class that stands now (`planner.BodyPlanner`, no hook, as build 2's merge resolved it).

## What is the user's, in one list (build 1 with build 4 merged)

1. `OneEqualityLedgerTest`: RED by design, measured 12,112 against the base's 12,070 (+42: the node's planning and the
   door's reads counted where they landed; the SQL-text code fell 1,290 lines net). Raise the pin, or ask for 42 lines
   deleted first.
2. `TypedJudgedAtEdge.Judgment` as a listed hook type of the door's input (`OneSeamLedgerTest`, 0 call sites;
   `SystemOneEditionFinishLineTest`: `SqlTextAtTheDoor$Judged` an `Extension` implementer, C09's fate `DOOR_INPUT`).
3. The core's contract: count 9 and count 5's doors on the merged tree 1,379 and 249, build 1's growth over the base:
   the node's constructor and accessors, the source reads for liveness (`TypedQuery#resolved`, `SourceSubst#letName`,
   `#freeVarsOfBody`) and `Census#incKeyed`.
4. `TypedSpecChildrenTest`'s exemption `NOT_WALKED` (the node's carried sides and lets).
5. `PlanTypesAreDataTest`'s new plan facts: `Appeal$InListSeed.zone`, `SqlTextAtTheDoor$Judged.spellings`,
   `.contract`.
6. Java-evaluation sizes: the door 865 (797 after the second audit; +68 for the third's items 1 and 2), `SqlTextReads` 116, `EdgeJudgedPlans` 54 (new ceilings); `SqlTextVerdicts`
   294 -> 312 within the build (net 1,084 -> 312); the registrations of the three new files; `SystemErrorShape`'s one
   broad catch in `EdgeJudgedPlans`; `OpenClassMembersTest`'s scan floor 100 -> 80.
7. A messaged SQL-text assert fails with the caller's message alone; the rows' reason is not in the failure (the
   harness's referee knows it). One accepted row now fails for it: `testToSqlGenerationFirstDayOfWeek`, its witness
   (`2014-11-30`) to be re-worded. Its message prints lite's SQL text, computed by the test's own message expression.
8. A LISTED planning refusal on a carried side fails the assert (as "rows underivable"), where the same refusal on a
   compared side refuses the body.
9. A caller's message lite cannot plan refuses the body at planning, on the node as on any assert (the BE audit's rule,
   2026-11-21), even where the assert would hold.
10. The system-routed limit: a body routed to the system store holding the door's node is refused by name; six corpus
    tests a lane, all failing on the base (ruled on my wrong count of zero).
11. The hidden-switch checklist's findings put by name: line 2, the node's `message`, `context`, `carried` and
    `CarriedRead.side` (data a door writes that the test runner branches on); line 3, the seven places outside
    compatibility that test for the node (one new in the fixes, `TestPlanner`'s refusal).
12. The 121 unclaimed SQL-text asserts a lane (120 until the third audit's item 1 counted one map element), each by its reason (24 dual goldens over a text the door reads no rows
    of, the function's own `assertEquals(upgraded, actual)`); a plan text a helper produces is not seen by the census
    and is left to build 3's refusal by name.
13. F-P1 (the goals' P1 line on the appeal, from the D5 audit).
14. Reported apart (ruled by the orchestrator: the door keeps it): the door's `nonExecutable` post-processor on
    `toNonExecutableSQLString`'s rows; one test, `testNonExecutableSQLString`, an empty-against-empty match, which
    fails on each lane without it. The type-checker writing the function as its definition: a recorded follow-up.

## The numbers on the fixed tree (71908c3, before the second audit)

| Measure | Base 2a4d5ed | Build 1, fixed |
|---|---|---|
| Corpus, DuckDB lane: pass / fail | 2,277 / 279 | 2,287 / 270 |
| Corpus, H2 lane: pass / fail | 2,148 / 414 | 2,158 / 405 |
| Verdicts up, each lane | | 10, the same ten on both (below) |
| Verdicts down, each lane | | 1: `testToSqlGenerationFirstDayOfWeek`, an accepted divergence whose witness the caller's message no longer carries (below); no roster edited |
| Failure messages that moved, in tests failing before and after | | 109 DuckDB, 108 H2: the same tests and causes as at stage 4; since stage 4 six changed words (cause E, the system-routed refusal's own sentence) |
| Asserts the door hands the edge as its node | none: the old arm judged them in the planner | 1,774 a lane |
| The 38 asserts the old arm still judged on the base | 38 judgments of 36 asserts | every one of the 36 claimed (below) |
| SQL-text asserts the door saw and did not claim, by reason | not counted | 120 a lane, every one under a named reason (below) |
| Bodies routed to the system store holding the door's node: refused by name | | 6 a lane, all failing on the base (cause E) |
| Carried sides whose planning raised an error of a class the plan does not list | | 0 a lane |
| Tests whose only refereed verdicts are empty-against-empty matches | not reported | 114 a lane, the same tests, all passing |
| `OneSeamLedgerTest`, hook types / call sites (the old measure) | 33 / 294 | 29 / 246 (the fixes moved none) |
| Scoreboard: calls into a hook from outside its place; hook types; flags | 244; 35; 27 | 195; 31; 25 (the fixes moved none; `build-1-scoreboard-fixed.txt`) |
| The four guard targets | green | green on the final code |
| `//compatibility/test-runner:tests`, `:tests_as_legend_engine`; `//test-runner:runner_tests_testplan`, `_testexec`; `//core:core_tests_compiler` | | green on the final code |
| PCT channel A, DuckDB and H2 (5 suites each); channel B, H2 (relation) and DuckDB (5 suites); `pct_discipline` | | 17 targets green on the final code |

Referee outcomes on the fixed tree: DuckDB verify 1,597 MATCH, 14 DIVERGED, 28 DECLINED; plan replays 14 MATCH, 5
DECLINED. H2 verify 1,558 MATCH, 11 DIVERGED, 28 DECLINED; plan replays 14 MATCH, 3 DECLINED.

**One verdict down.** `meta::relational::tests::functions::sqlstring::testToSqlGenerationFirstDayOfWeek`, on both
lanes: the accepted row `engine-golden-defect:firstDayOfWeek-h2-week-start` (witness `2014-11-30`) for the user's word
to re-word its witness; the roster is not edited. Its assert carries a caller's message, and since fix 1 the failure is
that message alone, as upstream raises it. The message's first line: `AssertFailed: SQL not as expected for H2 |
expected: select cast(cast(date_trunc('week', "root".tradeDate) as timestamp) as date) as "date" from tradeTable as
"root" | actual:   SELECT CAST(date_trunc('iso_week', "t0".tradeDate) AS DATE) AS "date" | FROM tradeTable AS "t0"`.
The referee's detail, which the message no longer shows (read by a temporary print, never committed): `golden SQL on H2
gave 11 row(s), our pipeline gave 11 row(s); golden-only [2014-11-30 x5], ours-only [2014-12-01 x5]`. Said plainly:
the message is the test's own expression and it prints lite's SQL text (`actual: SELECT ...`); the node carries no text
of ours, the test's message computes it, as any message of any assert is computed. It is the only messaged SQL-text
assert that fails on either lane, and nothing on the node exists for the message alone (the node's `message` is the
assert's own argument, a child the planner plans as any assert's message).

## The audit's eleven fixes (4f41c58), and the three defects the fixed tree's lanes found in them

1. **The caller's message** is the planner's ordinary lazy wrapper (`HostJudge.messaged`), read only where the inner
   judgment fails; the failure is the message alone. The node's `message` is its argument, planned as a child.
2. **Liveness**: the door drops a let only where a read before the rewrite is gone after it and the let has no effect
   (`SqlTextAtTheDoor.withoutUnreadLets`, the planner's `FreeVars.ofBodyReadingTrees`); a let nothing read stays and runs
   (the ruling of 2026-11-02). **Defect found on the fixed tree:** it read the typed tree alone, which misses a let the
   typer substituted into the lambdas that read it, so `testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes` kept
   its two runtime lets, its body seeded its own database, the golden plan replayed on a fresh copy, lost its allocation
   table (`Table "TDSVAR" not found`) and the test lost its verdict up. **Fixed:** the door asks the source too, by name
   and occurrence, as `LetPlanner.unreadAsStatements` does, through the compiler's own helpers; unlike the planner it
   never assumes a let the source does not hold was read (the checklist's line 7). Measured: that case occurs 0 times a
   lane; the test passes again on both.
3. **`EngineTextPlanning` deleted**; its reads moved to compatibility (`compat.SqlTextReads`: `unpagedRead`, `enumsOf`;
   `SqlTextVerdicts.isoTimestamp`, a copy of the lowering's over the public literal types; the zone shift to the
   harness's referee). No reach into a planner or lowering internal was added.
4. **Census labels** (family, origin, counted) are off the node and off `EdgeJudged`.
5. **No `MATCH_EMPTY`** in the test runner: an empty-against-empty match is counted by the harness's referee where it
   compares (`ReplayReferee.EMPTY_MATCHES`); the listener hears the referee's own outcome.
6. **A carried side's planning failure**: a class the plan's closed list names is handed to the edge as its record; any
   other raises as itself (`EdgeJudgedPlans.listedFailure`). Each carried side is planned once (`HostSides.Ask.planned`).
   Counted on both lanes: 0 unlisted.
7. **OneEquality**: the moved comparison code is counted where it went (`EdgeJudgedPlans`, `SqlTextReads` added to the
   ledger's files): 12,070 -> 12,112, PENDING THE USER'S WORD, never a lower pin by a move. Applied to the Java
   evaluation ledger in this commit too (three new size ceilings, below).
8. **No silent path**: every SQL-text assert the door sees and does not claim is counted by its reason; `EdgeCodec`
   fails by name on a malformed field. **Defect found:** the count printed after the corpus's roster pins, which stop the
   report where a roster differs (so it never printed on this branch); one bucket held 63 asserts under one generic
   reason; an unclaimed dual golden was rewritten to its own `assertEquals` and never counted. **Fixed:** printed with
   the referee's census, before any check; the generic bucket names the assert; a dual golden the door reads no rows of
   is counted under its own reason (the orchestrator's ruling: it stays unclaimed).
9. **Guards**: only compatibility constructs `TypedJudgedAtEdge` (`SystemArchitectureTest.onlyACompatibilityDoorWritesTheJudgedAtEdgeNode`,
   with a planted bite); every carried side's index is range-checked at the verdict; every carried side's free names
   are bound (`SqlTextAtTheDoor.carriedSidesBound`). **Defect found:** the free-name check left out the names a frame's
   query binds, which the planner keeps in scope after the frame (the inliner's consumed lets), so
   `testGroupByWithFilterFunction_noDatePath` (`$endDate`, a let of its `execute`'s lambda) was refused by the check
   though its sides plan and match (3 MATCH). **Fixed:** a frame let's query's lets are bound after it.
10. **Unit tests**: `BodyRouterParityTest.theDoorReadsTheBody` and `theDoorsNodeAtRun` (the door), `EdgeJudgedPlansTest`
    (a listed planning failure rides as its record; an unlisted one raises as itself).
11. **Clean-up**: `ReplayReferee.tdgSqlReplay` deleted; stale comments fixed; the Java-evaluation descriptions made true;
    C09 marked PENDING in `SystemOneEditionFinishLineTest`.

## The answers the audit asked for

**What decides routing, and does any system-routed body run carried sides beside the system database?**
`BodyClass.systemRouted` decides, over the walked body; the node's carried sides are not its children, so they do not
route it. A body routed to the system store that holds a node carrying rows is refused by name at planning
(`TestPlanner`, "an assert judged at the edge in a body routed to the system store is not judged -- the rows it reads
are the user's tables"): a deliberate, tested limit (`BodyRouterParityTest.systemRoutedEngineTextPrograms`), nothing
sent. No body runs carried sides beside the system database. **Correction to what I reported before:** I said no
corpus test meets it. Six a lane do, the tests of cause E below, every one failing on the base:
`executionPlan::tests::datetime::testPlanForDateTimeConstantParameterESTTimeZone`, `...GMTTimeZone`,
`...NoTimeZone`, `testPlanForDateTimeVariableESTTimeZone`, `testPlanForDateTimeVariableNoTimeZone`, and
`functions::sqlstring::testToSQLStringWithAbs`. At stage 4 the host planner refused the same six in its generic words.

**Can the inliner rewrite the compared sides out of step with the carried sides?** No. The node is never inlined
whole: each side is inlined where it is planned (`ProductStatements.inline`), the compared sides after the step's lets,
each carried side after the step's lets and the node's carried lets, and each carried side planned once. The two
sides share only what the program binds, which both read by the same lets.

**Does the door claim each of the 38 shapes spike E left?** The base's old arm made 38 judgments of 36 asserts
(`testViewChainsWithBusinessDate` and `testToSqlStringReplaceTablesPostProcessor` hold one `assertSameSQL` each, which
the arm judged twice). The door claims all 36 on both lanes, counted by a temporary print of each node and its route
(never committed): `routed` 14 (through `sameSql` 2, `dualGolden` 6, `execRead` 6), `producerOver` 22 (through
`execRead`, `dualGolden`, `sameSql` and the unrolled map); the table is `build-1-claims-38.txt`. Several are claimed more than once
where the unroll writes one node per element (`testDayOfYear` 2, `testToSQLStringWithLength` 3, ...).

**Why the dual golden is rewritten at the top level only.** The door reads a body's top-level statements, as the print
rule's marks do; an assert nested in a function the body calls is that function's own body, inlined where it is
planned, so a dual golden there is the function's `assertEquals(upgraded, actual)` by its own definition. A dual golden
the door does not claim at the top level is given the same meaning there (`AssertConditions.assertEqualsOf`) and counted
as unclaimed under its reason.

**Unclaimed, by reason (each lane, the same counts):** a dual golden over a text the door reads no rows of 24; a plan
whose parameters the referee cannot bind 11; a plan's text against a side that is no text 13; both sides read an
execute's SQL 5; a plan of no written lambda 3; both sides read a plan's text 1; and asserts of no shape the door claims,
by name: `assertSameElements` 26, `assert` 25, `assertFalse` 6, `assertEquals` 4, `assertSize` 2. The helper the door
could not inline (`SqlTextVerdicts.lookThrough`'s catch) and `helperFrame`'s catch are reasons of their own: 0 a lane.

**The 2026-09-21 ruling** ("a text byte-equal to the golden IS the verdict") is superseded by the user's words of
2026-12-04 ("Even if the texts are equal, I don't mind always running the sql for row match no matter if equal or
not"). My code comments no longer cite it as in force. Still citing it as in force, not edited (documents, not mine to
reword): `docs/SQLTEXT_ROW_VERDICT_CHARTER.md:19`, `docs/TEST_IS_THE_PRODUCT_PLAN_2026_10_31.md:1004`,
`docs/test-is-product-homework/M10B_BRIEF.md:18`, the ruling's own record `docs/BLOCK_COMPILER_HOMEWORK_2026_09_21.md:189`,
and the dated pin notes of `spec/.../MinimalCorpusTest.java` (`REFEREE_STRENGTH`, the text-decided channels), whose
pins this branch never reaches (the roster pins stop first) and which the rosters' regeneration at landing re-measures.

**The `sqlRemoveFormatting` goldens with no space** (a frame's lines joined): two tests a lane,
`projection::filter::testFilterAfterJoinInRelation` and `...WithExtendedPrimitives`; both failed on the base, on both
lanes (the referee declines the golden's replay); none passed on the base.

## The hidden-switch checklist (plan section 1a), for the whole main-code diff from 2a4d5ed

1. **New interfaces and function-typed members:** `compiler.spec.typed.TypedJudgedAtEdge.Judgment` (core), the door's
   record on the node, implemented by `compat.SqlTextAtTheDoor.Judged` alone (guarded: it must be a plan `Extension`)
   -- PENDING THE USER'S WORD as a listed hook type of the door's input. No new JDK function type; two deleted (the old
   arm's `Edge.sqlTextArm`, `TestRun`'s `IntFunction`). `Harness`'s `marks` is the existing door-input hook, now
   `query -> SqlTextAtTheDoor.marked(UpstreamPrints.marked(query))` (`Harness.java:42`).
2. **New nullable or boolean data that code branches on:** the node's `message` (null where the assert states none:
   `EdgeJudgedPlans` wraps the check or not) and `context` (null where the program names no runtime frame: planned
   under it or not); `carried` (empty or not: `TestPlanner`'s system-routed refusal); `HostJudgment.CarriedRead.side`
   (null where its planning failed: the edge reads the record). Each is the program's own data written by the door, read
   the same way for every assert of that shape, never "who is asking" -- but each is a value a door writes on a node
   that test-runner code branches on, so each is put to the user by name. `HostSides.Ask.planned` is set by the test
   planner itself. `Appeal.InListSeed.zone` is read by the harness's referee alone.
3. **`instanceof` of a type only a door writes, outside compatibility:** `TypedJudgedAtEdge` at
   `testplan/AssertVerdicts.java:310` (planned by `EdgeJudgedPlans`), `:739` (the database judge refuses it: the host
   is the only judge in compatibility), `testplan/TestPlanner.java:284` (NEW in the fixes: the system-routed refusal),
   `testplan/JudgePlans.java:202` (the record checked to be an `Extension`), `compiler/spec/StatementEffects.java:137`
   (no effect), `lowering/Lowerer.java:3994` and `lowering/CollectionLanes.java:198` (each refuses a node that reached
   lowering). None reads the judgment's content. Put to the user.
4. **"What am I" methods, comparisons with a named door, style, product or do-nothing object:** none added.
5. **Reads of the edition outside its one reader:** none.
6. **Name comparisons that select behaviour:** in compatibility only (the door recognising an assert by its function:
   `PlatformTypes.ASSERT_SAME_SQL`, `ASSERT_EQUALS_DUAL_GOLDEN`, `NativeFn.Verdict.ASSERT_EQUALS`, `"assertEquals"`).
   None added in the core or the test runner.
7. **Catches, default arms, "if absent, assume":** `EdgeJudgedPlans.java:51` (a listed class to its record, anything
   else raised); `SqlTextAtTheDoor.helperFrame` and `SqlTextVerdicts.lookThrough` (a helper the door cannot inline:
   counted as a reason, the statement left as written); no default arm (`isoTimestamp`'s replaced by the three named
   date kinds in this commit); the liveness never assumes a read (this commit); `SqlTextReads.decodeOf` answers no
   decoding for an enumeration the model lacks (moved verbatim from `JudgmentFacts`). `EdgeCodec` is stricter.
8. **Guard rows that grew, and looser rules:** listed in full below; every one is marked PENDING THE USER'S WORD in its
   file.

Hidden switches added: none beyond the items put to the user above (lines 1, 2 and 3).

## Every guard row this build touched (from 2a4d5ed; 127 rows in 23 files)

Classified row by row (shrink 77, leave 33, new guards 2, growth 15), each growth checked in its file. **Growth,
every row marked PENDING THE USER'S WORD in its file:**

| Guard | Row | Change |
|---|---|---|
| `CoreContractLedgerTest` | `CONTRACT_MEMBERS` | 1,366 -> 1,381: the node's constructor and accessors (+11), the fixes' net (+1), the door's reads of the source for liveness (`TypedQuery#resolved`, `SourceSubst#letName`, `#freeVarsOfBody`, +3, this commit) |
| `CoreContractLedgerTest` | `TEST_ONLY_DOORS` | 240 -> 248 (240 -> 250, then 250 -> 248 a shrink) |
| `OneEqualityLedgerTest` | `LINES` | 12,070 -> 12,112: the moved comparison code counted where it went (fix 7) |
| `OneSeamLedgerTest` | hook types | + `TypedJudgedAtEdge$Judgment`, 0 call sites |
| `SystemArchitectureTest` | `STATIC_STATE` | + `SqlTextAtTheDoor.UNCLAIMED`, `.WHY` (a measurement) |
| `SystemErrorShapeGuardrailTest` | broad catches | + `EdgeJudgedPlans.java` 1 (its comment made true in this commit: an unlisted failure raises) |
| `SystemJavaEvalLedgerTest` | registers | + `EdgeJudgedPlans.java` (the test planner's), + `SqlTextAtTheDoor.java`, + `SqlTextReads.java` (compatibility's) |
| `SystemJavaEvalLedgerTest` | `SqlTextVerdicts` size | 294 -> 317 within the build (net 1,084 -> 317): `readsSqlText`, `isoTimestamp`, the seed's zone; +2 in this commit, the default arm replaced by three named arms |
| `SystemOneEditionFinishLineTest` | `Extension` implementers | + `compat.SqlTextAtTheDoor$Judged` (a listed hook type of the door's input); C09's fate `HARNESS_HOOK` -> `DOOR_INPUT` |
| `TypedSpecChildrenTest` | exemption | NEW `NOT_WALKED`: `TypedJudgedAtEdge`'s `carried`, `carriedLets` (amendment 2) |
| `OpenClassMembersTest` | the scan's floor | `reads > 100` -> `reads > 80` (measured 85 on the fixed tree; unmarked until this commit) |
| `PlanTypesAreDataTest` | plan facts | + `SqlTextAtTheDoor$Judged.spellings`, + `Appeal$InListSeed.zone`, + `SqlTextAtTheDoor$Judged.contract` (unmarked until this commit) |

**New guards (stricter):** `SystemArchitectureTest.aDoorsJudgedAssertIsAPlanExtension` (a `Judgment` must be a plan
`Extension`; its implementers pinned to `SqlTextAtTheDoor$Judged`) and `onlyACompatibilityDoorWritesTheJudgedAtEdgeNode`
(no class outside `com.legend.compat` constructs the node; a planted bite); `OneEqualityLedgerTest` counts two more
files; `FailureKindsTest` no longer lets a kind name no class; **three new size ceilings** in `SystemJavaEvalLedgerTest`
(this commit): `EdgeJudgedPlans.java` 54, `SqlTextReads.java` 116, `SqlTextAtTheDoor.java` 766 stripped lines -- the
files the build's moves landed in, so the shrinks of `JudgmentFacts` (193 -> 123), `AssertVerdicts` (1,269 -> 1,184)
and `SqlTextVerdicts` are not banked by a move (fix 7's rule, applied to this ledger; until now they had no size row).

**Shrinks** (a row removed or a pin lowered with the deleted code): `EdgeOnlyMembersTest` (13 rows),
`EdgeSeparationTest` (8), `HookLambdasTest` (6), `HookRulingTest` (8), `HookRulingsAgreeTest` (2), `OneSeamLedgerTest`
(`EdgeHearing` 10 -> 3; `SideReader`, `AssertListener`, `Failure$Kinded`, `EngineTestText`, `TextCollector` gone; two
"what am I" methods gone), `OpenClassMembersTest` (40 members), `PlanTypesAreDataTest` (7 rows), `PlannerSurfaceTest`,
`ProductFormsUseTheirArgumentsTest`, `SystemArchitectureTest` (34 planner entries and 6 other rows),
`SystemCodeShapeGuardrailTest` (6 mutable fields), `SystemEditionReadsLedgerTest` (24 kinds, 28 call sites),
`SystemErrorShapeGuardrailTest` (3), `SystemJavaEvalLedgerTest` (sizes and 12 register rows), `SystemLiteralJoinCensusTest`
(9 sites), `SystemOneEditionFinishLineTest` (C09 gone, 6 rows). One is a move out of a census's reach, said plainly:
`ValueTextCensusTest` loses `JudgmentFacts`'s one site, which moved to `compat.SqlTextReads`, outside its packages.
The rest leave: comments, syntax, fixtures and bite plants of deleted classes.

## PENDING THE USER'S WORD, in one list

1. The guard growth rows above (12 rows).
2. `TypedJudgedAtEdge.Judgment` as a listed hook type of the door's input (checklist line 1).
3. The node's `message`, `context` and `carried`, and `CarriedRead.side`: data a door writes that the test runner
   branches on (checklist line 2).
4. The seven places outside compatibility that test for the node (checklist line 3), one of them new in the fixes
   (`TestPlanner`'s system-routed refusal).
5. `testToSqlGenerationFirstDayOfWeek`: its accepted row's witness to be re-worded (one verdict down until then).
6. The system-routed limit: six corpus tests a lane, not zero as I first said (the orchestrator ruled it on my count).
7. F-P1 (the goals' P1 line on the appeal, from the D5 audit).

## What I did not run

The rosters' regeneration (no roster or golden edited; the roster checks report the build's differences, as listed
in the last section); `//gates:local` and the full `//core:core_tests` (only `core_tests_compiler` of the core's
tests; the core's main code changed in stages 1 and 2 only); CI (no push to the pull request's branch was asked); the
database lanes (Postgres, Trino, MariaDB, MySQL, ClickHouse, SQLite, MongoDB, the cloud lanes); the heavy session's
manual tests; the stress corpus; Windows, macOS and arm.

## Before the audit: the numbers at stage 4 (2eca1c7)

As measured then; the fixed tree's are at the top.

| Measure | Base 2a4d5ed | Build 1 |
|---|---|---|
| Corpus, DuckDB lane: pass / fail | 2,277 / 279 | 2,287 / 269 |
| Corpus, H2 lane: pass / fail | 2,148 / 414 | 2,158 / 404 |
| Verdicts down / up, each lane | | 0 / 10 (the same ten on both) |
| Failure messages that moved, in tests failing both before and after | | 109 DuckDB, 108 H2 |
| SQL-text asserts handed to the edge as the door's node | none: the old arm judged them in the planner | 1,771 DuckDB, 1,753 H2 planned; the arm judged 0 after stage 1, and stage 2 deleted it |
| Tests whose only refereed verdicts are empty-against-empty matches | not reported | 114 a lane, the same tests, all passing |
| `OneSeamLedgerTest`, hook types / call sites (the old measure) | 33 / 294 | 29 / 246 |
| Scoreboard (the new measure): calls into a hook from outside its place | 244 | 195 |
| Scoreboard: hook types; flags | 35; 27 | 31; 25 |
| `EngineTestText`, `TextCollector` (scoreboard, calls from outside) | 15 and 10 | no class, no call |
| The four guard targets | green | green (on 2eca1c7) |
| The focused round (42 targets) | | 39 green on a5542f5; the 3 red were test code, fixed: 42 green |
| PCT channel A, DuckDB and H2 (5 suites each); channel B, H2 (its one suite, relation) | | 11 targets green, and `pct_discipline` |
| PCT channel B, DuckDB (5 suites) | | 5 targets green |

Lines: 95 files changed, 2,195 added, 4,174 deleted (stages 1 to 3).

## The scoreboard, hook by hook

Measured by `OneSeamScoreboardTest`, copied from `claude/spike-scoreboard-f4703r` into the build tree for the
measurement alone and never committed; its two outputs are `build-1-scoreboard-base-2a4d5ed.txt` and
`build-1-scoreboard-2eca1c7.txt`. Calls into a hook from outside its place, 244 to 195:

| Hook type | Base | Build 1 | Why |
|---|---|---|---|
| `testplan.EngineTestText` | 15 | gone | the old arm, deleted |
| `testplan.TextCollector` | 10 | gone | the old arm's text collector, deleted |
| `testexecutionplan.AssertListener` | 10 | not a hook | no edge class implements it any more (the arm's listener wrapper deleted); its calls are the runner's own, to the caller's listener |
| `testexec.EdgeHearing` | 10 | 3 | `listener`, `writing`, `decide` and `afterFailure` deleted; `judged`, `printed`, `caught` stay |
| `testexec.SideReader` | 5 | gone | deleted with the arm |
| `testexecutionplan.Failure$Kinded` | 2 | gone | deleted with `NOT_A_CONSTANT` |
| `compiler.spec.typed.TypedJudgedAtEdge$Judgment` | none | 0 | new: the door's record on the node, carried and never called (PENDING THE USER'S WORD as a listed hook type of the door's input) |

Flags, 27 to 25: `Failure$Kinded#failureKind` and `TextCollector#planning` deleted.

## What was built

1. **The door recognises the assert** (`compat.SqlTextAtTheDoor`, the corpus's harness's mark after the print rule's,
   `Harness.CORPUS`). Where a body's assert compares legend-engine's SQL text with a golden, the door writes a generic
   node in its place, `TypedJudgedAtEdge` (core): its compared sides are its children (the golden); its carried sides
   (our rows, a paged chain's population) and the lets written for them alone are carried, never walked (amendment 2);
   its judgment is the door's record, which the compiler and the planners carry and never read.
2. **The node carries no text of ours** (amendment 1). Our side is our rows. A dialect no reference database replays
   fails in the harness's words; a referee that declines, faults or finds the rows diverging fails the assert; rows
   that cannot be planned fail as "rows underivable". No failure message the door writes carries our SQL [after fix 1, a caller's message is the test's own expression and may print lite's text: above].
3. **The test planner plans it generically** (`testplan.EdgeJudgedPlans`): each side as any assert's side, a carried
   side's planning failure handed over as a value (the base's partition: a `java.*` exception rethrown; a listed
   failure kept as its record; anything else kept as its class name and message) [fix 6: anything else raises as itself].
4. **The edge judges it** (`compat.Appeals` dispatches to `SqlTextAtTheDoor.judged`), handed a target, never a session
   (`SqlReplayReferee.verify(Target on, ...)`; the system database's target is declined).
5. **Deleted**: the old SQL-text arm (`EngineTestText`, `NoEngineTestText`, `TextCollector`, `TextAsk`, `TextPlanned`,
   `EngineTextGates`, `NumberedExtensions`, `EdgeEngineTestText`, `EngineTextJudgment`, `PlannedAppeals`,
   `NotAConstant`), its gates in `AssertVerdicts`, the hold, `RunScope.judging`, `ProgramSink.writing` and its three
   call sites, the plan's appeals by verdict number, `Failure.Kind.NOT_A_CONSTANT`.
6. **An empty match is reported apart** (stage 3): a MATCH where our rows hold none is told as `MATCH_EMPTY`; the
   runner counts it as a match, so no verdict changes; the corpus prints `[corpus2] empty-match-only` per test.
   [Fix 5: no label in the test runner; the harness's referee counts it where it compares, `ReplayReferee.EMPTY_MATCHES`.]

## The ten verdicts up (the same on both lanes)

On the base, nine failed when the old arm ran the plan's query with a parameter H2 could not bind ("plan parameter 'var' has no type and is not typed by its value"); the door binds the referee's values instead. The tenth, `testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes`, was refused by name ("no class admits the body [assert,inline-seeds]", its statement 2 an inline seed); with the door's node in the assert's place the body is admitted, and its 7 rows match the golden's 7.

| Test | Rows compared (golden vs ours) |
|---|---|
| `executionPlan::tests::testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes` | 7 vs 7, a table |
| `executionPlan::tests::testMapWithOpenVariable` | 4 vs 4, a collection |
| `tds::tdsExtend::testFunctionOnVariable` | 7 vs 7 |
| `executionPlan::tests::simpleExpressionWithMultipleVariables` | 0 vs 0 |
| `executionPlan::tests::simpleExpressionWithVariable` | 0 vs 0 |
| `executionPlan::tests::testFilterEqualsWithOptionalParameterDateTimeWithTimeZone` | 0 vs 0 |
| `executionPlan::tests::testFilterWithOpenVariable` | 0 vs 0 |
| `executionPlan::tests::twoExpressionWithConstant` | 0 vs 0 |
| `executionPlan::tests::twoRoutedExpressions` | 0 vs 0 |
| `query::sort::testSortByLambda_QueryWithParameters_Plan` | 0 vs 0 |

Seven of the ten pass on empty-against-empty matches alone, a weak witness: they are in the empty-match list below.

## Empty-against-empty matches (their own outcome)

114 tests a lane, the same tests on both, every one passing; 39 of them also hold verdicts the door did not judge
(`+K` in the list). The largest groups: `aggregationAware::testRewrite::objectGroupBy` 13,
`validation::tests::milestoning` 12, `executionPlan::tests` 9, `milestoning::businessdate` 8,
`aggregationAware::testRewriteAsNOP::nonAggregationAware` 8. The full list is `build-1-empty-matches.txt`.

## Every moved failure message, by cause

Each is in a test that failed before and fails after; no verdict moved with them. The full table (lane, cause, test,
both messages' first 200 characters) is `build-1-moved-messages.tsv`.

| Cause | DuckDB | H2 |
|---|---|---|
| A. A dialect no reference database replays: fails in the harness's words, no text of ours (the old message ended `, got <our text>`) | 21 | 20 |
| B. The referee declines the golden's replay: the same words without the old tail `expected <golden>, got <our text>` | 33 | 31 |
| C. Our rows cannot be planned: "rows underivable", without the old tail | 7 | 10 |
| D. The rows diverge: the referee's sentence, without the old tail | 4 | 2 |
| E. A body routed to the system store holding an assert the door claims, refused by name at planning (described at stage 4 as an `assert(...)` the door does not claim, which was wrong: the same six tests, above); on the base the old arm judged the text and the test failed on another assert ("Assert failed"), a plan parameter H2 could not bind, or a class query not resolvable | 6 | 6 |
| F. Our side fails when it runs (a table the mapping names that the test's database lacks): the run's error is the test's, as any side's; the old arm caught it as "rows underivable" | 16 | 16 |
| G. Our side is planned by the door and fails when it runs (the same missing tables); before, it was refused earlier: a text dialect lite lacks (DB2, Composite) or a plan parameter H2 could not bind | 10 | 11 |
| H. A second assert reads the plan handle (`processingTemplateFunctions`), so the plan's let is a statement of the body and the planner refuses it by name; the deleted hold kept that let off the body | 12 | 12 |

## The focused round: what it found and what changed in the tests

Three targets failed on a5542f5; all three were test code, fixed in 2eca1c7.

- `//core:core_tests_compiler`: `TypedSpecChildrenTest` had no stand-in for the node's `Judgment` and checks that
  every `TypedSpec` component is a child. Added the stand-in, and one named exemption, `NOT_WALKED`
  (`TypedJudgedAtEdge`: `carried`, `carriedLets`), marked PENDING THE USER'S WORD: amendment 2 rules that the carried
  sides are not walked.
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine`: `BodyRouterParityTest`'s four SQL-text tests
  (M10b and M10c items 8 and 10, and a data-source test) drove the deleted arm. They now admit their bodies at the
  corpus's door (`SQL_TEXT_DOOR`, the harness's own marks). Their expectations changed, each written in the test:
  1. An equal text is decided by the rows: the rows leg runs and the referee says MATCH. Until now a byte-equal text
     was the verdict with no replay, **the user's ruling of 2026-09-21, which a node carrying no text of ours cannot
     keep. This is for the user to rule.** [Superseded by the user's words of 2026-12-04: above.]
  2. A frame's text after `sqlRemoveFormatting` (its lines joined with no space) is replayed as the golden: H2 reads
     it, DuckDB does not, so on DuckDB the referee declines and the assert fails (it held before, as an equal text).
  3. `assertEqualsH2Compatible('legacy', text, $r)` with `$r` an execute's result: the door does not claim it, and a
     String and a Result are unequal, legend-pure's answer. It held before: the arm read the result's SQL.
  4. Snowflake and DB2: fail in the harness's words, a decline told once. DB2 was refused at planning before (lite
     has no DB2 dialect); the door writes no text, so its row in the test's planning-refusal table is removed.
  5. **A system-routed body (one whose store reads are the system store's) holding an SQL-text assert is refused by
     name at planning, nothing sent.** The old arm held these (text equal, rows agreeing, rows diverging). See the
     first open item below.
  6. `assertEqualsH2Compatible` over a plan handle's SQL bound by a let is not claimed by the door: the product
     compares the two texts (lite's own against the golden). See the second open item.
  The test's way of reading our text (`productText`) now reads lite's own sentence; the arm that printed it bare is
  deleted.

## Open items, for the audit and the user

1. **System-routed bodies (stage 2, not built as planned).** The node's carried side reads the user's tables on the
   body's own session while the program runs on the system database; a verdict step's sides run on one target
   (`HostSides.plan`), so the host planner refuses the body by name. Supporting it needs carried reads as a step of
   their own on another session, a change to the runner, which this build does not make. No corpus test on either
   lane changed verdict over it. [Ruled: refused by name at planning, a deliberate limit. Six corpus tests a lane meet
   it, not none: above.]
2. **One shape the door does not claim**: legend-engine's H2-compatible assert over a plan handle's SQL bound by a
   let. The product compares the two texts. An audit should say whether the door must claim it (no corpus verdict
   changed).
3. **The 2026-09-21 ruling** (above, item 1 of the test changes). [Superseded: above.]
4. **The messaged assert** (amendment 5): its failure is the caller's message, then the rows' sentence; the one line
   that makes it the caller's message alone is marked PENDING THE USER'S RULING in `SqlTextAtTheDoor.judged`. [Fix 1:
   the ordinary wrapper, the message alone; one verdict down, above.]
5. **F-P1**: the goals' P1 line on the appeal (from the D5 audit) is the user's.
6. **Not done**: `tdgSqlReplay`, dead spec test code the D5 audit named. [Deleted, fix 11.]

## Guard pins (at stage 4; the full list after the fixes is above)

Shrinks are pinned with a dated note naming the one-seam program's build 1. Growth is marked PENDING THE USER'S WORD
and never moved on a note of ours:

- `OneSeamLedgerTest`: the node's `Judgment`, a new hook type with zero call sites (PENDING); hooks 33 to 29, call
  sites 294 to 246.
- `CoreContractLedgerTest`: 1,366 to 1,377 members and 240 to 250 (PENDING): the node's members the door calls.
- `EdgeOnlyMembersTest`: `TypedSide#rowCount` and `#rows`, read by the empty-match report (PENDING).
- `SystemErrorShapeGuardrailTest`: `EdgeJudgedPlans`, one (PENDING).
- `SystemJavaEvalLedgerTest`: new rows for `SqlTextAtTheDoor` and `EdgeJudgedPlans` (PENDING); five re-pins down.
- `OneEqualityLedgerTest`: 12,070 to 12,038, part deletion and part move: the node's planning compares nothing and
  stands in `EdgeJudgedPlans` (86 lines, not on the ledger's list); left in `AssertVerdicts` the ledger would read
  about 12,104. Said plainly for the user's ruling.
- `SystemOneEditionFinishLineTest`: C09 is no longer a live door-input row; the door's record a listed hook type of
  the door's input (PENDING).
- `TypedSpecChildrenTest`: `NOT_WALKED` (PENDING, above).

## The D5 and E audit conditions

Closed: F-guard, F-probe, F-guards-red, F-sent, F-A3, F-flag, F-bindings, F-refusal-left, F-dead-core-hook
(`ProgramSink.writing` deleted), E's F1 (no text of ours), F2 (`EDGE_TEXT` deleted; origin and counted are data; the
compared sides of any type), F4 (`LetPlanner.rhs` inlined; the facade's four rows), F5 (one road), F7 (TreeMap order;
the reads required; the target required). Answered: F-shape and F-system-routed (measured, no verdict moved; but see
open item 1), F-index (no catch at the read), F-wall-swallowed (no silent pass: a decline fails), E's F3 (`Judgment`
PENDING; `JudgePlans.edgeRecord` checks the record and a guard holds it; no guard that only compatibility builds the
node), F6 (carried, never walked; the door keeps the lets the carried sides read; no free-variables guard added), F9.7
(`enumsHeld` added). For the user: F-P1. Not done: `tdgSqlReplay`.

## Other uses of the deleted gates

`AssertVerdicts.adjudicate`'s own dual-golden rewrite is the database judge's and was never gated; it stays.

## The rosters: not regenerated on this branch

No roster or golden was edited. The expectations that changed are the four edge tests' above, each rewritten to
the door's designed behaviour and listed one by one. The lanes' roster checks (`//spec:update_rcorpus_*`) therefore
report the build's differences until the rosters are regenerated at landing:

- the fail rosters lose the ten tests that now pass and gain `testToSqlGenerationFirstDayOfWeek`, whose accepted
  row's witness its caller's message no longer carries (the accepted rosters keep the row: re-worded on the user's
  word);
- the measured unordered-chain registers (reads whose rows the referee compares without an order) gain the door's
  rows reads where the old arm compared text first. On the fixed tree DuckDB gains 10
  (`testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes`, `testMapWithOpenVariable`, `withPlatform`, five
  `functions::sqlstring` tests, `sqlFunction::trim::testTriminNotSybaseASE`, `tdsExtend::testFunctionOnVariable`) and
  H2 8 of the same; neither loses one. At stage 4 DuckDB also gained `map::testSubAggregationMultiLevelJoinString` and
  `sqlFunction::base64::testBase64H2` and lost `sqlFunction::testAdjustDateTranslationInMappingAndQuery`; on the fixed
  tree those three read as on the base (the liveness now keeps what the base kept), with no verdict moved.
