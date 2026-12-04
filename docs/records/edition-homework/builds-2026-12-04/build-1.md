# Build 1 of the one-seam program: the SQL-text assert in its final form (2026-12-04)

Branch `claude/build-sqltext-f4703r`, from `claude/c07-wip-z7trsb` at 2a4d5ed. Commits: c79354c (stage 1), a5542f5
(stages 2 and 3), and this record's commit (stage 4: the test fixes the focused round found, and the numbers). The
plan is `../one-edition-BUILD-PLAN-2026-12-04.md`; the orchestrator's GO added amendments 1 to 7, quoted where they apply.

## The numbers first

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
   that cannot be planned fail as "rows underivable". No failure message carries our SQL.
3. **The test planner plans it generically** (`testplan.EdgeJudgedPlans`): each side as any assert's side, a carried
   side's planning failure handed over as a value (the base's partition: a `java.*` exception rethrown; a listed
   failure kept as its record; anything else kept as its class name and message).
4. **The edge judges it** (`compat.Appeals` dispatches to `SqlTextAtTheDoor.judged`), handed a target, never a session
   (`SqlReplayReferee.verify(Target on, ...)`; the system database's target is declined).
5. **Deleted**: the old SQL-text arm (`EngineTestText`, `NoEngineTestText`, `TextCollector`, `TextAsk`, `TextPlanned`,
   `EngineTextGates`, `NumberedExtensions`, `EdgeEngineTestText`, `EngineTextJudgment`, `PlannedAppeals`,
   `NotAConstant`), its gates in `AssertVerdicts`, the hold, `RunScope.judging`, `ProgramSink.writing` and its three
   call sites, the plan's appeals by verdict number, `Failure.Kind.NOT_A_CONSTANT`.
6. **An empty match is reported apart** (stage 3): a MATCH where our rows hold none is told as `MATCH_EMPTY`; the
   runner counts it as a match, so no verdict changes; the corpus prints `[corpus2] empty-match-only` per test.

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
| E. An `assert(...)` over legend-engine's text that the door does not claim: the deleted gate failed it ("Assert failed"); the planner now refuses the body by name | 6 | 6 |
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
     keep. This is for the user to rule.**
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
   lane changed verdict over it.
2. **One shape the door does not claim**: legend-engine's H2-compatible assert over a plan handle's SQL bound by a
   let. The product compares the two texts. An audit should say whether the door must claim it (no corpus verdict
   changed).
3. **The 2026-09-21 ruling** (above, item 1 of the test changes).
4. **The messaged assert** (amendment 5): its failure is the caller's message, then the rows' sentence; the one line
   that makes it the caller's message alone is marked PENDING THE USER'S RULING in `SqlTextAtTheDoor.judged`.
5. **F-P1**: the goals' P1 line on the appeal (from the D5 audit) is the user's.
6. **Not done**: `tdgSqlReplay`, dead spec test code the D5 audit named.

## Guard pins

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

- the fail rosters lose the ten tests that now pass;
- the measured unordered-chain registers (reads whose rows the referee compares without an order) gain the door's
  rows reads where the old arm compared text first. DuckDB gains 12 (`testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes`,
  `testMapWithOpenVariable`, `withPlatform`, five `functions::sqlstring` tests, `map::testSubAggregationMultiLevelJoinString`,
  `sqlFunction::base64::testBase64H2`, `sqlFunction::trim::testTriminNotSybaseASE`, `tdsExtend::testFunctionOnVariable`)
  and loses one (`sqlFunction::testAdjustDateTranslationInMappingAndQuery`); H2 gains 8 of the same.
