# Spike E: an SQL-text assert recognised ONCE, at the door (2026-12-04)

Brief: `docs/records/edition-homework/spikes-2026-12-03/BRIEFS.md`, "Spike E", on `claude/c07-wip-z7trsb`. Scratch branch
`claude/spike-e-door-text-f4703r`, made from spike D5's head `fa57164`. Nothing re-pinned. Evidence in this folder.

## The answer

**PASS.** The door's one rewrite, after the print rule's, recognises an SQL-text assert in the typed body and puts ONE
generic node in its place (`compiler.spec.typed.TypedJudgedAtEdge`): its compared sides (the golden, our text), its
demand sides (our rows, the page population) with the lets the demand alone is planned after, and the edge's record,
which the planners carry and never read. The test planner plans the node generically
(`testplan.AssertVerdicts.planJudgedAtEdge`, about 90 lines) and calls none of `EngineTestText`, `EngineTextGates`,
`TextAsk`, `TextPlanned`, `TextCollector` or `EngineTextPlanning`. Built for every shape but 38 asserts a lane; both
corpus lanes stay identical to the baseline after each stage (counts, the three rosters, every failure message, the
accepted divergences, all 1,639 / 1,599 referee replays' outcome and detail test by test, and every origin of the
statement census). The census shows every shape as (a) or (b); two groups (15 asserts a lane) are argued, not built.

## Stage 1: the census (`census/`)

A temporary stderr print in `SqlTextVerdicts` (one line per assert the arm planned or declined, with its route and
facts; in `plan()`, each `tryArm*`, the route branches; the build tree only, reverted, never in the code of a commit;
`compare.sh.txt` is the comparison used throughout). The probed run equalled the baseline. Per lane (DuckDB / H2):

| Shape the arm plans | Count |
|---|---|
| `assertEquals(golden, sqlRemoveFormatting($result))`, the frame's values | 746 / 740 (+ `sql($r)` 44 / 44; a population 2, temps 2, statement let k=1 2) |
| `assertSameSQL(golden, $result)` | 425 / 416 (+ its String overload: exec read 22 / 21, producer or plan text 8) |
| `assertEqualsH2Compatible`, main route | 305 / 303 (+ a statement let's route 1) |
| `toSQLString(...)` producer | 63 (written dialect) + 5 (runtime overload), 10 of them inside an unrolled map |
| a plan's SQL text (`executionPlan`) | 46 direct + 30 through a helper |
| declined (static: a Boolean/Integer golden, two producers, no lambda) | 30 / 30 |

The golden is a constant of the plan in 1,694 of 1,694; at the door a literal (1,500), a let of one (110), a join of
literals (83), a helper (1). Our text is read at the step in 50 (plan-text navigations). `textEqual` is false in every
planned assert. No foreign dialect, no unbindable plan. 1,684 at the body's root, 10 in an unrolled map, 16 system-routed.

**Every way back into the planner, classified:**
- (a) a rewrite before planning states it: recognition (`isRoot`, `reachesUpstreamText`, `claims`, the finders, the
  arm's own helper look-through); the golden's text for routing where the program writes it; the frame behind `$result`
  (the door sees the frame let the planner keeps out of its let prefix: no splice hook); mapping, class, replay gates,
  the in-list seed (zone from the frame's runtime), the referee's bindings, `sqlStripRead`/`valuesRead`/`fromWrapped`;
  the declines; the enumerations the referee decodes (the door decodes every enumeration the frame's query names and the
  root class's; the verdict keeps those the planned rows' shape holds); what a plan-text golden replays (derived from its
  text at the verdict).
- (b) a fact the planner works out for any side, handed over generically: a side is a constant (and its value) or a
  String to one the step reads (the collector's `defer` is just "plan the side"); the demand planned only where the
  compared sides are not one constant; each demand side's plan, shape or planning failure; the target it reads
  (`appealOn` for a system-routed body); its own lets; lets written for the demand (the referee's parameter bindings and
  the plan lambda's leading lets); no appeal numbering (the record rides in the judgment).
- (c): none found. Argued, not built: the 10 asserts of an unrolled map (`[pair(H2, '...'), pair(DB2, '...')]->map(p|
  ... toSQLString(..., $p.first, ...))`): their dialect is the element's, known after the planner's unroll and pair fold;
  (b) by a third compared side (the dialect, a constant the planner folds) and both records in the node, or (a) by the
  door unrolling a written list as the planner does. The runtime overload (5): its texts and rows planned under the
  producer runtime's frame and table replaces; (b) as a context on the node the planner plans the sides under.
- `TextCollector.marking` is a statement-census label only.

## Stages 2 and 3: what was built

- **Core** (generic, knows nothing of SQL text): `TypedJudgedAtEdge` (a record: name, family, compared sides (its only
  children), demand, demand lets, an opaque `Judgment`), listed in `TypedSpec`'s permits, refused in `CollectionLanes`,
  a verdict to `StatementEffects.isVerdictCall`.
- **Test plan**: `HostJudgment.EdgeJudged` gains `reads` (each demand side's index and shape, or its failure) and `on`
  (the target), with their JSON.
- **Test planner**: `AssertVerdicts.planJudgedAtEdge`, reached first in `planHost`; `listenerName` reads the node's name.
- **Compatibility**: `compat.SqlTextAtTheDoor` (the door's rewrite, its record `Judged`, the verdict), installed in
  `Harness.CORPUS` after `UpstreamPrints.marked`; `Appeals.judged` sends a `Judged` there; `EdgeCodec` writes it; 15 of
  `SqlTextVerdicts`' helpers opened to package access and reused.

Stages (each measured on both lanes, `s2/`, `s3/`, `s3b/`, `s3c/`; the counts from a temporary print, reverted):

| Stage | Claimed by the door | Planned generically / by the old arm (DuckDB) | Against the baseline |
|---|---|---|---|
| 2: exec read, values route, literal golden | 743 | 743 / 951 | identical |
| 3: + `assertSameSQL($result)`, dual golden main route, non-literal goldens where no route depends on them | 1,515 | 1,513 / 181 | identical |
| 3b: + `assertSameSQL`'s String overload, `toSQLString` with a written H2 dialect over one statement | 1,581 | 1,577 / 116 | identical |
| 3c first try: + plan texts, the demand among the node's children | 1,695 | -- | **21 bodies refused** ("no class admits the body ... kinds [ASSERT]"; `s3c-first/`) |
| 3c: the demand carried, not walked | 1,695 | 1,656 / 38 | identical |

The 3c first try is the one moved answer and the one design lesson: with the demand among the children, a plan text's
query (which the arm read BESIDE the statement) read as the statement's own, and the body class rule refused 21 bodies.
The node's children are the compared sides alone; the demand is the edge's, read on request. The 39 door claims never
planned are bodies refused before their asserts are planned, on the base too (1,656 + 38 = the census's 1,694).

**Left to the old arm (38 a lane, `s3c/arm-left-*.txt`), and why:** 10 unrolled map (above); 6 `toSQLString` over a
query of several statements or behind a helper (its leading lets as demand lets: (a)/(b), not built); 4 + 2 dual golden
and 2 + 2 exec read whose frame let is a helper's call (read through the helper as the print door does, B8: (a)), or a
statement let's or population or temps route (the same door logic over the literal golden: (a)); 5 runtime overload;
2 `assertSameSQL` String overload over a producer (a); 1 `toSQLString` let0 route (a).

## Stage 4: the numbers (`numbers/`)

| | base `fa57164` | spike `08aed8c` |
|---|---|---|
| `OneSeamLedgerTest`: hooks, call sites | 31, 275 (red on the base: D5's `EdgeHearing` 13 -> 6) | 32, 278 |
| scoreboard: hook types, calls from outside a place | 33, 225 | 34, 228 |
| `EngineTestText` / `TextCollector` (outside) | 15 / 10 | 15 / 10 |

The +1 type is `TypedJudgedAtEdge$Judgment` (no member, 0 calls); +2 `TypedPrinted$Print` and +1 `Failure$Kinded` are
the guards' wrapper rule counting the generic path's `JudgePlans.plannedSide` and `Failures.of`. `EngineTestText` and
`TextCollector` do not move because the old arm still serves 38 a lane through all 25 of their call sites; the generic
path calls none of them. Deleting the arm takes them to 0 (and `EngineTextPlanning#plannedSide`'s `Print` call with
them).

## Guards (`numbers/guardrails-red-at-08aed8c.txt`; none re-pinned)

`//core:guardrails` (81) and `//test-runner:guardrails` (14) green. `//compatibility/test-runner:guardrails`: 17 of 313
red; 7 were red on the base by D5 (`OneSeamLedgerTest`, `CoreContractLedgerTest` (now 452 units, base 440: the door's
reaches into the core), `ProductFormsUseTheirArgumentsTest`, `SystemEditionReadsLedgerTest`,
`SystemJavaEvalLedgerTest.javaEvaluationSurfaceOnlyShrinks` (now also `AssertVerdicts` 1,346 > 1,269), `EdgeOnlyMembersTest`,
`GuardNamesExistTest`). New, each expected by a spike that adds the road beside the old one:
- `OneEqualityLedgerTest`: the comparison code 12,159 > 12,070 lines (the generic path added, the arm not deleted).
- `OpenClassMembersTest`, `SystemArchitectureTest` (two rules): the door reads the test planner's facade
  (`EngineTextPlanning.unpagedRead`, `enumsOf`, `RefereeCopy.DATABASE`) and the planner (`LetPlanner.rhs`) unlisted.
- `ArchitectureTest.typedNodesAreMintedOnlyByCompilerLayers`: `planJudgedAtEdge` mints a constant's literal as its ask
  (a build asks the side itself, which plans to the same constant).
- `SystemLiteralJoinCensusTest`: the generic path plans the compared sides under the edge's fold (Q-S7a's carve-out).
- `SystemJavaEvalLedgerTest.theFunnelPackagesAreClosedRegisters`: `SqlTextAtTheDoor` is a new class in a funnel package.
- `PlanTypesAreDataTest`: `HostJudgment.DemandRead`'s unlisted class name and message are prose in the plan (a build
  carries a failure record).
- `SystemOneEditionFinishLineTest`: `SqlTextAtTheDoor.Judged` is a new implementation of a hook type (the node's marker).
- `SystemErrorShapeGuardrailTest`: two broad catches in `planJudgedAtEdge` (5, pinned 3).

## Also answered

- **The least the test planner must offer:** one generic node it recognises as a verdict (compared sides as its
  children, the demand and the demand's lets carried, an opaque record), and one generic path: compared sides planned
  as any side (a constant, or a String to one the step reads), the demand planned only where they are not one constant,
  on the appeal's environment with its own lets after the demand's lets, each demand side's plan and shape or its
  failure, and the target, handed over in the judgment.
- **`SqlTextVerdicts`' 1,631 lines:** about 940 recognition (the `tryArm*` methods, the finders, the routes, the frame
  facts: the door's), about 345 planning the generic path does (the collector, `readText`/`oursText`, `decide`,
  `plan()`'s check, `rowsAhead`/`sideAhead`), about 220 the record's making (`rowsLegAndVerdict`'s appeal,
  `legContext`, `inListSeed`, `frameZone`, `planReplaySql`: the door's or the verdict's), the rest headers and docs.
  The door written here is 567 lines over 15 of the arm's helpers.

## Not checked, and for a build

Not run: PCT, the focused round, the corpus at legend-pure's door, Postgres, the plan's JSON round-trip test for a
door judgment. For a build: delete the arm's road (the six classes, the collector on `ExecEnv`, the root arms' special
cases in `AssertVerdicts` and `DatabaseAsserts`, `JudgePlans.evalSide`'s collector branch) once the 38 move; move
`unpagedRead` and `enumsOf` out of `EngineTextPlanning`; one record kind in `Appeals.judged`. Two earlier commits of
this branch carry the census and stage-2/3 probes' diffs as text records (`*probe-not-committed.patch.txt`, removed
after); the probes' code is in no commit.

## Stage 5: the user's ruling of 2026-12-04, "the rows always decide" (`s5/`; code `c8a9f5b`)

Asked by the orchestrator after the report above. The node's rows (and a paged chain's population) are now ORDINARY
sides of the assert: planned with the compared sides as one verdict's base (an ask may carry lets of its own, for a plan
text's bindings and leading lets: `HostSides.Ask.lets`), always read; the edge is handed the typed sides and answers a
verdict (`SqlTextRuns.rowsLegOver`): the golden always replayed, equal texts no longer a pass on their own, the text the
contract only where the referee declines. No demand, no reader, no `reads` (`EdgeJudged.on` stays: the referee's
target). The door's enumerations go to the referee whole (it keeps those our rows' columns hold).

**Measured (both lanes alike, against the baseline):** DuckDB 2,272 / 284 / 7 (base 2,277 / 279 / 7), H2 2,143 / 419 / 7
(base 2,148 / 414 / 7); every replay that still runs keeps its outcome and detail; 17 replays a lane no longer run.

**What moves, and why** (per lane, the same tests on both):
1. **The one assert whose texts are equal** is `m2m2r::tests::executeProjectWithNestedDerivedProperty` (confirmed with
   the narrow runner on `08aed8c` and a temporary print: the door's verdict held it on the text,
   `equal-texts-probe-at-08aed8c.txt`; on `c8a9f5b` no assert of either lane has equal texts). Its rows cannot be
   PLANNED (`MappingResolutionException: runtime 'rcorpus::Rt' has 0 mappings binding class ...PersonPeterSmith`), so
   the referee says nothing. Under the ruling with a side's failure handed to the edge as a value it would still pass
   (rows underivable: the text decides, and the texts are equal); as an ordinary side the planning failure raises at the
   assert's turn: **it now FAILS**.
2. **The 17 "rows underivable"** fail with the read's own error in place of the text-contract sentence (16 a run-time
   `DataError`, 1 a planning `MappingResolutionException`). The verdict stays a failure; the words move.
3. **14 bodies refused at planning** ("host judge's planner refused an assert"): the 10 `relationalMapper` and 3
   `datetime::testPlanForDateTimeConstantParameter*` tests are system-routed (their texts on the system database, their
   rows on the user's), and one verdict's sides run on one target; `testToSQLStringWithAbs` likewise. All failed on the
   base already (10 on the referee's decline, 4 on another assert): words move, verdicts do not.
4. **4 tests newly FAIL**: `m2m2r::tests::planProjectWithDerivedProperty`, `...DerivedProperty1`,
   `...NestedDerivedProperty`, `...NestedProperty` (`DataError: Table Person not found`); on demand their rows were read
   and MATCHED. Not traced: the rows, read as an ordinary verdict side, run where the plan's test database is not set
   up (on demand the program's reader read them on their own target).

So the ruling itself moves no verdict where a side's failure reaches the edge as a value; the ordinary-side form as
built moves 5 verdicts (1 + 4) and 31 messages a lane, by three causes the rows' form brings: a side's failure is not a
value, one target per verdict step, and (4) a store not set up where the side is read.

**What our text is still for under the ruling** (every shape goes through the same rows leg, the arm's `rowsLegNow` or
the door's `rowsLegOver`; nothing routes, replays or records by our text: the routes read the golden, the referee
replays the golden, the ledger keeps only the failure's message):
- the sentence of a text-contract failure ("expected ..., got ..."): the referee's decline, rows that cannot be read,
  a contract appeal (a foreign dialect, an unbindable plan: none in the corpus);
- the VERDICT in exactly those cases: 28 declines a lane, plus the 17 rows-underivable while a side's failure reaches
  the edge as a value (with ordinary sides as built they fail on the read's error and the text decides nothing), plus
  0 contracts. So 45 asserts a lane need our text for a verdict (28 with the rows as built); none in any other shape.

## E2: the rows always decide, built for the door's road (`e2/`; code `b8cc87f`)

The orchestrator's follow-up to the user's ruling. Built on stage 5, with one change: a carried rows side whose
PLANNING fails is handed to the edge as a value (`EdgeJudged.reads`: its failure, as the arm's on-demand read handed
it), so the rows-underivable decline (the text deciding) stays where the rows cannot be planned. Otherwise the rows and
the population are ordinary sides of the assert, always planned and read by the run as any side, handed to the edge
typed; the golden always replayed; no reader for the door's road (the hook's `IntFunction` is still in its signature
for the old arm's 38, unused here); "carried, not walked" kept (the node's children are the compared sides).

**Measured: no verdict moves.** DuckDB 2,277 / 279 / 7, H2 2,148 / 414 / 7; the fail, skipped and unordered rosters
identical to the baseline on both lanes; accepted 50 / 44.

**(a) The assert whose texts are equal:** `m2m2r::tests::executeProjectWithNestedDerivedProperty`, the same on both
lanes (the only one; a temporary print at every equal answer of the door and the arm). Its rows cannot be planned
(`MappingResolutionException`, runtime 'rcorpus::Rt' binds no mapping for `PersonPeterSmith`), so the referee says
nothing (no replay); handed over as a value, the decline leaves the text deciding and it passes, as on the base.
(Stage 5, with the planning failure raised instead, failed it, and with it 4 tests of its package that read a `Person`
table its body creates in the package's shared session: that cascade is gone here.)

**(b) Failure messages that move: 30 a lane, verdicts unchanged.** Built: a side's PLANNING failure reaches the
harness as a value; a RUN failure does not (it raises, as any side's read).
- 16 "rows underivable" whose read fails at RUN time now fail with the read's own error (`DataError: ... does not
  exist`): `modelJoins` 5, `executionPlan::tests` 8, `testToSQLStringNonPrestoSchemaNameShouldNotConvertDollarSign`,
  `m2m2r::testProp1`, `testProp2`. The 17th (`testMilestonedProperty`, a planning failure) keeps its words.
- 14 bodies now refused at planning ("host judge's planner refused an assert"): 10 `relationalMapper`, 3
  `datetime::testPlanForDateTimeConstantParameter*`, `testToSQLStringWithAbs`. System-routed bodies: their texts are
  read on the system database and their rows on the user's, and one verdict step's sides run on one target (the arm's
  appeal read them beside the step). All 14 failed on the base (10 on the referee's decline, 4 on another assert).

**(c) Statements by origin** (base = stage 3c, which equals the baseline in every origin):

| | referee_ours | referee_golden | mirror_seed | session | other |
|---|---|---|---|---|---|
| DuckDB base / E2 | 1,741 / 1,715 | 1,646 / 1,633 | 88,996 / 88,562 | 5,207 / 5,194 | 6,358 / 6,355 |
| H2 base / E2 | 1,701 / 1,675 | 1,606 / 1,593 | 87,167 / 86,733 | 6,659 / 6,646 | 5,942 / 5,939 |

Every drop is the 13 refused bodies' (their 13 replays a lane, 10 declines and 3 matches, no longer run). Reading the
rows always adds no read in the corpus: the one equal-text assert's rows cannot be planned.

**(d) Bodies whose home session, snapshot or target changes:** none. A temporary print of each body's plan (its session
target, the targets of every statement it declares, its keyed statements), on stage 3c (rows read on demand, declared)
and on E2 (`e2/bodies-*`): every body planned in both is identical in all three; the only difference is the 13 refused
bodies a lane, which E2 plans none of.

**E2.3, what our text is still for** (as stage 5 found; every shape goes through the same rows leg): the sentence of a
text-contract failure, and the verdict where the referee declines (28 a lane) or our rows cannot be read (17 a lane on
the base; under E2 only where they cannot be PLANNED, 1 a lane, since a run failure now raises), plus contract appeals
(0). So 45 asserts a lane on the base's rules, 29 under E2 as built (28 declines + 1 unplannable). Nothing else reads it.

## E3: the price of answering no plan, SQL or DDL text at the corpus door (`e3/`; code `b22f079`, then `d67ffac`)

A pricing spike: what fails if the compatibility door answers no plan text, no SQL text and no plan handle.

**Superseded by "E3 revised" below.** That pass fixes the door's mis-claim of
`executeProjectWithNestedDerivedProperty`, refuses an unanswered plan handle by name, and records the referee's rows.
This first pass's numbers stand as measured, but its groups B and E were the mis-claim, its group C held one assert-less
test, and its (d) missed a service root.

**What was built:**
- `compat.TextFreeEnginePlans` is the corpus door's step after inlining, in place of `EnginePlanTexts`
  (`HarnessDoor`'s `Edge.COMPATIBILITY.plans`):
  - A plan handle is returned unanswered (no rows).
  - A statement that still holds a plan-text or SQL-text routine outside an `assertError`'s catch is refused with
    S427's sentence (`StepAfterInlining.refusal()`). The routines are `planToString`, `planToStringWithoutFormatting`,
    `toSQLString`, `toSQLStringPretty` and `toNonExecutableSQLString`.
  - DDL texts and the seed SQL go to `EnginePlans` as before. The brief says to leave them to the step and count them.
  - `EngineProjectAudience`, which runs a legend-engine project's own tests, still installs `EnginePlanTexts`.
- The door's node carries no text of ours. The golden is its one compared side, and the rows decide. A declined replay
  fails as "(sql-text, oracle declined: …)", and unreadable rows fail as "(sql-text, rows underivable — …)", in the
  harness's words.
- The door drops each let that nothing reads any more and that holds a text or a handle; otherwise the step would refuse
  it. `d67ffac` keeps such a let when its value has a database effect. That changed nothing: both runs are identical,
  test for test, on both lanes.
- No roster, expectation or golden was edited, and no pin was moved.

**Measured** (both lanes; the same tests move on each):

| | pass | fail | skipped | accepted divergences |
|---|---|---|---|---|
| DuckDB base / E3 | 2,277 / 2,265 | 279 / 294 | 7 / 5 | 50 / 49 |
| H2 base / E3 | 2,148 / 2,136 | 414 / 429 | 7 / 5 | 44 / 43 |

E3's host logs print no accepted-divergence line, so its count is 2,613 less pass, fail and skipped. That formula
gives the base's printed count on both lanes.

### (a) Newly failing: 24 a lane, the same tests on both lanes (`e3/newly-failing-<lane>.tsv`)

On the base, 21 of the 24 passed, 1 was an accepted divergence and 2 were skipped (no assertion reachable). Reading the
census's categories, they fall into five groups:
- **A. 13 tests whose assert has a shape the door leaves to the old arm.** These are stage 3c's 38 shapes, and the arm
  needs our text, so S427 refuses it.
  - Functions: `toSQLString` 9, `toSQLStringPretty` 2, `toNonExecutableSQLString` 1, `SQLResult.toSQLString` 1.
  - All 13 had a row verdict on the base (category (i)). One is the accepted divergence
    `testToSqlGenerationFirstDayOfWeek`, which now fails as "WITNESS MISSING".
  - The tests: `testNonExecutableSQLString`, `testSqlGenerationForAdjustStrictDateUsageInFiltersForH2` and its
    `InProjection` twin, `testToSQLStringWithCodeBlock`, `testToSqlGenerationFirstDayOfWeek`,
    `testToSqlGenerationMonth`, `testGroupByWithFilterFunction_noDatePath`, `testDateFunctionInMilestonedProperty` and
    its `WithMilestonedEntity` twin, `testDerivedDateArgBiTemporalInProjectLambda`, `testViewChainsWithBusinessDate`,
    `testToSqlStringReplaceTablesPostProcessor`, `tdsExtend::testDecimal`.
  - The spike did not build these shapes (stage 3c lists them). A door that claimed them would let their rows decide.
- **B. 4 tests: `m2m2r::tests::planProject*`** (`planToString`, category (i)).
  - Their rows read table `Person`. In this package only `executeProjectWithNestedDerivedProperty` creates that table,
    with an `executeInDb` seed, and it runs before them in the package's shared session.
  - **Corrected after the E2 items' trace (below):** that test now FAILS, and the corpus harness rolls back a failed
    effectful body's writes (`MinimalCorpus.bodyFailed` → `ReplayReferee.rollbackAttempt`). So the four lose the table
    whether or not the seed ran.
    - At `b22f079` the door also dropped the let holding the seed. At `d67ffac` the let was kept, and the rollback
      still removes the table.
    - The first E3 record's "the seed no longer runs; not traced further" is replaced by this. `d67ffac` was beside
      the point.
  - Upstream's four tests read no rows at all. The only rows they have are another test's data.
- **C. 5 tests that read the plan handle itself** (`executionPlan`; 4 passed on the base, 1 was skipped):
  - `testPersonToFirmUsingFromProject` and `testSQLCommentsInPlan` compare a plan node's text with a golden.
  - `testDatabaseConnectionSQLPopulation` and its `Legacy` twin run an `assertSize` over the plan's nodes.
  - `testPersonToFirmUsingProject` (skipped on the base) reads the plan handle with no assert.
  - With no handle answered, the handle's query reaches the lowering and fails there: "class query under TypedMap is
    not resolvable yet", "lowering not yet implemented for TypedGetAll".
  - This cost is inherent: these verdicts are about legend-engine's plan, and no rows stand for it. A refusal at the
    door would give S427's words instead.
- **D. 1 test: `twoDBRenameColumns`** (skipped on the base). It prints a plan text outside any assert, and S427 now
  refuses it by name.
- **E. 1 test: `executeProjectWithNestedDerivedProperty`.**
  - The arm's plan-text look-through, which the door copied, claims it, although its assert compares the JSON of the
    executed plan's rows.
  - Its rows cannot be planned on the corpus runtime (`MappingResolutionException`, `rcorpus::Rt`), so with no text it
    fails "rows underivable". On the base it passed on our text, an equal JSON.
  - A door that did not claim it would leave an ordinary `assertEquals` over the executed plan, which the planner's
    plan-execute peel serves. Not tried.

**Newly passing: 9 a lane** (`e3/now-passing-<lane>.txt`).
- All 9 are `planToString` asserts in category (i*), "text decided, no replay".
- On the base, our plan text could not be made: H2 refuses an untyped plan parameter ("plan parameter 'x' has no type
  and is not typed by its value ... not bound on H2").
- With no text of ours, the golden is replayed and our rows MATCH.
- The tests: `simpleExpressionWithVariable`, `simpleExpressionWithMultipleVariables`,
  `testFilterEqualsWithOptionalParameterDateTimeWithTimeZone`, `testFilterWithOpenVariable`, `testMapWithOpenVariable`,
  `twoExpressionWithConstant`, `twoRoutedExpressions`, `testSortByLambda_QueryWithParameters_Plan`,
  `tdsExtend::testFunctionOnVariable`.

### (b) Tests that keep passing with no text

- **Referee rows** (category (i), passing on the base): 44 of 61 still pass (H2: 45 of 62). The 17 that fail are A's 13
  and B's 4 (`e3/referee-rows-<lane>.tsv`).
- **The census's 20 tests whose verdict depended on our text**: 8 still pass (`e3/verdict-on-text-passing-on-base-<lane>.tsv`).
  - The 8: the 7 union tests (door-claimed plan text with a row MATCH) and `createDropTableStatement` (a DDL text, still
    answered by the step).
  - Of the 15 with a row MATCH, 7 pass and 8 are in A. The 5 with no row verdict are `createDropTableStatement` (passes)
    and 4 from C (fail).
  - With A's shapes built, 15 of the 20 is the expected count. Predicted, not measured.
- **The 31 that run something**: all 31 pass. The 28 plan handles execute with no handle answered; the 3 DDL runs still
  get their texts from the step.

**The 28 plan handles executed for rows.**
- All 28 are `testDataGeneration` tests, each `execute(executionPlan(q, m, rt, ext), [], ext)` with the handle written
  in place.
- No door rewrite was needed. The planner's own plan-execute peel plans every one (`FramePlanner.chain` and
  `relationRooted`: a plan that traces to its `executionPlan(...)` build, with empty values, is peeled to that build).
  All 28 pass with no handle answered.
- A door rewrite to plain `execute(q, m, rt, ext)` would be the same transformation moved out of the core, and would
  work for all 28: they are one shape. Not built: the door would have to mint a typed `meta::pure::router::execute`
  call, and no code mints one today.
- The peel is reached only through the compatibility doors, since every query door refuses `executionPlan` (S427). It
  is a candidate for the door's admit.

### (c) Already-failing tests whose message changes: 156 a lane (`e3/moved-messages-<lane>.tsv`)

| New message | DuckDB | H2 | What it replaced |
|---|---|---|---|
| S427's refusal | 73 | 73 | the old message while making or comparing our text |
| "(sql-text, oracle declined: …)" | 24 | 22 | cases where our text used to decide |
| bodies refused at planning (one target per verdict step) | 16 | 16 | E2's 14, plus `testPlanForDateTimeVariableESTTimeZone` and `...NoTimeZone` |
| a handle left unanswered: the lowering fails | 13 | 13 | — |
| "rows underivable" | 7 | 10 | — |
| the rows read's own `DataError`: a table the plan names is not on the session (`Firm`, `Trades.Trade`, `SPerson`, …) | 22 | 22 | before, wrapped as "rows underivable" |
| other | 1 | 0 | — |

Three examples:
1. `executionPlan::tests::testClassPropertyOpenVariable`: base "DialectCapability: plan parameter 'reportEndDate.date'
   has no type ..." (making our plan text); now S427's refusal.
2. `executionPlan::tests::testFilterInWithResultSorcedFromAnExpression`: base "DialectCapability: plan parameter 'z' is
   not a list parameter ..."; now "assertEquals (sql-text, oracle declined: plan-text unformatted
   (planToStringWithoutFormatting) — its SQL is not a statement)".
3. `executionPlan::tests::testExecutionPLanGenerationForFrom`: base "assertEquals (sql-text, rows underivable —
   DataError: ... Table with name Firm does not exist ...)"; now that `DataError` itself.

### (d) What could be deleted, and what still needs the step after inlining (`e3/edge-unreached.txt`)

**The edge classes.** This is static and name-based (`e3/reach.py.txt`): a name in a comment counts as a reference, so
the count leans toward keeping classes. Suppose `EnginePlans` keeps only its DDL and seed members (70 of its 1,044
lines), and `PlanText.spell` (7 lines) moves beside `PureMessages`, its one other reader. Then 16 edge classes, 3,238
lines, lose their last reference:
- `PlanText` 980, `TestDataFetches` 384, `RelationalMapperRenames` 370, `PlanEnumForm` 295, `InProtocol` 205,
  `EngineAllocations` 177, `EngineParams` 156, `EnginePlanRows` 146, `TestDataPlanText` 116, `SetImplementations` 101,
  `PurePrint` 84, `PlanNode` 59, `PlanEnvelope` 57, `PlanVariables` 41, `PlanConn` 40, `EngineMount` 27.
- Add about 974 lines of `EnginePlans`, for about 4,200 lines of the edge's 12,773.
- Without the `spell` move, 10 classes and 1,460 lines lose their last reference.

The count assumes legend-engine projects' door (`EngineProjectAudience`) also answers no plan text; not measured here.
The compatibility side (the old arm, `EngineTestText`, `TextCollector`) is not counted: it stays while the arm serves its
38 shapes. What stays and why: `PlanSupportFunctions` (the server's plan route, `PureV1Routes`), `PlanStyleFacets`
(`PureText`), `SqlTextInputs` (the door and the arm), `EngineSeedText` and `EngineText` (the kept DDL and seed members).

**What E3's step still answers:**
1. **DDL texts: 62 answers in 6 tests a lane.**
   - 3 `aggregationAware` tests run the generated DDL: 57 answers of `createSchemaStatement`, `createTableStatement` and
     `dropSchemaStatement`. All 3 pass.
   - 3 `ddl` tests compare it with a golden. `createDropTableStatement` passes; `createCreateTableStatement` and
     `...WithReservedWorks` fail on the base and on E3.
2. **Seed SQL** (`setUpDataSQLs` on the assert road): 3 answers in 3 tests (`testSetupDataSqlGeneration` and two
   twins), each compared with a golden. All 3 fail on the base and on E3.
3. **The refusal of plan and SQL texts.** This is S427's sentence, the one every query door gives
   (`StepAfterInlining.REFUSING`). A door could refuse instead, through its admit hook, so it is not a legend-engine
   answer.
4. **Plan handles: none answered.** The 28 runs need none.

So the step's only legend-engine answers left in the corpus are the DDL texts, which 4 passing tests depend on, and the
seed SQL, which no passing test depends on.

**The temporary print (first E3 run only):**
- It stood in `TextFreeEnginePlans`: one `System.err` line where a plan handle is returned (`[spike-e3-handle]`), and one
  before the refusal (`[spike-e3-refused]`), each with the test's name.
- It was applied in the build tree only and reverted after the run with `git checkout -- .`. Never committed. Its
  output is `e3/probe-first-run-<lane>.tsv`: 138 handles in 63 tests, and 87 refusals in 87 tests, a lane.
- The second run (`d67ffac`) had no print.
- One narrow run with no print: `bazel run //spec:corpus_one -- duckdb ...executeProjectWithNestedDerivedProperty`.

## The E2 items (the orchestrator's E2b, withdrawn but for these, and the audit's; code `c27b56a`, measured as Run A; `items/`)

**Item 4: the four `m2m2r` `planProject*` tests, traced.**
- Run alone on the base (`fa57164`), `planProjectWithDerivedProperty` fails, and so does `...DerivedProperty1`, which
  the selector also matched: "assertEquals (sql-text, rows underivable — DataError: Table with name Person does not
  exist)" (`items/base-narrow-run-planProjectWithDerivedProperty.txt`).
- Their rows read table `Person`. Only `executeProjectWithNestedDerivedProperty` creates it: its helper
  `generateAndExecutePlan` runs `DROP`/`CREATE TABLE Person` and 11 inserts by `executeInDb`. That test runs first
  (alphabetically) in the package's shared session.
- The corpus harness brackets each effectful body in an attempt on that session. It commits on a pass
  (`MinimalCorpus.bodyPassed` → `ReplayReferee.commitAttempt`) and rolls back on a failure (`MinimalCorpus.bodyFailed`
  → `ReplayReferee.rollbackAttempt`).
- So the four pass on the base only by test order, and only while `executeProjectWithNestedDerivedProperty` passes.
  Whenever it fails, its table is rolled back and the four fail: stage 5 (its planning failure raised), E3 (no text),
  and item 2's variant (below). Upstream's four never read rows.

**Item 1: which failures of a rows side's PLANNING become the value.** E2's catch (`AssertVerdicts.planJudgedAtEdge`) is
the base's partition, class for class. The base's line is `SqlTextVerdicts.SideAhead.data` at `fa57164`, lines
1476-1489:
- **A Java exception** (`java.*`) is thrown: a defect fails loud.
- **A class on the base's closed list** is carried as the plan's `Failure` record (`Failures.of`: kind, message, phase,
  and the error's `ErrorRecord` where the kind is recorded). The list is `Failure.Kind`: `NotImplementedException`,
  `RawSqlRefusal`, `WalledBodyException`, `ModelException`, `ResolutionException`, `MappingResolutionException`,
  `IslandSyntaxException`, `TypeInferenceException`, `SchemaInvariantException`, `DataError`, `AssertFailed`,
  `DialectCapability`, and `NOT_A_CONSTANT` by its `Kinded` interface.
- **Any other class** is the base's "unlisted" decline. The base carries the simple name and legend-pure's words
  (`PureMessages.compile`). E2 carries the simple name and the message: the test runner cannot reach the edge's
  `PureMessages`, and `compile` returns the message for every error planning raises (it differs only for a raised
  site, a marked raise and the parameter errors).
- `NotImplementedException`, the escape walk's refusal (invariant 7), is on the base's own list, so it becomes the value
  on the base too. No narrower list was built: that would move the base's answer. At run, the runtime wall's refusal
  (`RunScope.Refused`) is rethrown, as on the base.

Measured (Run A, a temporary print in that catch; `items/rows-unplannable-<lane>.tsv`): two asserts a lane whose rows
cannot be planned, both `MappingResolutionException`, on the list:
- `executeProjectWithNestedDerivedProperty`: passes on the base on its equal texts alone.
- `graphFetch::tests::milestoning::testMilestonedProperty`: fails on the base too.

No other class, no unlisted class and no Java exception in either lane.

**Item 2: no row verdict FAILS, whatever the texts say.** One marked switch, `SqlTextRuns.NO_ROW_VERDICT_FAILS`, ON: a
door's assert whose rows were not planned or not read, or whose replay the referee declined, fails. The arm's 38 keep the
base's rules (their equal texts hold before any appeal). Measured (Run A, both lanes alike):
- DuckDB 2,272 / 284 / 7, H2 2,143 / 419 / 7.
- **5 verdicts move a lane, not 1:**
  - `executeProjectWithNestedDerivedProperty` goes from pass to fail, as predicted.
  - The four `planProject*` go from pass to fail, by item 4's rollback. The body's other statements do run; the harness
    then rolls back the failed body's writes.
- The messages are E2's (the same 30 moves a lane) and no other. The other no-row-verdict asserts already failed, and
  their texts differ, so their sentence is unchanged.
- To keep the four, a choice for the user:
  - the harness keeps a failed body's writes (it rolls them back by design: "a body judged on a half-seeded session is
    no verdict");
  - or those four tests' rows stand on a table they do not seed.

**The audit's enumerations.** `SqlTextAtTheDoor.enumsHeld` replaces the silent drop. A column of our rows typed by a
qualified name the door's set does not hold (an enumeration the superset missed, or a class) fails by name. No corpus
assert hits it in either lane.

**Item 3: the four text-shaped things in `planJudgedAtEdge`.**
1. **The `EDGE_TEXT` fold** behaves exactly as `MESSAGE` does (`HostSides.Fold`: `any()` and `joins()` are true for
   both): the compiler joins a side's literals, the ruled carve-out Q-S7a. As data, a fact about each compared side
   ("its literals may be joined at planning"): carried by the test planner without knowing what it means, but still the
   carve-out. Deleted, the generic path takes an ordinary assert's fold, `TOKENS` (`HostJudge.ask`): a golden written
   as joined literals is joined by the database, one statement read at the verdict step. Run C measures it.
2. **Compared sides only a String constant or a String-to-one side.** The door claims only asserts whose two sides are
   texts (`SqlTextAtTheDoor.aText`), so the check repeats the door's in the test planner. Deleted, a compared side of
   another type would be planned as any side and reach the edge, which reads each compared side as one string
   (`SqlTextReferee.scalarString`) and fails the assert by name where it reads none. Run C measures it.
3. **The literal origin `"REFEREE_OURS"`** is a census label: `Verdicts.deferredTextOrigin` names the statement-origin
   bucket the run counts the verdict step's statements under. As data, the door names its bucket on the node. Or
   deleted with the bucket: the rows are ordinary sides, counted under the step's own origin.
4. **`counted = family != null`** is a census line: `AssertRuns.judge` counts `VerdictCensus.sqlTextRouted`. As data, a
   boolean the door writes on the node, in place of deriving it from `family`. Or deleted with the line.

Neither 3 nor 4 decides a verdict.

**Run C, measuring 1 and 2** (build tree only, on `c27b56a`, reverted): the generic path's four `EDGE_TEXT` folds became
`TOKENS`, and the String-only acceptance of a compared side was deleted.
- No verdict and no message moves against Run A, on either lane.
- 82 more statements a lane under `referee_ours` (DuckDB 1,715 → 1,797, H2 1,675 → 1,757): the goldens written as
  joined literals, now joined by the database and read at the verdict step.
- So both can go: the fold costs 82 small reads a lane, and the check repeats the door's.

## E3 revised: the price, on the E2 items, after the audit of E3 (`e3r/`; code `d740539`, measured as Run B3)

What changed from E3's first pass:
- E3's code re-applied on the items, so a door's assert with no row verdict fails (`e789a30`).
- The audit of E3's corrections:
  - **The mis-claim** (`d25ede3`, then `d740539`): `SqlTextVerdicts.findPlanProducer` finds no plan-text producer for a
    side that executes the plan through its lets (`executesAPlan`). It is the one predicate the arm's gate (`mayArm`),
    the arm's plan-text claim, the door's `planText` and the look-through use.
  - **The handle refused by name** (`c83962c`):
    - A handle handed alone at its let's turn stands unanswered.
    - A statement that reads one is refused with S427's sentence (`TextFreeEnginePlans.holdsAHandle`), whether written
      in place or through a let bound to it, but not where it is the plan an `execute` runs.
    - A let of one that nothing reads is refused at the door (`SqlTextAtTheDoor.marked`).
  - The temporary prints are below.

Two intermediate runs are recorded rather than hidden:
- **Run B (`d25ede3`)** had a first look-through-only fix and refused every bare handle. It did not unclaim the
  m2m2r test: the door claims it through the direct producer search, which `findPlanProducer` now closes. It also
  refused that test's helper let, which the plan-execute peel needs.
- **Run B2 (`c83962c`)** kept the narrowed handle rule but still had the look-through-only fix.

**Measured (Run B3, both lanes alike):**

| | pass | fail | skipped | accepted |
|---|---|---|---|---|
| DuckDB base / E3 first / E3 revised | 2,277 / 2,265 / 2,270 | 279 / 294 / 289 | 7 / 5 / 5 | 50 / 49 / 49 |
| H2 base / E3 first / E3 revised | 2,148 / 2,136 / 2,141 | 414 / 429 / 424 | 7 / 5 / 5 | 44 / 43 / 43 |

### (a) Newly failing: 19 a lane, the same on both (`e3r/newly-failing-<lane>.tsv`)

On the base, 16 passed, 1 was an accepted divergence and 2 were skipped:
- **A, 13: their asserts are shapes the door leaves to the old arm.** The arm needs our text, so the text is refused by
  name.
  - The revised door claims NONE of the 13. Not built: a claim through `->replace(..)->replace(..)` (8), through a
    message argument that prints our text (2), and `toNonExecutableSQLString` and `SQLResult.toSQLString`.
  - The base referee, with rows golden/ours (the baseline's referee probe; the same on both lanes):
    - MATCH with rows: `testSqlGenerationForAdjustStrictDateUsageInFiltersForH2` 11/11, `...InProjectionForH2` 7/7,
      `testToSQLStringWithCodeBlock` 11/11, `testToSqlGenerationMonth` 11/11, `testGroupByWithFilterFunction_noDatePath`
      1/1, 3/3, 1/1, `testDateFunctionInMilestonedProperty` 2/2, `testDerivedDateArgBiTemporalInProjectLambda` 2/2,
      `tdsExtend::testDecimal` 7/7.
    - MATCH on zero rows against zero: `testNonExecutableSQLString`, `testDateFunctionInMilestonedPropertyWithMilestonedEntity`,
      `testViewChainsWithBusinessDate`, `testToSqlStringReplaceTablesPostProcessor`.
    - DIVERGED 11/11: `testToSqlGenerationFirstDayOfWeek`, an accepted divergence on the base. It would NOT pass with
      the rows deciding; at best it stays an accepted divergence, its witness re-decided.
  - In this run, each of the 13 is refused by name, so no referee runs.
- **C, 4 that read the plan itself** (inherent: a verdict about legend-engine's plan), now refused by S427's sentence:
  - `testSQLCommentsInPlan`: a node's `sqlComment`.
  - `testDatabaseConnectionSQLPopulation` and `...Legacy`: `assertSize` of a connection's setup SQLs.
  - `testPersonToFirmUsingFromProject`: two plans' SQL texts compared.
- **1, `testPersonToFirmUsingProject`** (skipped on the base): no assert; a plan-handle let nothing reads. Refused by
  name at the door. The first E3 misfiled it under C, with an internal lowering error.
- **D, 1, `twoDBRenameColumns`** (skipped on the base): prints a plan text. Refused by name.

**Groups B and E came back.**
- `executeProjectWithNestedDerivedProperty` is no longer claimed. It passes as an ordinary `assertEquals` of its
  executed rows' JSON.
- Its helper's seed runs; its `let plan = executionPlan(...)` stands unanswered; the planner's peel runs
  `$plan->execute([], ext)` from the build. So `generateAndExecutePlan` needs NO plan handle answered.
- The four `planProject*` match again, each 11 golden rows against 11 of ours.

**What the arm did with it on the base, and why** (`fa57164`):
1. `SqlTextVerdicts.mayArm`: `findPlanProducer` reaches the helper's `executionPlan(...)` through the response let.
2. The arm claims it as a plan-text assert (`tryArmPlanText`), "ours" being the executed rows as JSON.
3. The texts are equal, so `SqlTextRuns.judge` returns `ok()` before any appeal (line 88).

The referee never ran (its rows cannot be planned on `rcorpus::Rt`). So the base passed it on real rows, compared as
JSON, through the text-equality shortcut. The narrow runs showed the door claims it through that direct search, never
through the look-through: a temporary print in `lookThrough` never fired.

### Newly passing: 9 a lane (`e3r/now-passing-<lane>.tsv`)

The referee's verdict and rows (Run B3's temporary print):
- **7 MATCH on ZERO rows against zero.** The graph compare's early return: our objects 0, the golden's data rows 0
  (`RefereeVerify.goldenGraphCompare`). The tests: `simpleExpressionWithVariable`, `...WithMultipleVariables`,
  `testFilterEqualsWithOptionalParameterDateTimeWithTimeZone`, `testFilterWithOpenVariable`,
  `twoExpressionWithConstant`, `twoRoutedExpressions`, `testSortByLambda_QueryWithParameters_Plan`.
- **2 MATCH on rows:** `testMapWithOpenVariable` 4/4 and `tdsExtend::testFunctionOnVariable` 7/7.

They are the removal of a failure in making our text (H2's untyped parameter), with evidence for 2 of 9. They are not 9
right answers.

### (b) Tests that keep passing with no text (`e3r/referee-rows-<lane>.tsv`)

- **Referee rows** (category (i)): 48 of 61 (H2: 49 of 62). Of the 48, 7 pass on zero-row matches only, the audit's
  seven. The 13 that fail are group A.
- **The census's 20:** 8 still pass, as before (the 7 union tests and `createDropTableStatement`).
- **The 31 runs:** all still pass.

### Item 2's question, after the mis-claim (Run A')

Measured on E2's form (`c27b56a`), with the mis-claim fix (`d740539`'s `SqlTextVerdicts` change, applied in the
build tree) and the switch ON:
- Both lanes are identical to the baseline in verdicts: DuckDB 2,277 / 279 / 7, H2 2,148 / 414 / 7.
- The messages are E2's 30 a lane, all in tests that fail on the base.
- A temporary print at every point where equal texts decide never fired on either lane: the arm's three
  (`SqlTextRuns.judge`) and the door's two declines (`rowsLegOver`, `underivableAt`).
- So, once the mis-claim is fixed, NO assert has equal texts, and none has equal texts and no row verdict. The switch
  moves nothing.
- Item 2's "exactly one verdict moves" was the mis-claimed test, which was never a text assert.

### The named refusal

The first E3 had 30 internal errors a lane: 29 "class query under TypedMap is not resolvable yet" and 1 "lowering not
yet implemented for TypedGetAll".
- Run B3 has 1, and it is not a handle: `scanColumns::testNonDataTypeProperty`, identical on the base.
- S427's sentence now words 116 failures a lane (87 in the first E3).
- The 167 moved messages a lane (`e3r/moved-messages-<lane>.tsv`):
  - 97 now give S427's refusal;
  - 24 (H2: 22) "oracle declined";
  - 22 the rows read's own `DataError`;
  - 16 are refused at planning (one target per verdict step);
  - 7 (H2: 10) "rows underivable";
  - 1 (DuckDB) a ROW divergence (`withPlatform`).

### (d) What could be deleted, revised (`e3r/edge-unreached.txt`)

- **Edge classes.** Service registrations are now roots. `EngineMount` is the shipped server's legend-engine mount
  (`core/src/main/edge_server/META-INF/services/com.legend.server.MountProvider`), so it stays.
  - With `PlanText.spell` moved beside `PureMessages`, a refactor not done: 15 classes, 3,211 lines, plus about 974
    lines of `EnginePlans`.
  - Without that move: 9 classes, 1,433 lines.
  - The kept `EnginePlans` (DDL texts, seed SQL) is still installed by `EngineProjectAudience`. That door is product
    by ruling D12 and is unmeasured here; it still answers plan texts and handles through `EnginePlanTexts`.
- **Guards** that name a deletable class (simple name, comments included): `ArchitectureTest`,
  `CodeShapeGuardrailTest`, `CompatSpellingGuardTest`, `HarnessDisciplineTest`, `JavaEvalLedgerTest`,
  `OneEqualityGuardTest`, `ParkedWorkLedgerTest`, `SystemArchitectureTest`, `SystemJavaEvalLedgerTest` (nine). The
  audit's seven also count classes that name `EnginePlans` and `EngineMount`, both of which stay. Deleting moves guard
  rows, on the user's word.
- **The text machinery the audit names:**
  - `BodyDriver.planHostSide` calls `EngineTextGates.marking(env, "SIDE", true)` and `restoreMarking` on every side
    it plans. That sets the statement-origin census label `SIDE` on the environment's `TextCollector`, and does nothing
    where no collector is installed (no arm planning). With the arm gone, it is dead code and a census label: data, or
    deleted with it.
  - `JudgePlans.evalSide`'s collector branch is the arm's alone.
  - `EngineTextPlanning` (203 lines) is kept alive, once the arm goes, only by the door's reaches:
    - `unpagedRead`: a typed-tree rewrite (`AssertVerdicts.unpagedRead`, navigation and rebuild, nothing
      evaluated). A typed utility that could be public.
    - `enumsOf`: a model read (`JudgmentFacts.enumsOf`). A model utility that could be public, or the door's own.
  - `LetPlanner.rhs` is a 4-line typed accessor, which could be public on the typed tree.
  - `RefereeCopy.DATABASE` is a constant naming the referee's database (H2), the referee's own.
  - None of the four plans anything.
  - Line counts:
    - Test runner: `EngineTestText` 53, `NoEngineTestText` 52, `EngineTextGates` 79, `EngineTextPlanning` 203,
      `TextCollector` 39, `TextAsk` 27, `TextPlanned` 13.
    - Compatibility: the arm, `SqlTextVerdicts` 1,631 and `EdgeEngineTestText` 160.
    - They go together once the 38 shapes move to the door, with the options' plumbing and the `SIDE` marking replaced
      by data.

### The plan-execute peel (item 6), as observed in the code (not run, not changed)

- `FramePlanner.chain(ec, letPrefix, specs, env, testBody)` peels `execute(plan, values, ext)` to the plan's
  `executionPlan(...)` build when the plan traces to one through the lets and the values are empty. Otherwise it
  throws by name. The condition reads nothing about the door: `testBody` only places the lets.
- It is reached on lite's product road: `ProductStatements.prepare` installs `StepAfterInlining.REFUSING`, but its
  inlining (line 154) splices a `.values` read over an inline execute call (`ResultEnvelopeSplice.valuesRead`,
  `Handle.isExecute` covering both execute spellings) through `ProgramFrames.inlineExecute` →
  `FramePlanner.chain(..., testBody=false)`. That happens before `StepAfterInlining.handed` (line 180) sees the
  statement.
- So `executionPlan::execute(executionPlan(|q, M, RT, ext), [], ext).values` very likely has a product answer, while
  S427 says the handle is refused on every door that installs no step. A bare one is refused, not peeled.
- My first E3 report's "reached only through the compatibility doors" was wrong.

### The temporary prints (build tree only, each reverted after its run, never committed)

1. Run A: one line in `AssertVerdicts.planJudgedAtEdge`'s catch, `[spike-e2i-unplannable]`.
2. Runs B, B2, B3 and A': the referee's row counts.
   - `RefereeVerify` holds a `PROBE` array, set where `goldenRowsCompare` and `goldenGraphCompare` fill golden and
     ours, and where `pageMembership` reads the population. The anchors are the baseline's `refprobe_apply.py.txt`.
   - The counts are appended to `ReplayReferee.spikeD3`'s line and reset after it.
3. Two narrow runs (one test each): a print in `SqlTextVerdicts.lookThrough` of the inlined tree, which never fired.
4. Run A': a `[spike-eq]` line at every point where equal texts decide.
5. Run C's two edits (`EDGE_TEXT` → `TOKENS` and the String-only check deleted, in `planJudgedAtEdge`) were a
   measurement, not committed.
