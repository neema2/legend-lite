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
