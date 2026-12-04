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
