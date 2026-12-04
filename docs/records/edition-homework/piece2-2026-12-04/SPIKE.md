# Piece 2's spike: a test body planned as a product program (2026-12-04)

*The spike of `DESIGN.md` section 5, on `claude/spike-piece2-f4703r` (from `claude/c07-wip-z7trsb` at `71ecff4`).
Nothing here lands; it is read and judged. Every number is measured on this container (4 cores), each corpus lane run
alone, against the working branch's committed rosters (its suites green: DuckDB 2,282 pass / 276 fail / 5 skipped, H2
2,153 / 411 / 5).*

## The numbers first

| | Base (this container) | Step 1 | Step 2 | Step 5 (all of it) |
|---|---|---|---|---|
| Corpus DuckDB: newly failing / newly passing | 0 / 0 | 21 / 0 (after the spike's own bugs fixed; 19 once `TestKinds` read a helper's guards) | 19 / 0 | 19 / 0 (same set) |
| Corpus H2: newly failing / newly passing | 0 / 0 | 1 / 13 | 1 / 13 | 1 / 13 (same set) |
| Corpus DuckDB pass, seconds (the pass action alone) | 93.0 | 96 (wall, with a compile) | 99.4 | 91.0 |
| Corpus H2 pass, seconds | 57.5 | 63.6 | 60.0 | 61.8 |
| PCT channel A, DuckDB and H2 | green | green | green | green |
| PCT channel B (DuckDB) | green | 2 targets red (a spike bug, fixed) | -- | lite grammar census red once |
| Core tests | 23/23 | 23/23 | 23/23 | 22/23 (3 tests pin a product DuckDB plan that is not single-threaded) |
| Test runner's tests | green | 2 targets red (causes D-F, H) | -- | 4 targets red (the target rule) |
| Compatibility's tests | green | 1 test (cause G) | -- | + 2 (the target rule, cause I) |
| `ProgramKinds` questions `PlanMaker` asks | 13 | 13 (none for a side) | 13 | **1** (`plan`) |
| Main code, lines (against the base) | -- | +444 / -45 | +484 / -51 | +589 / -202 |

The bounds: DuckDB under 100 s, H2 50 to 60 s. On this container the base itself reads 93.0 and 57.5 (the brief's 74
and 47 were another machine's). The spike's DuckDB is within run-to-run noise of the base (91.0 to 99.4); H2 is 2.5 to
6 s slower, just over its bound.

## What was built, step by step

### Step 1: the host judge's asserts as read statements of one program (MADE, DuckDB and H2)

- **The test planner writes the program** (`TestDoor.Written`, `HostAsserts.write`): each statement-root assert the
  host judge classifies is replaced in the body by its sides, each a statement. The classification
  (`AssertVerdicts.planHost`, the judgment records) is unchanged; nothing of a side is planned by the judge
  (`HostSides.plan` writes it, `JudgePlans.written`).
- **The product plans it, asking nothing about asserts**: `PlanMaker.program(..., reads)`, a product planning option
  -- the places of the statements whose answers the caller reads. Each is planned exactly as a program's last
  statement is (`planStatement`, `answers = last || read`) and held as a new `PlannedStep.Read(statement, node)` the
  program does not send. No `ProgramKinds` question is asked for a side; `TestKinds.plan` sees an ordinary statement.
- **The test planner reads the rows**: `TestDoor.planned` gathers each assert's reads and places its verdict step
  where its last read stands (`HostAsserts.completed`; the shapes from the product's own typed read,
  `JudgePlans.read`). The run is unchanged: the host judge reads the declared statements' rows.
- **Not moved in this step** (still the judge's side road): branches (`if` with asserts), `assertError` (F2),
  edge-judged asserts' carried sides, the database judge (step 4).
- Fixes the spike needed on the way, each one rule: a printed side's operand is the statement (the print rule); a
  value let's lineage handle registers its rows on every program (`PlanMaker.planLet`, the judges' let loop did it
  for sides only); a statement whose asserts are below its root (a helper's guards) is planned as a value
  (`TestKinds`); the edge reads a graph as the product answers it, one object per row (F3).

### Step 2: the let and frame rules (MADE; moved nothing measurable)

- Each statement's own lets: by construction -- a side is a product statement now (`ProductStatements.prepared`'s
  fresh environment, the lets it reads), so the judges' shared `queryLets` no longer reaches any host side.
- One definition of "read": a source URL's `${name}` counts (`ProductStatements.templateReads`).
- A let read after a later effect is held at its turn: `LetPlanner.Kind.HELD`, any relation-valued let (the raw grid's
  `STAGED_GRID` generalised), staged as a `stage()` let is.
- A frame pasted more than once into one statement read by reference: the product's own `Recorder.again`, which
  every host side now goes through (counted per statement the database runs: each side is one).
- Moved on both lanes: nothing beyond step 1 (the corpus holds no body this rule changes).

### Step 3: F1 (b), `let r = execute(...)` written as the query it runs (NOT MADE)

Not built, because the measurement before building showed (b) is not the smaller change it looked like:
- The READ half of a frame is already the compiler's product rule: `compiler.spec.ResultEnvelopeSplice` turns
  `$r.values` into the frame's query chain (`FramePlanner.chain`, from-wrapped), and every program's inliner applies
  it through `ProgramFrames.Recorder`. Writing `let r = <the query>` and `$r.values` as `$r` at the test planner would
  be a second copy of that splice.
- What keeps a test-only frame arm (`TestKinds.frame`, `PlanMaker.planLet`'s `FRAME -> throw`) is three things the
  rewrite cannot express: the run AT the let (Pure evaluates the let there, the host's eager `Check`); the envelope
  reads other than `values` -- `$r.activities` (the SQL the frame ran) is read 97 times in legend-engine's Pure
  sources against 4,517 `$r.values` reads, and a rewrite to the bare query has no activities; the activity's stamp.
- What it would take: (a) instead -- move `TestKinds.frame` into `PlanMaker.planLet`'s FRAME arm for every program
  (the product admits a let-bound `execute` as a let of a query: its run at the let, its envelope, its stamp), the
  query door's refusal kept or lifted by the user. That is a product feature, not a rewrite; about 150 lines move, no
  test question is asked. (b) is viable only if `activities` becomes a product function of a query.
- Measured on the way: the one corpus test whose side IS an `execute(...)` (`testWithParameterToClassNestedSelect`,
  both lanes) newly fails -- "an execute(...) run where it stands, its result the value asked for": a written side
  that is a frame run is refused by the test library's kinds. Under (a) it is an ordinary statement.

### Step 4: the database judge, a segment's asserts as one statement (NOT MADE)

Not built: a real database judge on the new road is a build, not a spike step, and the session's time went to
measuring steps 1, 2 and 5 on every suite. What was established instead:
- **The shape is already there.** `AssertConditions.assertAsPredicate` gives each assert's Pure condition as typed
  natives (`assert`, `assertFalse`, `assertEquals` as `==`, tolerance as `abs(e - a) - abs(t) <= 0`); a segment's
  asserts are then ONE Boolean collection the test planner writes (`[c1, c2, ...]`), read like any side with
  `PlanMaker.program(..., reads)` -- the same mechanism step 1 built. Its frames would be counted per statement by the
  product's `Recorder.again` (one statement, a frame read by several conditions once, by reference), which is the rule
  the design asks for and what `VerdictSql.batch` does today by hand.
- **What is missing, each a piece of the build:** (1) the failure RECORD -- today's fused member carries its sides'
  values for the message (`VerdictBatch` members' reports); a Boolean row has none, so a failed condition must read
  its sides (a second read, planned with the program, read only on failure); (2) the keyed members (a raw grid's
  report), the raising members (split into runs at each member that may raise, `raisingRuns`) and the budget split
  (`withinBudget`) -- each a reason today's fusion makes more than one statement; (3) assertError's raised-as
  wrapper; (4) branches. None of them needs a `ProgramKinds` question; all of them are the test planner's writing.
- **Not measured:** whether the product lowers a collection of whole-side comparisons as one statement on every
  database (H2 has no LATERAL; ClickHouse stages a WITH read twice). That is the first thing the build must probe.

### Step 5: the remaining `ProgramKinds` questions (MADE, each one rule; one needs the user)

`PlanMaker` asked `ProgramKinds` 13 questions on the base (14 textual reads); it asks ONE now, `kinds.plan` (the
statements only a test's program holds: effects, seeds, frame lets, and the steps of the judges not yet written as
statements). `ProgramKinds` holds `plan` alone. Each deleted question, its one rule, and what moved:

| Question | The one rule (where it lives now) | Moved |
|---|---|---|
| `plannedAhead` | the first step that reads the catalog decides the program's registration there (`ProgramState.place`) | nothing |
| `targetOf` | a statement whose PREPARED body reads the system store alone runs on the catalog beside the program, its model registered first; a staged let's rows read there are spliced (`PlanMaker.besideOn`; by the resolved stores, where `BodyClass.storesOf` scanned the typed tree) | nothing |
| `catalogPreloaded` | the query's planning option `PlanOption.CATALOG_PRELOADED`, set by the runner that preloaded; the corpus's preload unchanged | nothing |
| `answersAsATest` | each answer one rule for every program: code around frames placed outside a store query; a no-value constant answers no row (Pure's `[]`); a last handle answers no value; an `execute(...)` answer reads its frame; an unplanned effect gets the product's refusal | corpus nothing; core nothing |
| `ownsItsTarget` | the runtime's target with its declared setup, for every program; a database made in process carries the dialect's repeatable session statements on every program (DuckDB's `SET threads TO 1`) | corpus nothing; PCT A nothing; core 3 tests, test runner 4 targets, compatibility 2 tests (below) |

`ownsItsTarget`'s rule is the one that does not hold as written. Two things break, both measured:
1. **DuckDB's repeatable session.** The test's target is `Targets.repeatable` (one thread, so a scan's order repeats,
   G10); the product's is not. With the product's target alone, 1,427 DuckDB corpus tests fail ("a plan whose steps
   name different targets": the test library's seeds and the old-road verdicts still name the repeatable target).
   With the product's target made repeatable too, the corpus is back -- but every in-process DuckDB product query runs
   on one thread (`PlanMakerDuckDbTest.aTestPlansSessionRunsSingleThreaded_aProductPlansDoesNot` and two more pin the
   opposite). **The user's to rule**: a product query on one thread, or two targets.
2. **The declared setup on a held session.** The product's target carries the runtime's declared test data as a
   `PER_ACQUISITION` load; a session the test runner HOLDS (it seeds the body itself) refuses a load it did not run:
   "the plan's target names 1 load(s) [PER_ACQUISITION] that a session the caller holds ... does not run" (test
   runner: `JudgesOnPlansTest`, `JudgesOnPlansH2Test`, `SentStatementsAreThePlansTest`, `AssertBarTest` on SQLite;
   compatibility: `CatalogTurnFailureTest`). One target needs the test runner's held sessions to run the target's
   loads in place of its own seeding -- a change to the run, not the planner. Not done.

## Every moved verdict, by cause

Corpus (both lanes, identical after steps 1, 2 and 5; the rosters committed on the working branch are the base):

| Cause | DuckDB | H2 | Examples |
|---|---|---|---|
| **A. Row order of an unsorted result.** A side reads `$result.values->at(0).rows.values` (or `rows->at(n)`) of a result no sort orders. The judges' side road stabilised a grid's scan order (`ScanOrder.stabilize`, "a feature of the assert surface", the map's difference 15); the product's statement does not, and DuckDB returns another order. H2 returns insertion order either way. A real difference: either the product orders an unsorted relation by its scan, or these tests are recorded as order-dependent (Pure's answer is the database's order). | 18 fail | 0 | `advanced::forced::filter::testFilterMappingWithProjectionOverlappForcedCorrelated`, `testCompositionInProject`, `testProjectionDeeper` |
| **B. A side that is a frame run** (`execute(...)` as the assert's argument): refused by the test library's kinds as a statement ("an execute(...) run where it stands, its result the value asked for"). F1's arm. | 1 fail | 1 fail | `query::qualifier::testWithParameterToClassNestedSelect` (the only one) |
| **C. A helper's asserts below a statement's root, planned as a value.** The base refused these by name ("an assert its judge planned no verdict step for"); with the one `TestKinds` rule the statement is a product value statement. They now PASS on H2. Not checked: whether the helper's inner asserts are each judged in the product statement or the statement only runs -- the build must look. | 0 | 13 pass | `toPostgresModel::tests::testConvertLiteral`, `testConvertColumnName`, `testDataGeneration::tests::testGenerateNecessaryTableColumnsForSingleTable` |

Moved and fixed in the spike on the way (spike bugs or one-rule fixes, none left): 758 printed sides written whole
(the print rule: the operand is the statement); 54 lineage sides (`scanColumns`/`scanRelations`: a value let's handle
rows were registered by the judges' let loop alone -- now `PlanMaker.planLet` registers them for every program); 151
`serialize(...)` sides (F3: the edge read one JSON cell; the product answers one object per row -- the edge now reads
that); 2 helper-assert statements on DuckDB (cause C's rule).

PCT channel A: DuckDB and H2 green after every step. Core (`//core:core_tests`): 23/23 green after steps 1 and 2.

The other suites, after steps 1-2 (and the one spike bug fixed after, a constant side typed `Any`, which broke PCT
channel B's grammar census's `letFn::testLetWithParam` and `LiteralChannelTest.anyMeetsTyped`):

| Cause | Where | Tests |
|---|---|---|
| **D. Instances compared by keys or identity.** The judges' identity lane (`withInstanceIds`, `canonAsk`) has no product counterpart: a product statement answers an instance's values, not its key or identity. | test runner, `AssertBarTest` | `instancesAreComparedByTheirKeysOrTheirIdentity` (`assertEquals(^p::P(id=1,d=1.5D), ^p::P(id=1,d=1.5D))` now fails), `theLastFamiliesAreTypedOrRefusedByName` (`assertContains([$n], $n)` now fails) |
| **E. A list as a carrier** (`list([1,2])` vs `list([2,1])`): the side road's list carrier compared in order; the product's statement answers the list's elements. | test runner, `AssertBarTest` | `theLastFamiliesAreTypedOrRefusedByName` |
| **F. A caller's message joined by the compiler** (`Fold.MESSAGE`): the product plans `'a' + 'b'` as SQL; the test pins the compiler's join in the plan. | test runner | `AssertBarTest.aComparedJoinIsTheDatabasesAndAMessageKeepsItsJoin` |
| **G. The edge's serialize refusal replaced** (F3): the test pins the refusal of several rows that the edge now reads as the product's answer. | compatibility | `JsonWalkSidesTest.anExecutedSerializesValues` |
| **H. A verdict refused as unplanned** under a judge mode the test walks (not chased) | test runner | `VerdictIdsTest.everyVerdictOfABodysPlanHasItsOwnIdUnderEachJudge` |
| **I. Batching**: a printed side batched with its assert's other sides (`HostSideBatching`) is no longer batched -- a written side is its own statement | compatibility | `UpstreamPrintsTest.printedSidesAreBatchedAsAnySideIs` |

After step 5 (the target rule): the causes of `ownsItsTarget` above (core 3, test runner 4 targets, compatibility
`CatalogTurnFailureTest`, `PlanHandleAtACompatibilityDoorTest`); PCT channel B's lite grammar census once (base-level
strict-typing refusals listed, not chased). Guards: none was edited; the guards that pin what this deletes
(`OnePreparationTest`-style pins of the side road, `ProgramKinds`' members) were not run as a gate and are not
re-pinned.

## Forks

- **F1** (`let r = execute(...)`): (b) is a second copy of a rule the compiler already owns, and cannot carry
  `activities` (97 upstream reads); (a), the product admitting a let-bound `execute`, is the smaller and only
  complete design. One corpus test (cause B) waits on it.
- **F2** (a side whose planning fails): not changed -- `assertError` stayed on the judge's road, because its subject
  IS the raise and `PlanMaker.program` fails the whole program at planning. Measured for the host's other asserts: a
  side's planning error is now the body's refusal at planning, not a raise at its turn; no corpus or PCT verdict moved
  by it (no body in them depends on a later assert's planning raise reaching its turn). For `assertError` the build
  needs one product rule: a statement that fails to plan is planned as its raise at its turn -- which the product does
  not have, and which the user would rule.
- **F3** (the shape a side reads): the host judge reads what the product answers -- a graph one object per row (now
  joined at the edge and in `SideShapes.objectsShape`), a value as `VALUE` rows. It moved 151 corpus `serialize`
  sides until the edge read the product's shape, then nothing; it costs the identity lane (cause D), the list carrier
  (cause E) and the scan order (cause A).

## Verdict

**The design holds for the host judge.** A body's asserts written as statements of one program, planned by
`PlanMaker.program` with no question about tests, run and judged: on the corpus that moved 19 DuckDB verdicts (18 of
one cause, scan order) and 1 H2 verdict, and turned 13 H2 refusals into passes; PCT channel A and core moved nothing.
The planner asks `ProgramKinds` one question now (`plan`), from 13; four of the five removed questions became a rule
that moved nothing, and the fifth (`ownsItsTarget`) is a real decision, not a mechanism: one target means either a
single-threaded DuckDB product or a test runner whose held sessions run the target's own loads.

**What it does not show yet:** that the code goes down. Main code is +589 / -202 lines, because the judges' side road
is still alive for branches, `assertError`, edge-judged sides and the whole database judge; nothing of it could be
deleted until those move. The deletion the design promises (`BodyDriver.ExecEnv` and its side road, `JudgePlans`'
side planning, the judges' let loops, the second frame planning: about 1,000 lines) is real only after step 4.

**Timings** (each lane alone, the pass action's own seconds): DuckDB within noise of the base on this container
(91.0 to 99.4 against 93.0), H2 2.5 to 6 s slower (60.0 to 63.6 against 57.5). Every side is one more statement, and
`HostSideBatching` no longer fuses an assert's sides (2,275 round trips against 892 by its own measure); the build
would write an assert's sides as one statement (the batching becomes the test planner's writing, as step 4's segment
does), which is where H2's seconds come back.

**The real build, in order:** (1) the host road as here, plus scan order decided (cause A: the user's) and the
identity lane and list carrier as product answers or recorded differences (D, E); (2) branches and `assertError`
written the same way (F2's one rule); (3) the database judge as one written statement per segment, its failure
records read on failure; (4) F1 (a); (5) then delete the side road, `TestKinds`' remaining kinds where the product has
them, and the `ownsItsTarget` decision as the user rules it. Each piece moves a measured, small set of verdicts; none
needed a hook.

## Addition (the orchestrator's): the corpus's SQL-text asserts, and the referee's copy of a test's setup

**Measured.** An edge-judged assert (`TypedJudgedAtEdge`) has compared sides and carried sides. Its **compared sides**
have been written as read statements since step 1 (they reach `HostSides.plan` with nothing pre-planned) and moved
**no** verdict on either lane. Its **carried sides** were planned by `EdgeJudgedPlans` on the judges' road until
commit `1ce2d06`, which writes each as a read statement after the node's carried lets. The edge's hearing at the
verdict (`testexec.EdgeHearing`, the harness's replay of the golden) is unchanged, and the referee is not in the
program. That commit moves about 660 verdicts on each lane, all of them SQL-text asserts: DuckDB 680 newly failing,
H2 667 (13 newly passing, as before).
- About 617 per lane: the referee declines its replay ("column arity differs: golden 2 vs frame 1", `RefereeVerify`):
  `assertEquals` 294/298, `assertSameSQL` 184/193, `assertEqualsH2Compatible` 135/128.
  Examples: `moveFilterInOnClause::failMoveFilterInOnClauseJoin`, `structure::testMultipleIsolationWithSameProp`,
  `contractmoneyscenario::test1`.
- About 30: "scalar-shaped result returned more than one row" (`testAdvancedDerivedProperty`).
- About 10: a rows-type mismatch (`testAggToManyWithAverage`).

The likely cause, not verified: the node's `context` (the frame a carried side is read under, `EdgeJudgedPlans.underContext`) has no
place in a written statement, so the product reads `$result.values` its own way, not as the frame the golden ran. A
carried side's planning failure (`listedFailure`, handed to the edge as a record) also has no place: it now fails the
program's planning (F2). So carried sides need the context as part of the written statement (a `from` around it, or
the frame let it names) and F2's rule, before they can be reads.

**Read from the code: the referee's copy of a test's setup does not depend on the judges' second walk.** It is built
inside the product planner's own loop, by `TestKinds` (the one remaining `ProgramKinds` question, `plan`):
- `seed()` pairs each seed `Load` with `RefereeCopy.of(steps, load)`, built from the `CsvSeed.Step`s: the author's SQL
  blobs as written, and the rows re-written in the referee's dialect.
- `close()` keeps each effect statement's `EffectPlanner.Statement.recorded` text (the referee's spelling of DDL, the
  authored raw SQL) beside the `Effect` node.
- `TestDoor.planned`'s one "do you record?" branch (`edge.records()`, with `unseededLoads`) files both by step index
  as the edge's extensions.

It does depend entirely on the effect and seed planning, because it reads two inputs the plan does not keep:
- the authored text of a seed's SQL blob, which the plan's `LoadStep.Statement` holds only translated into the
  session's dialect;
- an effect's `recorded` text, where the plan's `Effect.Script` holds only `executed`.

The rows are already in the plan as data (a `LoadStep` by reference and digest, with its table), so the referee could
write them in its own dialect after planning. **It could be built after planning, from the plan's own effect and seed
steps, if those steps carry one more field each: the statement as the author wrote it (data, beside the executed
text).** Then `RefereeCopy`, the referee half of `EffectPlanner` (`recorded`), the `Seeded` pairing, the effects and
seeds maps in `TestKinds`, and `TestDoor`'s `edge.records()` branch move to the harness, which reads the plan. That
field is the one plan change; the harness owns the rest.
