# Piece 2A's spike: the structure of "a test body planned as a product program" (2026-12-05)

*A spike on `claude/spike-piece2a-f4703r` (from `main` at `837c14a5`), the brief of the orchestrating session; its
brief was `audit-SPIKE.md` (the independent audit of the first spike, `origin/claude/spike-piece2-f4703r`). Nothing
here lands; it is read and judged. Every number below is measured on this container (4 cores), each run alone, unless
it says "read". The verdict measures' raw files: the commits named below and the logs kept in the session's
scratchpad (`logs/`), not in the repository.*

## Round 2 (the audit `audit-SPIKE.md` on `claude/c07-wip-z7trsb` at b15b5ca7; the orchestrator's ten items)

Every number here is from a run on this container; the run logs are committed under `logs/` (its README names each
run). Round 1's section follows unchanged except where round 2 corrects it (marked).

### The numbers first (round 2's head)

| | `main` | round 1 (bb86bbb9) | round 2 |
|---|---|---|---|
| Corpus DuckDB: verdicts moved against `main` | -- | 19 | **12**: 11 positional (cause A (b)), 1 frame-run side (B) |
| Corpus H2: verdicts moved | -- | 2 | **2** (B, and C' fail -> pass with 2 of 2 verdicts) |
| Vacuous passes (both lanes) | 0 | 0 | **0**; no pass lost a verdict against `main` |
| Retiring `ScanOrder` for BOTH judges (item 8), against round 2 | -- | -- | corpus DuckDB 0, H2 0, PCT A 0, PCT B 0, core 0, test runner 0, compatibility 0 more |
| Test runner and compatibility tests red | 0 | 3 | **3** (the same three moved answers) |
| PCT A and B | green | green | green under the retirement run (round 2's head; 20 of 20 targets) |
| Main lines against `main` (measure files `Spike*` left out; `ScanOrder`'s and `TestKinds`' measure lines in) | -- | +646 / -131 | +751 / -130 (core +134 / -39, test runner +560 / -90, compatibility +57 / -1) |
| `kinds.` reads in `PlanMaker` / the planner reading "am I a test" in `answer` | 14 / -- | 11 / 1 | **11 / 0** |
| `ProgramKinds` as a measured hook (item 10, by grep, the guard unchanged) | hooks 26, call sites 230 | 26, 228 | **26, 228** (pinned measure: hooks 25, call sites 217) |
| Guards red: core / test runner / compatibility | 0 / 0 / 0 | 0 / 1 / 17 | **0 / 1 / 17** (sorted below) |

### The fixes (items 1 to 7), each measured

1. **Cause A's whole-list routing tests (S131) -- FIXED, 7 move back to pass.** The audit's diagnosis was half right:
   `OrderView` does answer DEFINED, but not at `executeInternal(...)` -- the door already sees the inlined
   `execute(|eval(|firmGetAll()->project(...)))` (probed: `PROBE let result callee meta::pure::router::execute arg0
   TypedLambda ... TypedEval[... TypedProject[source=TypedUserCall[firmGetAll ...`). The user function inside the frame's
   lambda (`firmGetAll()`, a call with no input) is DEFINED to `leastOrdered`. Fix, under S131, at the door
   (`UpstreamTestBodies.frameLetsSeen`): the order rule reads a let that answers an execution envelope (`Result`) and
   calls a user function with those calls inlined (`UserCallInliner`), so the frame's query is in sight. The rewritten
   assert is the door's as before (assertSameElements). Moved: `query::routing::testSimpleEval`,
   `testEvalFunctionAsVariable`, `testCompositionInProject`, `...InGetAll`, `...InGetAllAndColSpecs`,
   `...InFilterCondition`, `...InProjectAndNestedFilter`: fail (round 1) -> pass (DuckDB). Nothing else moved on either
   lane (`logs/r2b-*`).
2. **A written side that is a handle -- refused by name** (`PlanMaker.answer`: "... is an orchestration handle (T): it has
   no value to read"). Moved: nothing (no such side in any suite).
3. **The below-the-root arm -- main's refusal restored.** The first spike's widening (a non-let statement whose asserts
   sit below its root planned as a value) is reverted: such a statement is refused by name again ("M6-M8: an assert its
   judge planned no verdict step for"), so a Runtime- or Connection-typed one can no longer be planned as nothing. A
   written side that holds a helper's guards is planned by the written arm, which comes first. Moved: nothing.
4. **Mixed asserts -- every statement the step sends is declared** (`TestKinds`: `TestPlan.statements(step)`, as `main`
   declares every verdict step). Measured: DuckDB 2,399 asserts declare more statements than their written reads (2,454
   statements; 339 read the catalog), H2 2,377 (2,432; 339). (The count is wider than "kept sides": a message or a print
   is a statement of the step too.) Moved: nothing -- the corpus preloads, so no catalog placement could differ; on a
   run with no preload the kept catalog reads are now placed after the model's registration, as on `main`.
5. **F2 -- the exact rule, and the program left clean.** *A written side whose planning raises an error that
   `Failures.atItsTurn` keeps -- an `AssertFailed` with no unjudged reason, ANY `DataError`, or a `LegendError` whose
   record's code is a `CompileKind` marked raised at run -- is its assert's raise at its turn; the assert's later sides
   are not planned. Any other error refuses the body at planning (rethrown).* It now turns errors of the PRODUCT planner
   (`ProductStatements.prepare`/`planned`, the lowering) into run-time raises where they carry those codes. `answer` now
   plans and lowers before it changes the program: the catalog registration, the statement's facts (`prepared`) and its
   staged relations' steps are placed only once nothing raised. Left behind by a raise: the object sites and frame stamps
   its preparation minted, and the "reads another source" fact its lowering recorded. The catch is still broad
   (`RuntimeException`, as `HostSides.planChecked`'s): `AssertFailed` and `DataError` are runtime exceptions implementing
   the `LegendError` interface, so no narrower catch names all three. Moved: nothing.
6. **Commit 56e121b1 (lineage handle rows on every program) -- its core half REVERTED.** The registration
   (`PlanAllocations.registerHandlesIn` for a value let) is now the test door's (`TestKinds.lineageRows`, on the program's
   plan rows, for a non-last let), where the judges' let loop did it on `main`; `PlanMaker.planLet`'s `VALUE` arm is
   `main`'s again. No product program changes. Moved: nothing (the 54 lineage sides of round 1 still pass).
7. **`ofATestBody` in `answer` -- REMOVED.** `PlanMaker.answer` asks the program nothing: a read statement is answered by
   the PRODUCT's rule (`frameAnswered` false; a constant as the product writes it; an effect refused in the product's
   words). Moved: nothing.

### Item 8: retiring `ScanOrder` for both judges (measured, not decided)

`LEGEND_SPIKE_NO_SCANORDER=1` (a measure-only switch in `ScanOrder.stabilize`, never for landing) retires it for both
callers, the host judge's road (`JudgePlans`) and the database judge's (`CanonWrapSql`). Against round 2 (where written
sides already lack it): **nothing moves** -- corpus DuckDB 0, H2 0 (`logs/r2so-*`); PCT channel A and B green; core
green (it never used it); the test runner's tests (both judges) and compatibility's: only the branch's own three.
Against `main`, retiring it moves exactly cause A (b), the 11 positional DuckDB tests (`forced` x2,
`mapping::filter`, `selfJoin` x2, `tree` x2, `enumeration` x3, `map::testSequenceMapWithConfusingSetImplementation`);
cause A (a) no longer depends on it (item 1). So the ruling is: keep `ScanOrder` (and give the written road the same
order -- the test planner would compose SQL after the product lowered it, the side road the design deletes, or the
product orders an unsorted relation by its scan) or retire it for both (11 DuckDB tests fail, recorded as
order-dependent; H2 moves nothing).

### Item 9: the preload, two honest forms (sized, not built)

The audit is right: round 1's 1c is state written by a planning call (`SystemCatalog.preload`'s memo on the
`ModelContext`) and read in five places, the product's `forQuery` included, and it says "preloaded" even where exec then
refuses the preload (`CatalogPreloadTest`'s second model). It is a flag by AGENTS.md's definition. The code stays as
round 1 left it, to be replaced by one of:
- **(i) An explicit planning input with a product caller.** A server holding a model preloads its catalog once at start:
  plan `SystemCatalog.preload` and open a session for it through exec (the act `TestRunner.preload` does today, about 5
  lines, made an `Execution` entry), then plan every query of that model with a planning option naming the preload
  (`PlanOption`, as `DETERMINISTIC_AS_OF` is one; or a `TypedQuery` option), which `PlanMaker` reads where `main` reads
  `kinds.catalogPreloaded()` (3 places) and `forQuery` reads too. The corpus sets the same option from its run options.
  Size: core about +30 (the option, its reads, the exec entry), server about +40 (preload at start for a held model;
  one model a process, as now), a product test about +60. Still a flag the planner branches on, but one a product sets.
- **(ii) `main`'s form, named honestly.** `ProgramKinds.catalogPreloaded()` and the run option
  (`ExecuteOptions.withCatalogPreloaded`), documented as the test door's input (the corpus's preload, the user's rule of
  2026-12-01). Size: round 1's 1c reverted (about +40 / -45 lines back to `main`), no product change.

**The orchestrator's choice (2026-12-05, after round 2): form (ii).** `main`'s form is kept as a planning input and named
for what it is: CONNECTION DATA -- the fact that this session's database already holds the system catalog (the model's
rows committed by a preload), not a question about who is asking. Not built in the spike: it goes into the build,
where round 1's 1c (the memo read as "a fact of the model") is replaced by it.

### Item 10: `ProgramKinds` as a hook (the guard unchanged)

`OneSeamLedgerTest` does not list `ProgramKinds`. Counted by grep of main code (the guard counts invocations from the
compiled classes, so this is an estimate of what it would say): 2 implementations (`TestKinds`, `PlanMaker.NO_TEST_KINDS`),
call sites in `PlanMaker` alone -- `main` 14 (`answersAsATest` 5, `catalogPreloaded` 2, `ownsItsTarget` 3, `plan` 1,
`plannedAhead` 1, `targetOf` 2), round 2 11 (`catalogPreloaded` gone). Listed, the guard would read hooks 26 and call
sites 230 on `main` (its pins 25 and 216, the latter worked back from round 1's measure of 217 = +2 `TypedPrinted$Print`,
-1 `Edge`) and 26 and 228 here.

### The guards on round 2's head (none edited)

- `//core:guardrails` green. `//test-runner:guardrails`: `ValueTextCensusTest` -- `SideShapes` 0 -> 1 (the graph-row rule)
  and `TestKinds` 1 -> 2 (round 2's measure line).
- `//compatibility/test-runner:guardrails`: 17 red (round 1 counted 7 + 4 + 7 = 18 by listing `OneSeamLedgerTest` twice;
  it is one test with a shrink and a grow in it):
  - measure-only (7): `noNewDebugEnvFlags`, `everyHarnessPropertyIsPinned`, `staticStateIsConstantOrRegistered`,
    `thePlannerWritesNoFile`, `theFunnelPackagesAreClosedRegisters`, `theHostDoorRulesHold`, `EdgePackageBoundaryTest`;
  - shrinks only (3): `PlannerSurfaceTest.theRootDoorsAreClosed`, `SystemEditionReadsLedgerTest`,
    `SystemOneEditionFinishLineTest.everyCensusRowIsLiveOrGoneAsPinned` (all 1c's option deleted);
  - grows (7): `OneSeamLedgerTest` (`TypedPrinted$Print` 5 -> 7, with `Edge` 9 -> 8), `CoreContractLedgerTest` (count 9
    1,368 -> 1,375; count 5's doors 253 -> 254), `thePlannerEntriesAreTheMeasuredOnesExactly` (`PlanMaker.answer`),
    `broadCatchCountsPinnedPerFile` (F2's catch), `javaEvaluationSurfaceOnlyShrinks` and `thePrintDoorPlansAndRunsNothing`
    (the graph-row rule), `theLiteralJoinsServeTheCarveOutsAlone`.

### What round 2 does not change, and what is still open

- Cause B (`testWithParameterToClassNestedSelect`, both lanes) still refused: a side that IS `execute(...)` is written
  and the product refuses it. A `writable` rule keeping a frame-run side on the judge's road would win it back (not made:
  the brief listed it as F1's).
- Cause G (the graph-row rule) still reads any count of rows but one as the product's objects on the judge's road too,
  where `main` refused it; the read's `TdsResult` shape would decide it without a sniff (not made).
- The user's rulings: `ScanOrder` (item 8), the preload's form (item 9), F2 as worded in item 5, the five 1d rules,
  causes D, E, F.

## Round 1

### The numbers first (round 1)

| | `main` (837c14a5 + the measure) | this branch (head) |
|---|---|---|
| Corpus DuckDB: pass / fail / skipped | 2,282 / 288 / 5 (= the committed rosters, exit 0) | 2,263 / 307 / 5 |
| Corpus DuckDB: verdicts moved | -- | **19** pass -> fail: 18 scan order (cause A), 1 a side that is a frame run (cause B) |
| Corpus H2: pass / fail / skipped | 2,153 / 417 / 5 (= the committed rosters, exit 0) | 2,153 / 417 / 5 |
| Corpus H2: verdicts moved | -- | **2**: 1 pass -> fail (cause B), 1 fail -> pass (a list refusal of lite's H2 dialect, now judged 2 of 2) |
| Bodies refused by P1's new refusals (corpus, both lanes) | -- | **0** (by construction since P1.4's form; see P1.1) |
| Vacuous passes (fewer verdicts reported than planned, than root asserts, or than assert calls in the test's own body) | **0** on both lanes (1 false alarm, explained) | **0** on both lanes (the same false alarm) |
| Passes whose verdict count went down against `main` | -- | **0** on both lanes |
| Host sides written as statements of the program (per planning, DuckDB) | 0 | 8,918; left on the judge's road, each by name: 413 identity of instances, 240 instances, 348 a message's join, 3 an own environment, 3 an effect |
| `ProgramKinds` questions / `kinds.` reads in `PlanMaker` | 6 / 14 | **5 / 11** (`catalogPreloaded` deleted) |
| Main code, lines against `main` (the measure files left out) | -- | +646 / -131 (core +118 / -40; test runner +523 / -91; compatibility +5) |
| Test runner's and compatibility's own tests | green | 3 tests red, each a moved answer listed below |
| PCT channel A (`//pct:pct_duckdb`), channel B (`//pct:pct_channel_b`, DuckDB) | green (CI on `main`) | **green: 20 of 20 targets** (run, 4.5 min) |
| Guards (`//core:guardrails`, `//test-runner:guardrails`, `//compatibility/test-runner:guardrails`) | green (CI on `main`) | core green; test runner 1 red, compatibility 17 red: 7 the measure files alone, 4 shrinks to pin down, 7 grows (listed below; none moved) |

## How it was measured

- **The verdict measure** (commit `Spike measure only ...`, under every other commit; never for landing):
  `PureTestRunner.judge` writes one row per test body where `LEGEND_SPIKE_VERDICTS` names a file -- the verdicts the
  listener REPORTED, the verdicts the plan's steps HOLD (a branch counts its larger arm), the statement-root asserts
  (the body's shape, `A` and `X`), the `assert*` calls in the test function's OWN body (lambdas included), and the same
  through every user function it calls (memoized; library guards counted too, so it is an upper bound, not a judge).
  `HostSides` writes one row per host side planned: written, or why not (`SpikeUnwritten`).
- **Runs:** `bazel run //spec:corpus_one -- <duckdb|h2>` (the whole corpus), the same build for `main` and the branch.
  The base runs exit 0 (their rosters equal the committed ones), so a moved verdict is a moved verdict.

## P1 (must)

### 1. The silently skipped assert (the audit's 1a) -- DONE

- **Built** (commit "P1 item 1", then reshaped by P1.4's form): every written assert's verdict step is checked placed at
  the end of the test door's planning (`TestKinds.everyWrittenAssertJudged`, called by `TestDoor.planned`); an assert
  with fewer read sides than written is refused by name ("had N of its M side(s) read: its verdict step was not
  placed"). A written side that is a store write is refused by name (`PlanMaker.answer`).
- **Why no arm can swallow a side any more:** in P1.4's form the written side is the FIRST thing the test door's hook
  asks (`TestKinds.plan`: after the open script closes and the statement's seeds, before the frame-run arm, the effect
  arm and every other), and it plans the side through the product's one answer function or refuses it. The audit's
  three paths (frame-run arm, effect arm, a store write with no read) are closed by construction (read in the code,
  `TestKinds.java`, the `sideOf >= 0` arm). The end-of-planning check is kept as the proof.
- **Measured:** 0 corpus bodies on either lane hit the refusal or the check. 3 corpus bodies (both lanes, already failing
  on `main`) were refused by name at one point of the spike -- a side that IS an effect (`setUpDataSQLs`,
  `ddl::testSetupDataSqlGeneration*`) -- and are back on the judge's road since P1.3's effect rule (their `main` failure
  unchanged). PCT and the test runner's tests: see their rows.

### 2. Count the verdicts (the audit's cause C) -- DONE

- On `main`: **no vacuous pass** on DuckDB (2,282 passes) or H2 (2,153). Every pass reports exactly the verdicts its plan
  holds; no pass reports fewer than its body's own `assert*` calls. One body reports fewer than its shape's root-assert
  count: `ddl::dropAndCreateTempTable` (shape `LALLEA`: the second `A` is `createTempTable(...)`, a helper the shape marks
  for the guards it reaches; its one real assert reports). Not vacuous. (`PureTestRunner` already refuses a pass with no
  verdict where the plan says the body reaches one: "no verdict: the body calls an assert the platform did not
  adjudicate", and skips a body that reaches none.)
- On the branch: the same, on both lanes; no pass's verdict count went down against `main`.
- **The first spike's cause C (13 H2 refusals turned to passes):** not reproduced here; the one H2 refusal this branch
  turns into a pass, `testDataGeneration::tests::testGenerateNecessaryTableColumnsForSingleTable` (on `main`:
  "DialectCapability: LIST_GET reached a dialect without a list encoding", the judge's side road lowered a list read lite's
  H2 dialect does not write), reports 2 verdicts for its 2 `assert*` calls, as DuckDB does on `main`. A real pass.
- The "reached" count (through the user functions) is above the reported one for 1,973 DuckDB passes: it counts the
  library's own guards (`assert(...)` inside legend-engine's helpers), so it judges nothing. Recorded, not used.

### 3. The five dropped planning inputs -- DONE (each a product meaning or the judge's road, named)

`HostSides.writable` (read in the code): a side is written only where each input has its product meaning; otherwise it
stays on the judge's road with ALL its inputs honoured, and is counted by name. None is dropped in silence.

| Input | Its product meaning, or why not | Written? | DuckDB sides |
|---|---|---|---|
| `hook` (the judges' frame splice, `BodyDriver.spliceHook`) | the program's own splice: a written statement is spliced by the program's frames (`ProgramFrames`, `ResultEnvelopeSplice`), the rule `SpliceHook`'s javadoc calls "identical to the ordinary-statement path" | yes | (every written side) |
| `fold` TOKENS | the product's constant rule (`ProductStatements.constant`: a String or Boolean literal answered with nothing sent; any other value computed by the database). Same value, another computer | yes | (most written sides) |
| `fold` MESSAGE | the compiler's join of a message's literals (`Literals.joined`, a ruled carve-out) has no product counterpart (cause F) | no | 348 |
| `identity` | the lowering's identity lane changes only a side whose values are instances; any other side lowers the same | yes, unless instances | 413 (instances) |
| `at` (a side's own environment) | a written statement has the program's environment alone | no | 3 |
| `lets` (lets of its own) | a written statement has the program's lets alone | no | 0 (only edge-judged carried sides have them, and those are pre-planned) |

Two more, found by the runs, by the same rule (not inputs of the ask, but what the product answers):
- a side of INSTANCES (a class, `Any`, a `List` or `Pair` carrier) on any lane: the product answers an instance's
  values as rows, not the instance (its keys, its identity, a carrier's order: the audit's causes D and E, out of this
  spike's scope). Not written: 240 more sides.
- a side holding, or reading a let that holds, an effect the product prepares as an effect (the catalog's EFFECT rows,
  `setUpDataSQLs` among them): the product's query door answers no value for one. Not written: 3 (the three
  `testSetupDataSqlGeneration*` bodies, and `GeneratedTestDataProgramTest`'s "two constants").

So causes D, E and F do NOT move on this branch (the first spike's `AssertBarTest` instance and carrier answers are
back), at the price of 1,004 sides (about 10%, in 272 corpus tests) still planned by the judge's side road.

### 4. The three flags -- 1b and 1c DONE with no flag; 1d MEASURED, not built (it needs the user)

**1b, `PlannedStep.Read` and the `reads.contains(i)` branch: deleted, no flag.** The planner has no `reads` parameter
and no `Read` step kind. A written side is planned by the test door's EXISTING hook (`ProgramKinds.plan`, the one the
first spike also kept), through one new product function, `PlanMaker.answer(state, i, statement, routed)`: "what the
statement answers, planned exactly as a program's last statement's answer is, not placed". The product's own last
statement is planned by the same function (`planStatement` -> `answerOf`), so it is one function with two callers, not a
second road. The test door then places the verdict step through the existing `Extension` step, declaring the reads, as
`main` places every verdict step. What remains a hook is `ProgramKinds.plan` itself (unchanged from `main`; it gains
work, not a call site). `PlanMaker.answer` is a new reach of the test runner into the core (counted by the guards).

**1c, `catalogPreloaded`: deleted, no flag -- the catalog a program names is a fact of its MODEL.**
`SystemCatalog.catalog(ctx, engine)` answers the preloaded catalog where this process preloaded `ctx`'s model on that
engine (`SystemCatalog.preload`'s own memo, `ctx.derived(SeedMemo)`), else the catalog's target; the product's
`forQuery` answers the same. Nobody passes it: `ProgramKinds.catalogPreloaded`, `TestKinds`' field, `TestDoor`'s and
`TestPlanner`'s argument, `PlanningOptions.catalogPreloaded`, `ExecuteOptions.withCatalogPreloaded`/`catalogPreloaded`
and the corpus's `.withCatalogPreloaded()` are deleted; the corpus preloads exactly as before
(`TestExecution.preloadCatalog`, once, up front, nothing in the plans: the user's rule of 2026-12-01 kept).
- *The product caller:* any holder of a model that preloads it (`TestExecution.preloadCatalog` today; a long-running
  server holding a model, the user's own words, would call the same preload at start). NOT built: no server preloads;
  that is a product build of its own.
- *Measured:* the corpus on both lanes moves nothing from it (the corpus rows above). `CatalogPreloadTest` rewritten:
  two of its refusals (a body planned over a preload nothing made; the same body planned without the preload in a
  process that holds one) can no longer be written, because no caller chooses any more; the others hold. Timings: the
  corpus pass, DuckDB 116.2 s on `main` against 111.0 s here, H2 85.5 s against 71.1 s (one run each; the preload is the
  same, so this is noise, not a gain).
- *Still open (the user's question of 2026-12-04):* a process holds ONE preloaded model; a second model's preload is
  refused by name, as before.

**1d, `answersAsATest` and `ownsItsTarget`: not deleted. Each rule, its neutral candidates, and where it bites.**
Neither is a mechanism only the planner's audience decides; each is a meaning difference between a legend-engine TEST
BODY (whose code outside `execute(...)` legend-pure's interpreter runs) and a product program (which the store runs).
A neutral rule exists for one of the six; the other five change a product answer or a test's, and are the user's.

| The rule (where `main` asks) | Neutral candidate | Moves |
|---|---|---|
| Placement: a test body's code around its frames is outside any store query (`ProgramFrames.testBody` -> `stampedTestCode`) | (i) the test door writes the placement as the door's input (seam row 2, "admit: program -> program") instead of the planner asking; (ii) none in the planner: a product program has no frame (the query door refuses a let-bound `execute`), so "code around frames" is empty there except what the stamp marks as legend-engine's out-of-store code | none measured (below) |
| `frameAnswered`: a last `execute(...)` answers its frame's rows | the product admits a last `execute(...)` as the query it runs (F1 (a)): a product feature, a refusal becomes an answer | none measured |
| A no-value constant answers no row (Pure's `[]`) | Pure's `[]` on every door: moves R18 (the user, 2026-11-01: a query ending on `print` answers a null cell) | none measured |
| A last handle answers no value | either answer on every door: a product refusal becomes an answer, or a test body ending on a handle is refused | none measured |
| An effect no kind planned: refused in the test door's words | ONE refusal, either wording: neutral (the product's query door refuses an effect before; a write program never prepares one) | none expected |
| `ownsItsTarget`: no declared setup, a repeatable session, any statement may read the catalog | (i) every in-process target repeatable (DuckDB on one thread for the product too); (ii) the test runner's held sessions run the target's own loads | 3 core tests (below) |

*Measured where they bite* (a measurement build, local only, never pushed: `answersAsATest` true for every program and
every in-process target repeatable, on this branch's head; `//core:core_tests` and `//core:edge_tests`, which hold the
product's write programs and legend-engine's door at pure/v1, `PureV1ApiTest` among them; run):
- `answersAsATest` on every program (placement, the last `execute(...)`, the no-value constant, the last handle, the one
  refusal): **no test moved** in either suite. Read honestly: the product's write programs and pure/v1's tests in these
  suites do not reach a program ending on a value with no value, a handle or an `execute(...)`, or a frame (the query
  door refuses a let-bound `execute`), so "no move" says the suites do not cover these rules, not that the rules are
  neutral. A test of each would be the first step of their build.
- every in-process target repeatable: **3 core tests**, each pinning a product plan that is not single-threaded --
  `PlanMakerDuckDbTest.aTestPlansSessionRunsSingleThreaded_aProductPlansDoesNot` and
  `...theTargetIsWhole_itsDatabaseSessionAndSetup` (`[SET TimeZone='UTC']` expected, `[SET TimeZone='UTC', SET threads
  TO 1]` planned), and `PlanMakerTest.theMetamodelStoresTablesAreTheInProcessCatalogsOnEveryDatabase` (the same, on its
  Postgres row's catalog). The first spike measured the same three; the other fork (the test runner's held sessions run
  the target's loads) was measured there (4 test-runner targets, 2 compatibility tests) and not again here.
- The compatibility suites' two red tests under the flip are this branch's own (causes G and I below), not the flip's.

## P2 (should)

### 5. Branches (an `if` whose sides hold asserts) -- NOT BUILT; what it needs, read

`HostAsserts.planBranch` still plans a branch's arms on the judge's road (`written=false`). Writing them needs NOTHING new
of exec: exec's A3(b) "planned branches" already sends only the named side's statements, and a written side is no step of
its own -- it is a statement a verdict step declares and reads -- so an arm's written sides are read only where that arm
runs (read in `ProgramRunner`: a `Callback`'s `declared` statements are sent by `OpenProgram.read` alone). What it needs is
in the test planner: an arm's statements written as statements of the program (an arm may hold lets and effects of its
own, which a program has no block scope for), and the `Branch` step built from the arms' verdict steps through the same
`Extension`. Not a new flag in the planner; a product `if` stays the database's `CASE` (exec's A3(b) is the test plan's).

### 6. assertError at its turn, and F2 -- F2 BUILT for written sides; assertError NOT moved

- **Built** (commit "F2 for written sides"): a written side whose planning raises an error upstream raises when it runs
  (`Failures.atItsTurn`: a `DataError`, a failed assert, a compile kind marked as raised at run) is its assert's raise at
  its turn (`HostAsserts.raisedAtItsTurn`, placed by `TestKinds` at the side's place); any other error refuses the body at
  planning (`Failures.planned` rethrows it). Its later sides are not planned. This is the judge's road's rule
  (`HostSides.planChecked`'s catch), now on the written road.
- **The exact rule, for the user to rule:** *a test body's statement whose PLANNING raises an error that upstream raises
  when the expression RUNS is planned as that raise at its turn; any other planning error refuses the body.* It is the
  test door's, not the product's: the product's query door refuses at planning whatever the error. It sits beside
  invariant 4 because it turns a planning error into a run-time raise, but it decides by the error's own code (a ruled
  list, `CompileKind.atRun`), never by its class or a default.
- **Moved by it:** `DatabaseHalfDe5Test.aLetsRunTimeErrorIsHeldForTheNextAssertUnderEveryJudge` was red without it (the
  body refused at planning by a later side's `Unsupported duration unit for StrictDate`, so the assert before the let
  never reported) and is green with it. No corpus verdict moved by it.
- `assertError` itself stays on the judge's road (`HostAsserts.planAssertError`, `written=false`): its subject IS the raise,
  and moving it needs its whole `f` written as statements (its lets that do work are sides, `ruling N3`).

### 7. Sizing the side road's deletion -- MEASURED (net lines) and LISTED (what goes), not attempted

- **The net, measured:** +646 / -131 main lines against `main` (the measure files left out). It goes UP, as the first
  spike's did (+589 / -202 on its base): the written road is added beside the judge's road, which still plans 10% of the
  corpus's sides, the branches, `assertError`, the edge-judged carried sides and the whole database judge.
- **What is deleted once every host side is written** (read; line counts of today's files): in the test runner,
  `JudgePlans.plannedSide`/`plannedOf`/`tabularPlanned`/the side planning (about 300 of its 621 lines),
  `BodyDriver`'s host-side half (`planHostSide`, `planStaged`, `planBare`, `answer`, the frame-replace environment: about
  260 of 821), `HostSideBatching` (209, if batching becomes the test planner's writing or goes), the old-road arms of
  `HostSides.plan` (about 60); in the core, `BodyPlanner.side`/`inlinedSide`/`stagedSide`/`sideBody` and `SidePlanner`
  (about 110 + 114). About 1,050 lines, of which roughly 220 are in the core. The DATABASE judge's use of the same
  (`DatabaseAsserts`, `DatabaseJudge`: `SidePlanner.staged` 6 calls) keeps `SidePlanner` and part of `BodyPlanner` until
  the database judge is written as statements too (audit section 5, item 3: out of this spike).
- **What would have to land first:** the five open forks of 1d, the instances and carriers (causes D, E), a message's
  join (F), branches, `assertError`, carried sides (piece 3(b)), and the database judge.

## P3 (if time)

### 8. A frame read by N host sides is computed N+1 times -- READ, not changed

Still true on this branch: a frame let's eager `Check` at the let (its rows dropped), then each written side reads the
frame's chain again (spliced by `ProgramFrames`). Holding its rows at the let (a `stage()` let's table) would make it
once; not built.

### 9. F1 (a), a product-owned `let r = execute(...)` -- NOT BUILT

The one corpus test it moves is cause B, `query::qualifier::testWithParameterToClassNestedSelect` (both lanes): its side
IS `execute(...)`, which the product answers as "an execute(...) run where it stands, its result the value asked for:
planned at the test-is-the-product plan's M9". What the query door would need is the first spike's (a), unchanged.

### 10. Timings -- one run each, not the two asked

| Lane | `main` | branch |
|---|---|---|
| DuckDB, the pass (JUnit's own seconds) | 116.2 | 129.5, 111.0 (two runs of different heads) |
| H2 | 85.5 | 74.3, 71.1 |

Within the run-to-run spread the first spike also saw; not a measurement of batching (written sides are not batched:
`HostSideBatching` fuses only the judge's road's sides). Second runs of `main` not made.

## Every moved verdict, by cause

| Cause | Where | Tests | `main`'s answer -> the branch's |
|---|---|---|---|
| A. Row order of an unsorted result (the judge's road stabilised a grid's scan order, `ScanOrder`, a feature of the assert surface; a written side is the product's statement, which orders nothing) | corpus DuckDB | `advanced::forced::filter::testFilterMappingWithProjectionOverlappForcedCorrelated`, `...ForcedOnClause`, `map::testSequenceMapWithConfusingSetImplementation`, `mapping::filter::testFilterMappingWithProjectionOverlapp`, `mapping::selfJoin::testSelfJoinPropertyMappingOverlap`, `...WithDynaFunction`, `mapping::tree::testProjectionDeeper`, `...DeeperInlined`, `projection::enumeration::testProjectWithIfWhereBothSidesUseTheSameEnumMapping`, `...WhereOneSideIsEnumLiteral`, `...testProjectionWithEnumThroughAssociation`, `query::routing::testCompositionInFilterCondition`, `...InGetAll`, `...InGetAllAndColSpecs`, `...InProject`, `...InProjectAndNestedFilter`, `...testEvalFunctionAsVariable`, `...testSimpleEval` (18) | pass -> AssertFailed (another order, e.g. `testSimpleEval`: `["Peter", "John", "John", "Anthony", "New", ...]` expected, `[..., "Fabrice", "Oliver", ...]` actual) |
| B. A side that IS a frame run (`execute(...)` as an assert's argument) | corpus DuckDB and H2 | `query::qualifier::testWithParameterToClassNestedSelect` | pass -> refused ("an execute(...) run where it stands ... M9") |
| C'. A list read lite's H2 dialect does not write, on the judge's road only | corpus H2 | `testDataGeneration::tests::testGenerateNecessaryTableColumnsForSingleTable` | refused (LIST_GET) -> pass, 2 of 2 verdicts |
| C''. The same, a test runner case | `AssertBarTest.theLastFamiliesAreTypedOrRefusedByName` | `{|assert(^p::KVN(id=1, v='1'->fromJson()) != ^p::KVN(id=2, v='1'->fromJson()))}` on H2 | refused (DialectCapability) -> pass |
| G. The edge reads a serialized graph's rows as the product answers them | compatibility | `JsonWalkSidesTest.anExecutedSerializesValues` | the refusal of several rows -> an answer |
| I. A written side is its own statement (not fused with its assert's other sides by `HostSideBatching`) | compatibility | `UpstreamPrintsTest.printedSidesAreBatchedAsAnySideIs` | batched -> not batched |
| PCT | channels A and B | none | -- |

Causes D, E, F and H of the first spike do not move here (sides of instances, carriers and messages stay on the judge's
road; the test door writes the body itself wherever the host judge's asserts are handed to it).

## The guards (run on the head; none edited)

- `//core:guardrails`: green. `//test-runner:guardrails`: 1 red, `ValueTextCensusTest` (`SideShapes`: 0 -> 1 value sites,
  the graph-row rule below).
- `//compatibility/test-runner:guardrails`: 17 red.
  - **The measure files alone (7; they go with the measure):** `ObservabilityGuardrailTest.noNewDebugEnvFlags` and
    `SystemOneEditionFinishLineTest.everyHarnessPropertyIsPinned` (`LEGEND_SPIKE_VERDICTS`);
    `SystemArchitectureTest.staticStateIsConstantOrRegistered` (the measure's memo); `...thePlannerWritesNoFile` and
    `SystemJavaEvalLedgerTest.theFunnelPackagesAreClosedRegisters` (`SpikeUnwritten`); `...theHostDoorRulesHold`
    (reflection in `SpikeVerdictCount`); `EdgePackageBoundaryTest` (a prefix check in `SpikeVerdictCount`).
  - **Shrinks to pin down (4; the preload's option deleted, 1c):** `PlannerSurfaceTest.theRootDoorsAreClosed` (two listed
    doors gone: `ExecuteOptions#catalogPreloaded`, `#withCatalogPreloaded`); `SystemEditionReadsLedgerTest` (the reads of
    `PlanningOptions.catalogPreloaded` and `withCatalogPreloaded` -> 0); `SystemOneEditionFinishLineTest.
    everyCensusRowIsLiveOrGoneAsPinned` (census row C40, "the corpus's run configuration
    (`PlanningOptions#catalogPreloaded`)", live -> gone); `OneSeamLedgerTest`'s `testexecutionplan.Edge` call sites 9 -> 8.
  - **Grows, reported, never moved (7):** `OneSeamLedgerTest`: hooks 25 (pinned 25), call sites 217, of which
    `TypedPrinted$Print` 5 -> 7 (the written road reads a door's print record: `JudgePlans.read`,
    `HostAsserts.completed`); `CoreContractLedgerTest`: count 9 (the core's members the test runner and compatibility
    call) 1,368 -> 1,373 (`PlanMaker.answer`, `SystemCatalog.catalog`, `isPreloaded`, the re-signed
    `systemBeside`/`systemTarget`), count 5's doors 253 -> 251; `SystemArchitectureTest.thePlannerEntriesAreTheMeasuredOnesExactly`
    (the test planner's new entry, `PlanMaker.answer`); `SystemErrorShapeGuardrailTest` (`TestKinds`: one broad catch,
    F2's, as `HostSides.planChecked` has); `SystemJavaEvalLedgerTest.javaEvaluationSurfaceOnlyShrinks` (`SideShapes` 281
    -> 300 lines) and `SystemArchitectureTest.thePrintDoorPlansAndRunsNothing` (`PrintedSides` calls `SideShapes`'
    graph-row rule) -- both the graph-row rule below; `SystemLiteralJoinCensusTest` (a literal-join site moved in
    `TestKinds`).

## What is still a hook or a flag (AGENTS.md's definitions)

- `ProgramKinds` (a hook, the test door's, unchanged): 5 questions (`plan`, `targetOf`, `plannedAhead`, `ownsItsTarget`,
  `answersAsATest`), from 6. `plan` now also plans written sides; no new method.
- `ownsItsTarget` and `answersAsATest` are flags by the definition (methods answering "what am I" that the planner
  branches on): not removed, the user's (1d).
- `PlanMaker.answer` is a public product function with two callers (the planner's last statement, the test door's
  written side). Not a hook (one implementation), but a new reach of the test runner into the core.
- `HostSides.writable` decides, per side, the written road or the judge's road: a decision inside the test planner, by
  the side's own inputs and type, never by who is asking. It exists only while two roads do.
- `SideShapes.objectPerRow`: a content rule (one row holding `{...}`, or any count but one, is the product's one object per
  row; one row holding `[...]` is the judge's road's array), now ONE rule both readers use (the audit's "two sniffs that
  disagree" fixed), and a row with no object refused by name (the audit's "skipped in silence" fixed). It is still a
  sniff of content where the plan's shape could say it: it goes when the judge's road's graph sides go.
- The measure classes (`SpikeVerdictCount`, `SpikeUnwritten`) are not for landing.

## What the user must rule

1. Cause A: the 18 DuckDB tests that pass only because the judge's road orders an unsorted grid by its scan. Either the
   product orders an unsorted relation by its scan, or they are recorded as order-dependent (Pure's answer is the
   database's order; the user's rule of 2026-11-30, "lets fail that test", suggests the second).
2. The five rules of 1d, each its own answer (placement; the last `execute(...)`; the no-value constant; the last handle;
   the target), with the moves measured above.
3. F2's rule as written in P2.6 (test door only).
4. Causes D, E, F (instances, carriers, a message's join): a product answer each, or the judge's road keeps them (today:
   1,004 corpus sides, 10%).
5. The preload as a fact of the model (1c): one model a process; a product caller to be built.
