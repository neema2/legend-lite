# One edition: the plan of record (2026-12-02)

**Start here for the one-edition program.** This page holds the goal, the finish line, the rulings, what is proven, the
landing order and the open questions. The documents it builds on:
- the design: `one-edition-holistic-design-2026-12-02.md`;
- the census from the code: `one-edition-code-census-2026-12-02.md`;
- the proof's record: `one-edition-proof-2026-12-02.md`.

## 0. The goal: consolidate and DELETE, proven

The user, 2026-12-02:

> "Definitely write everything down for sure, make sure it's clear that we want to consolidate and delete all other
> mechanisms and that has to be a proved goal/outcome - not good enough to build get another mechanism - everything
> else must be consolidated and deleted"

And earlier the same day: "will this delete all the other enums and mechanisms and if statements we found doing edition
type work outside of the one single one we want", "Do we need to do a full scan/census of all the ones we know
about/find and make deleting them all the measure of success?", and "Do a real census from the code yes not from docs".

What that means here:
1. **The outcome is deletion.** Every mechanism in the census that makes behaviour differ by who is asking is either
   deleted or moved to the one home the design gives its kind. Building the new mechanism beside the old ones is not
   the outcome; it is the first half of a step. A step is done when its old mechanism is gone.
2. **The outcome is proven by numbers, not by answers.** Matching answers do not show convergence: the one-equality
   program's answers converged while its code grew (12,556 to 13,470 lines). Success is the census's numbers reaching
   their targets (section 1), held by guards that fail if anything grows back.
3. **No new mechanism.** A change that adds a switch, a style kind, a hook, a flag, a property or an `if` on who is
   asking, outside the homes below, is refused. Guard L1 makes that mechanical.

The homes (the design's): the edition, read only by the type-checker; the edition rows the compatibility edge
contributes, each naming a core function; the planner's facts about the program (where code runs, which database); the
door, for its input, its presenters (format) and its connection data; one harness setting naming the door; and the
judge's own choice.

## 0a. The one-seam goal: what "consolidated" means (the user, 2026-12-03)

The user, 2026-12-03, after two independent audits (`handoff-2026-12-03/audit-who-is-asking.md`,
`handoff-2026-12-03/audit-parallel-paths.md`) showed the differences moved behind interfaces called from about 50
places:

> "but shouldnt we only have exactly one hook per blessed seam and that hook should only be used exactly once at that
> seam? each hook is just a glorified if statement is it not?"

> "we can do A, but we need to write this down somewhere and make it the actual goal, i have kept asking the same thing
> "are we actually consolidating the calls into one place" and every time the answer has been yes - but seems like real
> answer was "sometimes, but really no" - so we need to write this down clearly as the actual goal somehow that is
> cannot be misunderstood or again we come back and say was not achieved"

And to the wording now in `AGENTS.md` ("The one-seam goal"): "yes lets do it". That section is the definition; this one
is the gap and the work. Behaviour may differ by who is asking only at these seams, one hook each, each called once:

| Seam | Its one hook | Its one call site |
|---|---|---|
| The edition | the edition rows | the type-checker's reader (`compiler.spec.edition`) |
| The door's input | admit: program -> program, or a refusal | the door, before the planner |
| The door's presenter | present: typed answer -> text | the door, after the run |
| The harness | the harness's door table | the harness's run entry, once |

"Consolidated" means the measured hooks and call sites equal this table and nothing else (the definitions of hook,
flag and call site are `AGENTS.md`'s). It replaces the looser targets of section 1 wherever they differ: in particular
section 1's "the harness's hooks behind its one setting" is NOT a finish line -- a harness hook called from inside the
test planner or the test runner is a call site that must go.

### The gap, 2026-12-03

**Measured by `OneSeamLedgerTest` (its first reading, batch A, one level of static wrappers followed): 33 hooks, 297
call sites. Target: 4 and 4.** Its pins (`HOOK_CALL_SITES`, `WHAT_AM_I`) list every hook with its count and the 21
"what am I" methods; they only go down. The largest: `SqlDialect` 110 and `AnsiSqlRenderer` 10 (hooks only because the
harness subclasses two dialects, `compat.HarnessText`: C04 ends that), `EditionRows` 26 (the edition seam: its target is
one reader class), `PlanStyle` 17, `EngineTestText` 15, `EdgeHearing` 13, `CrossTypeRule` 10, `AssertListener` 10,
`Edge` 9, `TextCollector` 9, `UpstreamPlans` 7, `AfterInlining` 6. The guard's limits, said in its javadoc: a hook held
as a `java.util.function` value is not counted, nor a call through a method reference, and a wrapper is followed one
level and only when static. The table below was the grep estimate of the same day, kept for the work it lists.

| Hook in the middle (not a seam above) | What it is for | Call sites | Where it goes |
|---|---|---|---|
| `testplan.EngineTestText` (through `EngineTextGates`) | judging an assert on legend-engine's SQL text | ~14 | the harness door rewrites such an assert before planning (input); its verdict read once after the run |
| `testexecutionplan.Edge` (the run's recorder) | the replay referee's ledger at effect and seed steps; `records()` is a flag (4 branches) | ~10 | the ledger read once after the run by the harness; `records()` deleted |
| `database.PlanStyle` | the dialect, the object-reference connection, the edition hand-off | ~9+ | deleted (C01, L9): the dialect and the connection are connection data; the edition hand-off goes |
| `testexec.EdgeRun` / `EdgeHearing` | appeals, printed sides, a caught error's words | ~6+ | one call after the run: the edge reads the typed results (the print rule's step 3) |
| `planner.AfterInlining` (`StepAfterInlining.handed`) | legend-engine's plan-text functions | 5 | ONE call at the planner's one point after inlining (the user's ruling of item 35: "one neutral core step") |
| `testplan.UpstreamPlans` | seed setup-SQL text, plan texts | 4 | folded into the step above, or the door's input |
| `planner.Edition` (`LiteEdition`, the edge's two) | one interim check (C16a) | ~2 | deleted |

The order of work as first written (each step reports the guard's numbers first, before and after, and gets an
independent audit). **Superseded the same day by "As amended" below**; kept for what it said:
1. `OneSeamLedgerTest` built and its bite tests, pinned at the measured numbers (2026-12-03, batch A's commit).
2. Batch A landed under it (the user's "we can do A"): the test generator's route on the product's one statement;
   the absent hooks and the harness tables' flags replaced; C13 as data; F9, F11. ~~No call site added.~~ (Retracted:
   nothing had measured the base. Measured since, below.)
3. `PlanStyle` and the planner's `Edition` deleted (C01, C16a).
4. `AfterInlining` and `UpstreamPlans` to one call.
5. The harness's assert machinery (`EngineTestText`, `Edge`, `EdgeRun`) collapsed to the door's input and one
   post-run call: designed first, brought to the user before it is coded.
6. The second audit's parallel paths (F2, F4-F8), each a decision brought to the user (`handoff-2026-12-03/`).

### As amended, 2026-12-03 (late): the goal corrected, batch A not landed, the work done by spikes

**The base measured.** `OneSeamLedgerTest` run on the base (`0784e1c79`) and on batch A: hooks 31 -> 33, call sites
315 -> 297, "what am I" methods 22 -> 21. The plan-text decision went from 15 call sites to 14; the other 17 that left
were the same facet asks counted a second time under `PlanStyle`. An independent audit of batch A reached the same
verdict from the code: it moves the decision and does not consolidate it
(`handoff-2026-12-03/audit-batch-a-2026-12-03.md`).

**The goal corrected** (the user: "is the goal even correct? if no, what should it be?", then "yes to both";
`AGENTS.md`, the one-seam goal's amendment). Five places, not four: the type-checker (the edition), the door's input,
the door's presenter, the planner's one step after inlining, the harness's door table. And the finish line is ZERO
CALLS FROM OUTSIDE A HOOK'S PLACE, with the flags, not "4 and 4", which the design the spikes proved cannot reach (the
result writer is the product's own streaming protocol; the type-checker asks the edition ten questions).

**What is proven and what is not.** The five places are backed by spikes for the core: the type-checker by P1 to P9
(section 3), the door's input and presenter by step 8 and L7, the step after inlining by the map's spike 1 and its
audit, the H2 setup translation outside the core by spike 2 (`one-edition-MAP-2026-12-03.md`, section 5, recovered
onto this branch the same day). NOT proven: that the test run's machinery fits them -- 84 call sites over 13 hook
types (the SQL-text assert arm, its collector, the referee's recorder, the run hook and its hearing, the side reader,
the assert listener, the plan's extension and its codec, the failure kind, the print note, the assert rewrite, the
test audience). The map called them "already home"; the one-seam goal overruled that; nothing was spiked after.

**Where the 297 call sites sit** (the guard's own list, batch A):

| Group | Hook types | Call sites | Place | State |
|---|---|---|---|---|
| The SQL writers (`SqlDialect`, `AnsiSqlRenderer`): hooks only because the harness subclasses two of them to translate H2 setup SQL. The translation is called from two places (`setup.CsvSeed`, `testplan.EffectPlanner`) | 2 | 120 | after inlining | ruled ("11 okay"); spike 2 measured |
| `PlanStyle`, the planner's `Edition` | 2 | 18 | deleted: connection data, the type-checker | ruled |
| The plan texts (`AfterInlining`, `testplan.UpstreamPlans`, `NativeDispatch.Routine`) | 3 | 14 | after inlining | ruled; built as 14 calls over five planner roads |
| The edition rows, the comparison rule | 2 | 36 | the type-checker | all 36 inside the type-checker; not one reader |
| The result writers, an error's words, the server's mounts, the test-data route | 11 | 25 | door or presenter | not classified one by one yet |
| The test run | 13 | 84 | not designed | open |

**Batch A is not landed** (the user: "is landing A even the right thing to do? or should we take over and do everything
properly"). It is the working base on its scratch branch with the audit's truth fixes. Nothing goes to the step branch
until a piece is in its final form: proven by a spike, measured on the corpus, independently audited.

**The spikes, each with a pass or fail measured by the real suites** (the user: "the thing that has been working is real
spikes for each thing we are unsure about instead of trying to guess and then doing the work expertly after spike
proves"). Run in parallel, grouped by what depends on what (the user: "do we want to do the spikes all in parallel in
opus high/xhigh sessions?"); a spike is throwaway code whose product is its answer:
1. **The scoreboard.** The guard reports each hook type's place and the calls into it from outside that place, and
   covers what the audit found it cannot see (function-typed parts, install points, concrete superclasses). No product
   code. The working session's.
2. **The H2 setup SQL translated at the step after inlining**, `SqlDialect.raw` and the harness's two SQL writers
   deleted; spike 2 redone on today's base with the source its audit found it missed (the runtime handed to
   `execute(...)`). Pass: corpus verdicts and messages identical on DuckDB and H2.
3. **`PlanStyle` and the planner's `Edition` deleted** (after 2: the style is how the harness's writers get in).
4. **The step after inlining as ONE call** that writes nothing into the planner's state.
5. **A printed side and a caught error's words through one presenter call** at the point the print rule names.
6. **One SQL-text assert shape judged at the verdict:** our rows read at the assert as a side (the plan already has a
   side read only on failure, an assert's message), the referee called once there; no hold, no decision after the run.
   The hold-then-decide dance is history: the rows were once planned during the run, so the appeal moved after it;
   since 2026-11-06 they are planned with the assert. Open: on the H2 lane the referee replays on the body's own
   session, a statement outside the plan in the middle of the run.
7. **The referee's ledger** (after 6: its shape depends on whether judging is in the run).
8. **The edition's comparison rule as data** (ten calls, two flags).

Then each piece that passed is built in order, with an independent audit, and every moved answer posted to the user
before it lands. The second audit's parallel paths (F2, F4 to F8) and the decisions of `handoff-2026-12-03/START_HERE.md`
section 7 stay as listed there.

## 1. The finish line, in numbers

Measured from the code on 2026-12-02 (`main` at `f9d7c7c53`), the census's section 4:

| Measure | Today | Target |
|---|---|---|
| Mechanisms in product code that switch on who is asking | 54 (51 live, 3 dead) | the homes above, nothing else |
| Decision points after the type-checker, core | 94 | 0 |
| Decision points after the type-checker, test runner and compatibility | 105 | 0 that ask who is asking (the judge's choice keyed on the judge); the harness reaches a run only through section 0a's seams (amended 2026-12-03: "the harness's hooks behind its one setting" was read as allowing hooks called from anywhere in the test runner) |
| Doors handing a non-product value past the type-checker | 11 of 16 | 0 |
| Old mechanisms' code | ~5,100 product-side lines in them | ~1,000 deleted outright; ~2,800 moved out of the core's planner, lowering, dialects, writers and test runner |
| `PlanStyle`, the planner's `Edition`, `EditionTable`, `NamedRule`, the `outsideStore` mark | exist | deleted |

Every landing step reports these numbers first, before and after. The guard that holds them is L1 below.

## 2. The user's rulings of 2026-12-02

1. **Faithful to upstream in each edition** (the user: "shouldn't the main tenet be to faithfully reproduce upstream
   where we can for each mode - if it's too expensive or not worth we can decide if we want registered row instead; for
   sqlite try to be consistent with other dbs"). The `pure` edition answers legend-pure's way and the `engine` edition
   legend-engine's, read from the pinned sources or the engine runner. A register row is used only where matching is
   too expensive or not worth it, on the user's word.
2. **SQLite is consistent with the other databases.** An exact decimal at every door where SQLite can compute one, a
   refusal by name where it cannot, the same in every edition; never the REAL approximation the compatibility doors give
   today (census defect F05).
3. **An impossible cast at legend-engine's doors answers legend-engine's own** (the user: "we now give the same answer
   as upstream engine? That's great! Why does it need registered row?"). It raises in a host-side `let` at the API and
   passes the value inside a store query at the tests' door. That is a fidelity fix, not a difference, so it gets no
   register row; the stage-B plan's limit note about it is closed.
4. **How each edition is judged** (the user, the same day: "PCT in our pure mode should pass as many things as it can
   against the pure 'reference implementation' which in upstream is pure java implementation, in engine mode it should
   fail mostly the way engine fails but it's allowed to do better than engine if lite implements things that engine does
   not/cannot", and of the corpus's DuckDB lane, "Same general idea"). In the `pure` edition, legend-pure's Java
   implementation is the reference and lite passes as many of its tests as it can. In the `engine` edition, where
   legend-engine gives an answer, right or wrong, lite gives that answer. Where legend-engine refuses, cannot run a
   thing, or does not implement it, lite may do better and give the right answer. So:
   - (superseded for `parseDecimal` by the refinement below and the user's ruling of option A: lite answers Pure's
     way there, in PCT's legend-engine lanes and on both corpus lanes)

   Refined the same day (the user: "for engine mode if it's a real bug we should see if makes sense to actually fix it,
   and if it's too expensive to reproduce something exact let's bring it back to make decision instead of banging head
   on wall"):
   - **A real bug of legend-engine's is a candidate to fix,** case by case. It is brought to the user with
     legend-engine's answer, Pure's, and what fixing costs; the user decides whether the `engine` edition reproduces it
     or answers Pure's way, and the outcome is a register row.
   - **Too expensive to reproduce exactly:** stop and bring it back as a decision with the options and their costs,
     rather than forcing it.
   - The first candidate is `parseDecimal`. legend-engine's one-argument form truncates to `DECIMAL(5, 2)` on H2 and to
     the database's default scale elsewhere (`'123.450021'` answers `123.45`; a large value overflows). Ruled
     2026-11-17 to reproduce (S365), and reproduced by the spike; revisited under this rule and re-ruled 2026-12-02 to fix (option A, below).
   - **`parseDecimal` brought back for the ruling (2026-12-02), read in the pinned sources.** The corpus's two `testToSQLStringParseDecimal...inH2` tests parse `'123.450021'` and `'0100.009'` and expect `[123.45, 100.01]`, legend-engine-on-H2's answer. Pure (`CoreHelper.parseDecimal`, `new BigDecimal(s)`) answers `123.450021`, `100.009`; legend-engine on H2 `cast(x as decimal(5, 2))` (`transformParseDecimalH2`); on every other database `cast(x as decimal)` (`extensionDefaults.pure` `transformParseDecimal`), DuckDB `123.450`, `100.009` (measured). `main` passes the two on both corpus lanes only because its edge writes H2's `decimal(5, 2)` on every database (`EdgeLoweringForms.parsedDecimal`). The options put: A, fix (Pure's answer in every edition: the two fail on both corpus lanes, recorded; PCT's legend-engine lanes unchanged; the spike's row and its two functions deleted; one corpus run per lane to confirm nothing else moves); B, reproduce per database (the spike: the two fail on DuckDB only; `testParseDecimal` and `testParseZero` fail in PCT's legend-engine lanes, the first with a wrong answer where legend-engine raises a database error); C, keep `main` (H2's cut on every database, faithful to neither). Recommended: A. **RULED by the user, 2026-12-02: "Agree with fixing parseDecimal in engine mode using option A".** `parseDecimal` is Pure's exact parse in every edition; the spike's row and its three functions are deleted (`529e43826` on the proof branch); register S365 re-ruled; the two corpus tests fail on both lanes, recorded. The lean-SQL baseline's growth that follows (+2 characters in each of three corpus statements a lane, `DECIMAL(38,18)` for `DECIMAL(5,2)`; `e58d4ab92` on the proof branch) approved by the user the same day: "Repin for decimal is fine".
5. **Where a project declares its edition:** the per-package map is the stand-in for now (the user: "this is a fine
   stand-in for now!").
6. **Check the open items** (the user: "should we check?"): both checked. An impossible cast around an aggregate is
   legend-engine's own SQL; the browser build (TeaVM) of the engine planner builds and its round trip passes.

7. **legend-engine's code called from a lite query answers as legend-engine would at the same place in the program**
   (P10; the user: "Yes that's good rule"). Where code runs is worked out from the program's shape for every program,
   whoever's door admitted it.
8. **Mid-calculation texts stay faithful as edition rows** (settled by item 4's "pass as many as it can"). These are a
   list's or a date-time literal's text inside a computation. Upstream's spelling there is a cheap literal or join, not
   a "print like Java" case, so the text rule allows it.

9. **The grammar level is not the edition; it stays a door input** (the user, 2026-12-02: "Okay that makes sense agree on
   your suggestion for grammar"). The grammar level (`parser.GrammarLevel`: `LEGEND_PLATFORM`, `LEGEND_ENGINE`,
   `LEGEND_LITE`) says which text is legal and is read once, by the parser, at the door; the edition says what legal code
   means and is read by the type-checker, per package. The doors already pair them differently (the corpus: engine
   edition, platform grammar; the editor: a grammar and no edition), and the census counts 63 grammar sites, all at or
   before the door. So the grammar level is the door's second registered input, beside the edition (the switch rule's
   closed registry, ceiling 5); a project will declare both, usually matching. F02 (legend-engine's door parsing model
   text in lite's grammar) is a door choosing the wrong grammar, fixed at the door.
10. **The landing starts** (the user, 2026-12-02: "Yes let's go"): L1 first; L8, the harness, for real rather than as a
   spike (no answer should move, so the suites judge it and nothing waits on a ruling), after a dependency read decides
   whether it can come right after L1.
11. **Step 8 round 2 is on hold; the landing owns what it needs** (the user: "yes that's on hold for now, so you own
   everything you need to make this all work - you can take it all over"). The EXISTS code L2 deletes (`existsJoin`,
   `whereZones`) and round 2's door-table rows for EXISTS and `parseDecimal` are taken over, not waited on; round 2's
   unrelated fixes (ClickHouse's NaN text, BigQuery's quoted alias, MariaDB's item 6) stay on hold.

12. **The proof is not landed as it stands; its code is ported step by step** (the user, 2026-12-02: "Let's merge 147
   and 148 into single PR", then on reflection "Sorry maybe we shouldn't merge if 147 was just an dev one"; the local
   merge was never pushed, kept on `claude/one-edition-merged-wip-z7trsb`). PR #148 lands E-1, E-2 and L1, deleting
   nothing; draft PR #147 stays the reference. Each landing step ports its proof (P3, P4 and P7 into L3; P1, P2, P5, P6
   and the `parseDecimal` fix into L4; P10 into L5; P8 into L6) and fixes the proof's shortcuts as it does: P7's
   `litesEquality` flag in the plan becomes the host judge implementing the comparison function the type-checker
   chose; P10's two transitional door facts (`programsRunInTheStore`, `marksOutsideStore`) go with L4 and L5.
13. **No "if" replaced by another "if"** (the user's question, 2026-12-02: "when we delete the old mechanisms we're not
   just replacing it in place with new right? ... Want to make sure we don't just replace one if with another if").
   Each mechanism moves to its home, and no home branches on who is asking after the type-checker: meaning is the
   type-checker's choice of a plain function (a row of data, read in `compiler.spec.edition`), placement the planner's
   work from the program's shape, format the door's presenter, connection settings data, the harness one table per
   harness from the door to its hooks, chosen once. Each step's report shows, per deleted mechanism, which home its
   logic went to and that the sites that branched on it are gone; each step's independent audit is asked whether a
   deleted mechanism reappeared as a branch on a new type (the one thing the finish-line guards cannot see).
14. **Where legend-engine computes in its own Java, lite answers Pure's way** (the user, 2026-12-02: "5 engine vs pure
   diffs - yes pure's answer"). The research of the same day (the hypothesis "legend-engine means Pure outside the
   database and the database's inside", which held with named exceptions) found legend-engine's generated Java, which runs
   a part of a plan the store cannot take and a lambda with no store, agreeing with legend-pure's natives except in five
   places: a Decimal `divide`'s scale, `parseDecimal(s, p, s)`'s rounding, a Decimal's text in an exponent, `dateDiff` in
   microseconds or nanoseconds, and `eq` bound as `equal`. Each is Pure's at every door, a register row (S456 to S460)
   and item 32 of `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`; lite's answer to each is measured in L4 with its family and
   made Pure's where it is not (a Decimal's text is already: the edge spells it plainly).
15. **What a user may call and what a test may call, guarded** (the user, the same day: "makes sense to have a guard on
   'what users can call like no plan text functions vs what tests can call'"). C07a's admission list, legend-engine's
   plan-text functions refused by name at the product's doors and admitted at the test doors, is a door input, defined
   once with the door; a guard pins each door's list, so a function admitted at a door a user reaches is a reviewed
   change. It lands with L7.
16. **A PCT case is written as upstream's adapter writes it** (the user, the same day: "Why is 'body on host, queries in
   store' a thing that stays different? I thought that becomes the rule?"). It is the rule: Pure's meaning outside a
   store query, the database's inside. PCT and the corpus differ only in the program: legend-engine's PCT adapter wraps
   each case in `from(runtime)` (`pct_relational.pure:97-167`, `addWith` :331-427), so the whole case is one store
   query; a corpus test's body has its store queries in its `execute(...)` calls. So PCT's harness wraps each case in
   `from(runtime)` at legend-engine's door, exactly as the adapter does, and the planner places it from its shape like
   any program: `Harness.wholeInTheStore` and the two legend-engine styles (`PureText.ENGINE_PCT`, `ENGINE_TESTS`) are
   deleted in L5. Two fine points of upstream's are measured before they are modelled: a multi-statement case's
   constants computed first in legend-pure (`routing.pure:625-628`), and a part the store does not take over a store
   part run in legend-engine's Java (`cluster.pure:318`, :350-390).
17. **The core's contract count may rise for the door definition** (the user, the same day: "Contract is okay to bump
   up"): `CoreContractLedgerTest`'s count 9 moved 1,360 to 1,362 in L8, the two members the door definition reaches
   (`ExecuteOptions.recording`, `JudgeMode.valueOf`), moved from the harnesses into the one place doors are defined.
18. **The test audience (C30): option A** (the user, 2026-12-02, "Okay", after the options were put twice in plain words).
   The audience is the Pure test runner's one handoff of a door's parts (its options, its run hook, its body reader); the
   runner sits below compatibility and cannot look the door up, and asks per test because the corpus makes a recorder and
   a referee per test. It is kept as a harness hook, built where the doors are defined (`compat.HarnessDoor.audience`), its
   implementations closed by the finish-line guard; the corpus hands in its recorder and referee alone. legend-engine's
   door for a test body has its meaning (body style, body reader) defined once, in the product
   (`compat.EngineProjectAudience`), and the harness's door builds on it. L1 had marked C30 DELETED, reading the plan's
   "folded in" as deleted; the census's own fate was HARNESS. The relabel moves the count still to leave by one, recorded
   as a relabel, not a deletion.
19. **L8 closes lean; C04 moves; channel B's pins item dropped** (the user, the same day, "Okay"): C04 (legend-engine's
   raw H2 SQL translated by a hook of the core's dialects) is a medium change -- a method of the core's dialect
   interface deleted, three call sites, and the corpus door rewriting the H2 text of the model's setup SQL and of the
   bodies' `executeInDb` before planning -- whose gain, deleting the harness's own dialects, matters only when `PlanStyle`
   goes; it becomes its own slice just before L9. Channel B's reference pins are one harness fact already
   (`Harness.keepsTheReferencePins`), not a census row. Then L2.
20. **L8's independent audit** (2026-12-02, read-only, given the diff and the rules): one MEDIUM finding, fixed -- rule 4
   (the host judge is compatibility's only judge) was no longer enforced on the Pure test runner's path once the test
   planner's style-identity refusal was deleted, because the runner replaces a door's judge with its own; the run's
   options now carry the judges their door allows (`PlanningOptions.judges`, set by the doors: the plan's own words for
   C26, "onto the setting's judges"), refused by name wherever options are made. Fixed with it: the comments that the
   deleted SQL-text appeal gate's "no" was never reached (door parity's observer reached it; the measurement's seven H2
   attributions moved), a guard that in main code only the doors install a door's parts
   (`SystemArchitectureTest.aDoorsPartsAreInstalledByTheDoorsAlone`), the door-naming guard widened (a door looked up by
   its word, a colon switch arm, a static import), the corpus's two measures pinned to the corpus's default door, channel
   B's door-parity options given legend-pure's own judge, and "defined once" worded to what is shared. Recorded, not
   changed: inside the doors' one definition one `compatibility` fact drives four parts (the old `lite()` switch, moved
   into the one place the plan allows); `ChannelB.measuresJudgeSql` keys on the judge, as the plan's "the judge's choice
   keyed on the judge" allows.
21. **L2's two questions** (the user, 2026-12-02). **EXISTS: "Exists - yes"**: register S367 (ruled 2026-11-17) is
   amended -- every door writes the correlated `EXISTS` as lowered, legend-engine's join to the distinct keys written
   nowhere (ClickHouse still decomposes an `EXISTS` it cannot correlate, at render, as before); answers the same by
   construction. **The edge's dialects: "why would we not use product dialect ... shouldn't they always use the product
   now"**: the edge audit's K16 guard (2026-11-17: legend-engine's door never plans with the product's dialect) dates from
   when the edge's dialects printed legend-engine's SQL text; since A2 (2026-11-19, CP-4: lite never promises upstream's
   SQL text) every door prints lite's own, and ten of the edge's twelve dialect subclasses override nothing. So the guard
   is not re-cut but reversed: every door plans with the product's dialect. The two subclasses that still differ are each
   a mechanism with its home -- SQLite's Decimal arithmetic (C02, an edition row, L4) and H2's session settings (C03,
   connection data, L6) -- named as the guard's only exceptions until those steps, when `PureText.dialect` is deleted.
22. **The rulings for L3 to L7, answered in one pass** (the user, 2026-12-02, to the eleven questions put that day):
   1-4 "okay": (1) where matching upstream costs too much, the step goes on -- the mechanism moved home, today's answer
   kept, its register row drafted, all such rows brought in one batch at the step's end; what AGENTS.md never accepts on
   cost (a verdict flipping on ordinary inputs, lost data, a NULL where Pure raises) still stops it; (2) answers that move
   toward upstream's own land without stopping, each listed in the step's report, no row; (3) the guard pins the steps
   will move (the core contract, the code-line ledgers, the catalogue of lite's own functions, allowlists) are approved
   as kinds, each with a dated note citing this item and totalled in the report -- lite's own SQL-size pins stay
   shrink-only, and `OneEqualityLedgerTest` moves up only on the user's own word; (4) each step amends the AGENTS.md
   sentence it makes untrue, quoting the ruling. (5) "tests yes, but don't we want pure/v1 also to run engine?": a
   per-package edition map is for tests until projects declare; pure/v1, legend-engine's door, types everything in
   `engine` already and stays so; lite's own API stays `lite`. (6) "fold in the fix but make sure engine is faithful to
   engine upstream": the host judge's enumeration-equals-its-name leniency ends at lite's door with L3; at legend-engine's
   door legend-engine's own answer is asked of the engine runner and matched. (7) "okay": lite keeps refusing the
   legend-pure-only texts, at the type-checker. (8) "lineage doesn't exist in pure and engine?": lineage is
   legend-engine's alone (its analytics module; none in the pinned legend-pure sources), so its rewrite never fires at
   legend-pure's door and stays at legend-engine's; channel B keeps the other four rewrites. (9) explained in plain
   words (a multi-statement case's store-free statements computed first in legend-pure; a function legend-engine cannot
   put in SQL, over a store part, run in its own Java); the answer: count the PCT cases first, model what the program's
   shape shows, record the rest as a batch. (10) "okay": legend-pure's doors on H2 take lite's own settings, measured on
   every suite. (11) "okay": F08 and F15 go to L6; a lite test that moves is a gap in lite's H2 dialect, listed.

23. **L3 is a batch** (the user, 2026-12-02: "batch up more work here before doing heavy gates and tests and audits so
   we can do more work faster"): the proof's code is ported whole -- P3, P4 and P7 (L3's), P1, P2, P5, P6 and
   `parseDecimal`'s option A (L4's), P10 (L5's), P8 (L6's) -- and verified as one round, one audit and one set of lanes.
   Each step's census rows still leave in the step that names them; the batch only runs their checks once. Two of the
   proof's shortcuts are fixed as it lands (item 12):
   - **P7:** the body's plan names the equality function its code compares by, the function the type-checker chose for
     the code's edition (`BodyFacts.equality`, its id), and the host judge implements each such function
     (`testexec.HostEquality`, a closed table pinned against the type-checker's choices by `compat.HostEqualityTest`); a
     plan naming any other is refused by name. The flag `litesEquality` is gone; census row C29a leaves.
   - **F2** (the user, 2026-11-30: "yes fix but also needs upstream door for engine"): the host judge called an
     enumeration's value cast to Any equal to the String of its name cast to Any. The judges' facts now read an Any
     side whose values the program shows are all Strings as String, as they read one of an enumeration's or a
     Variant's (`VariantEquality.sideType`). legend-engine's answer, read in the pinned sources rather than recalled:
     its tests run legend-pure compiled, whose `equal` compares an enumeration's value by its own `pureEquals`, identity
     (`CompiledSupport.equal`), so never equal to a String -- the same answer at every door. A side declared Any whose
     values the program does not show (a table's cell, which legend-engine's corpus holds equal to the enumeration) is
     read as before.

24. **Lite will depend on legend-engine projects: keep that door open** (the user, 2026-12-02: "Eventually we want lite
   to be able to depend on engine projects so let's make sure we don't close the door to that"). What already holds it
   open: meaning follows the code, per function body (P4: a lite query calling a legend-engine library's function runs
   that body in `engine`, its own code in `lite`, each placed by the program's shape, P10 -- `EditionMixingTest`); format
   follows the door; legend-engine's edition rows ship in the product's server artifact, not only in the test machinery.
   What would close it, and so may not survive the program: anything after the type-checker keyed on the door rather
   than the code (`PlanStyle`, L9; P10's two transitional door facts, L4 and L5) -- the finish line already counts them.
   What the program adds for it: (a) the open question of where a project declares its edition (section 6) is answered
   so that a dependency carries its own edition AND its own grammar (legend-engine's projects are written in legend-engine's
   grammar; item 9 made the grammar a door input, which for a dependency is the dependency's project, never the door that
   admits the query); (b) L10's mixed case is a real one: a lite project depending on a legend-engine project whose
   source is in legend-engine's grammar, called from a lite query and from a lite test.

25. **L4, what it did** (2026-12-02 to 2026-12-03, branch `claude/one-edition-l4-z7trsb`; the rulings of item 22).
   Every row of legend-engine's and legend-pure's tables is a function of the core that the type-checker writes for
   the code's edition (`compiler.spec.edition.EditionRows`, the edge's `EngineEditionRows` and `PureEditionRows`),
   named by what it means, never by who asks. Where its answer also depends on the database, the planner settles it
   for the statement's database (`OfTheDatabase`) and refuses by name where the answer was never checked. Where a call
   runs comes from the program's shape (`OutsideAStoreQuery`), with no stamp on the call. Deleted: `EditionTable`,
   `LiteEditionTable`, `NamedRule`, `NamedRules`, the edge's `EngineTable` and `PureTable`,
   `TypedNativeCall#outsideStore`, `EdgePureOnlyTexts` (legend-pure's texts are the core's `lowering.PureTexts`, called
   by legend-pure's and legend-engine's editions and refused by lite's at the type-checker, item 22 (7)),
   `parsedJson` (legend-pure's lenient `parseJSON` is `parseJsonLeniently`), SQLite's edge dialect (F05: lite's SQLite
   refuses a Decimal's arithmetic on every door, item 2), `FeatureRules`, the registry's per-flag overrides and
   `planner.Edition#writtenFlagsRead`. **The flags** (census C16c and C25): a flag is a fact of the program -- an
   execution context's option, a `withFeatureFlags` in the query, or a runner's default -- that every door reads. The
   planner settles it where it settles the database's functions. Under `CORRECT_SQL_SUBSTRING_INDEXING`,
   legend-engine's in-store `substring` becomes its `substr`, which legend-engine always corrects. Under
   `LEGACY_SQL_NULL_UNSAFE_EQUALS`, its in-store equality becomes the database's plain `=` (`equalOfTheDatabase`). No
   flag reaches the lowering, and a flag nothing consumes is refused by name (`Feature.answered`). Census rows gone:
   C02, C08, C12b, C16c, C16d, C17, C18, C19, C25. C10 and C11 stay, because a mid-calculation text stays faithful as
   an edition's (item 8 of section 2). The finish line: the core's rows to go 32 -> 23, the system's 33 -> 24.
   **Answers that move** (each in the step's report): lite's own `==` no longer honours the legacy flag, because in
   Pure `withFeatureFlags` is the identity, and no passing test pinned the old answer. legend-engine's `eq` under that
   flag is not retargeted (only its `==` is). legend-pure-only texts are refused where lite's code is typed. A product
   program's and a product query's lets are placed by the query rule (the L3 audit's SF1). SQLite's Decimal arithmetic
   is refused at the compatibility doors as on lite's own. **Pins moved** (item 22 (3)): the core contract
   1,361 -> 1,362 and 241 -> 242; the equality ledger 12,099 -> 12,096 (a shrink); each ledger's notes say why. **Then,
   the same day:** F09 done (a legend-engine project's service tests run in legend-engine's edition, item 22 (5)); F10
   done (channel B's rewrites); lite's answers to S456 to S460 measured, and S460 made Pure's: outside any store query a
   comparison across types at legend-engine's door is answered by the types, as legend-pure answers it
   (`OutsideAStoreQuery.acrossTypesAsPure`). The check run's fixes: `AsWritten` compacted so the equality ledger's
   doors' rules stay at 314 lines; the parse census types legend-pure's own bodies in legend-pure's edition (item 22
   (7) refuses their texts in lite's); `CatalogUpstreamDiffTest`'s ceiling 179 (the 66 overloads of the editions'
   functions); the core contract back to 1,361 (`Implementation.Position#SCALAR`, no longer read by `probe.Shadow`);
   `BodyPlanner`'s Java-evaluation pin 316 (the flag refusal's one call). One answer held as recorded, not moved: an
   enumeration reached through a side typed `Any` against the String of its name, outside a store at legend-engine's
   door, is true in lite (the register's recorded gap after S143, "Any keeps its own type"), false in legend-engine
   (`PureMeaningEngineTest.anEnumerationAgainstItsNameOutsideAStore_legendEnginesAnswer` holds both forms).
26. **L6 and L5, what they did** (2026-12-03, the same branch). **L6** (census C03): H2's session settings are a list,
   the connection's data -- lite's own `H2.PRODUCT_SETTINGS`, legend-engine's `PureText.ENGINES_H2_SETTINGS` -- and
   `DatabaseSettingsForm` with its two implementations is deleted. **L5** (census C16b): legend-engine's PCT door writes
   each case as upstream's adapter sends it, its expression under `->from(runtime)` (`compat.HarnessDoor.sent`, after
   the print door takes a final print off), so the case's code is inside a store query by its shape; its constants, the
   `let`s before the expression, stay as written and are placed by the query rule, as legend-engine computes a
   multi-statement case's constants first in legend-pure (`routing.pure:625-628`; a first cut wrapped each `let` too,
   which nested a store query inside `zip` and lost three of H2's answers on the engine lane). The planner's
   last question of a door's edition about placement, `Edition#programsRunInTheStore`, is deleted with
   `Placement.anyOutside` and the door's PCT edition and style (`EngineEdition.PCT`, `PureText.ENGINE_PCT`: its
   dialects, forms and facets were `ENGINE_TESTS`', so the door plans in `ENGINE_TESTS`). Every program is placed by
   its shape; a test body's own code is placed as a test body's whatever the door. Door parity's `edition` part and
   its `EXPLAINED` verdict are deleted with it: the edition now moves no planning -- the planner asks the edition
   nothing -- so a door's plan differs from the product's by its style and by the functions the type-checker writes
   for the code's edition (its edition rows), and its canaries hold that a door whose code is typed in legend-engine's
   edition and writes nothing of its own is identical. Re-pinned (2026-12-03): of the bodies the deleted parts
   explained, the PCT door's 7 are all identical (1,243 of 1,249); each corpus's 24 are 21 identical and 3 held as
   UNEXPLAINED with the statement that differs -- isNumeric's two and stringToFloat's filter, whose legend-engine
   meaning is an edition row (the parts called them EXPLAINED by those rows). The finish line: the core's rows to go
   23 -> 22 (L6) -> 21 (L5), the system's 24 -> 23 -> 22.
27. **L7's slices 2 and 3, what they did** (2026-12-03, the same branch; no ruling needed, item 22's (3) for the pins).
   The core hands out lite's typed values and each door words or spells them; four hooks that carried a door's words
   or forms into the core are deleted, none replaced by another. **C38:** a model's compile errors come out typed,
   `Compiler.compileFailures(model, edition)`; lite's `compilation/compile` route words each as its refusal record,
   legend-engine's as `edge.PureMessages.compile`; the `words` overloads are deleted (`compileErrors` keeps lite's
   messages). **C39:** the saved-query and saved-cube stores answer a typed refusal (`SavedQueries.Answer#refusal`);
   lite's mount words it, legend-engine's path `edge.StoreWords.engineAnswer`; `LITES_WORDS` and every `words`
   parameter are deleted. **C29b** (the system's): a caught error's words are the run's hearing's
   (`EdgeHearing#caught`), the host judge's `HostForms` type deleted. **C35's `needsAPlan`:** deleted from the result
   sink and its two delegations; the receivers that need a stated answer are legend-engine's, which no test body's run
   makes -- now a structural rule, `SystemArchitectureTest.noTestBodyRunMakesLegendEnginesAnswer`, bitten by a planted
   maker. **C34:** the product's writers write one text a type; `CellText.Forms`, its product form and the Arrow
   writer's forms constructor are deleted. legend-pure's date text on the pure/v1 Arrow route and the host's is a
   receiver at the edge in front of the product's writer (`edge.Presenter.legendPureCells`), which re-spells only the
   dates the writer writes as text, by the writer's own rule (`ArrowWriter.kind`), so the bytes are the same; the
   legend-pure text of a List, a Pair and a Map that went with the forms was never reached (the writer writes a
   collection as an Arrow list, struct or map). The finish line: the core's rows to go 21 -> 17 (C38, C39, C35's
   `needsAPlan`, C34), the system's 22 -> 17 (and C29b). The pins the slices moved, each a shrink or a door pinned by
   its kind: the core's contract with the test runner 1,362 -> 1,360 (`ResultSink#needsAPlan`, `Output.Rows#sink`); lite's
   `model/check` route (`server.LiteV1Planning`) a door naming lite's edition, and `Compiler.compileFailures` no longer
   edge-only; the legend-pure receiver takes the Arrow writer alone, which reads neither the execution nor the plan, so
   it forwards neither and the edition-reads ledger does not move. **C14 measured** (the spike, branch
   `claude/one-edition-c14spike-z7trsb`, `687526423`: every door reports the SQL lite ran): on DuckDB three corpus
   verdicts move, two fail -> pass (`testSubAggregationMultiLevelJoinString`, `testBase64H2`: the legend-engine text
   could not be written for them, lite's rows hold) and one pass -> fail (`testQualifierFunctionConsistencyWithDataTypeProperty`:
   a `replace` on the reported SQL looks for legend-engine's quoted H2 alias, which lite's DuckDB text does not write);
   on H2 none. **Waiting on the user:** C12c (may `serialize`, read through
   `execute(...).values`, join the print rule's strip list -- the spike moved no answer), and with it C12d, which
   re-encodes the reference at the same print sites; C35's `execution` and `planned` ((a) fold into the data
   `answers` carries, recommended, or (b) keep as writer data); and slices 4 to 6's batch (C07a, C07b, C13, C14, C15,
   C05, C06).
28. **The independent audit of L4, L6, L5 and L7's slices 2 and 3** (2026-12-03, read-only, given the diff from L3's
   audited tip `0fbf5bc83` and the rules, high effort): no MUST-FIX. **SF1:** outside a store query legend-engine's
   door answers every comparison across types as legend-pure does (`OutsideAStoreQuery.acrossTypesAsPure`: an equality
   and a membership false, an index -1, an ordering by its numbers), and the code, AGENTS.md and this plan cited S460,
   which is `eq` alone. The basis is item 14 (legend-engine's Java means legend-pure's but in the registered places);
   the citations are corrected. Reading legend-engine's Java for each kind, at the pins, found one case it does not
   agree: **an Integer and a Float of one value each** -- legend-engine's Java holds them as `long` and `double`
   (`math.pure`:30-31) and its `equal` compares two primitives with Java's `==` (`equalTo`, `boolean.pure`:111-116), so
   `1 == 1.0` is true there; boxed (a value that may be missing) its `Library.equals` compares a Long and a Double by
   their class and text (`Library.java`:293-347), false. legend-pure answers false; lite answered the database's
   comparison (true) until L4 and answers false since. The membership (`contains`, `in`), the index and the orderings
   agree with legend-pure's. **Waiting on the user** (section 6): keep Pure's answer and register the case (its own row), or
   answer legend-engine's there. **SF2:** under `LEGACY_SQL_NULL_UNSAFE_EQUALS` only legend-engine's `==` is the
   database's plain `=` now; until L4 its `in` and `contains` were written verbatim under the flag too. legend-engine
   reads the flag only in `processEquals` (`pureToSQLQuery.pure`:121, :368, :8415; `processIn`, :5913, never), so this
   moved toward upstream; no recorded answer moved. **N1:** the slice's check moved with L4's rows at legend-engine's
   doors: unchecked inside a store query at the corpus's and the tests' door (checked there on both sides until L4),
   checked outside one at pure/v1 (unchecked on both sides until L4) -- both as legend-engine runs a slice, its SQL
   inside and its Java outside; no recorded answer moved. **N2:** `SystemArchitectureTest.noTestBodyRunMakesLegendEnginesAnswer`
   reads direct dependencies; its javadoc now says so, and that a receiver reached through a caller's runner still
   refuses an unplanned answer at its first column. **N3** (a test body's lets placed as a query's, the L3 audit's SF1)
   and **N4** (`TypedSlice` gains its function, so its text changes): unverified by the audit, held by the round's
   corpus and PCT answers. **N5:** the refusal names the function the flag makes (`substr`), no fix. **N6:**
   `OfTheDatabase` stands in the edition's package and reads no edition, as checked.

29. **C04 mapped; its ruled form is larger than item 19 assumed** (2026-12-03, a read-only map of every site). The hook
   `SqlDialect.raw` (identity in the product) is overridden only by the harness's DuckDB and Postgres dialects
   (`compat.HarnessText`), which translate legend-engine's H2 text (`RawSqlBoundary`: a function of the statement and the
   target database, at planning) when the text's connection declares H2. Its three callers read text that is folded
   late: a `from()`'s inline setup SQL by the type-checker's context reader (`CsvSeed`), a literal single-SELECT
   `executeInDb` at typing (rendered from `SqlSource.RawSql`), and every other `executeInDb` by the test planner after
   inlining (`EffectPlanner`, its fold `Literals.joined` over lets, `+` and `joinStrings`). In the corpus's sources
   (83 files) 2,155 calls take a literal and 57 test lines do not: 48 `let` concatenations, one `let` whose `INSERT`
   column list is split across literals, two wrappers (`executeInDb2(sql, ...)`) that carry 149 literal call sites
   through a parameter, six maps over lists generated at test planning. Item 19's form -- the corpus door rewriting the
   parsed model before compiling -- therefore needs a second fold of Pure string expressions at the door (lets,
   concatenations, wrapper parameters across functions) beside the test planner's, cannot reach the texts generated at
   test planning, and must keep a map back to the H2 text for the replay referee, whose H2 upper-cases unquoted names:
   about 500 to 700 lines. **Waiting on the user** (section 6): (a) item 19's form as ruled; (b) the translation where
   the test planner already folds the text: the harness door hands the test planner a translator (test machinery,
   behind the one harness setting), which rewrites the raw texts of the inlined body -- the folded `executeInDb`
   statements, a raw SELECT's text and a `from()`'s setup statements -- before planning, keeping the original for the
   referee as it does today; `SqlDialect.raw`, its base arm, `CsvSeed.Step.Sql.runOn` and `HarnessText` deleted, one
   fold, no core hook; C04 relabelled from the door's input to a harness hook, as C30 was (recommended); (c) leave C04
   until `PlanStyle`'s deletion needs it.
30. **What PR #148's CI and the database lanes found on L2-L7** (2026-12-03, CI at `7ae7b26fc`, the six database lanes
   against `1351b116b`). The local check before the push ran neither corpus's pins nor the stress corpus, which is where
   two defects showed; both are fixed, each with its test:
   - **The order-free join stopped firing at legend-engine's door** (L4). `UpstreamTestBodies.unorderedJoined`, the
     door's rewrite of a golden text compared with a join of rows in no defined order, matched a call by its own name
     and arguments; legend-engine's edition writes `L->makeString(sep)` as `makeStringWritingEmpty(L, sep, word)`, so
     48 of the corpus's asserts went back to comparing the join's text in order and four DuckDB tests failed on their
     rows' order (`testQualifierWithForkAndOrWithInline`, `testSqlRealiasFreeMarker`, `testJoinThroughView`,
     `testIsolationOfTheSameInputInABooleanExprWhereOneSideIsEmpty`). The rewrite and its cell-read exclusion now read
     a call as written (`writtenName`, `writtenArgs`), as `AssertVerdicts` and `PrintedRelations` already did; with
     it the corpus's rosters do not move, and `AssertVerdictSpliceTest.joinOfAnUnsortedReadIsOrderFree` holds it at
     both doors. A sweep of the harness's other matches on a call's own name found one more of the kind, the replay
     referee's extent gate (`ReplayGates`, which named `toOne`), read as written too; no corpus test reaches it.
   - **The service tests' H2 session** (L4's F09). A service's test plans in legend-engine's edition, whose H2 declares
     legend-engine's settings (its connection's data since L6); the stress corpus and two service tests still opened
     the product's H2, and exec refused all 6,087 tests of the stress corpus's H2 lane. They open the database
     legend-engine's style declares (`integration.ServiceSessions`), as L4 did for the data delivery matrix.
   **Moves, each ruled:** five PCT tests on SQLite, both channels, PASS -> refused by name (`testRemWithDecimals`,
   `testDecimalDivide`, `testDecimalMinus`, `testDecimalPlus`, `testDecimalTimes`: a Decimal's arithmetic, item 2 of
   section 2, L4's C02), pinned in channel A's two SQLite classes, channel B's ledger and the edge golden net. One
   message in each corpus's host ledger (`testMilestonedProperty`, failing before and after): lite's SQL it quotes
   lists the milestoning dates before the join key, since L2's audit fixes (`b0e47a6fe`) took the temporal stamp that
   ordered the conjuncts (C12f). **No other test moved** on Postgres, Trino, MariaDB, MySQL, ClickHouse, Snowflake,
   Databricks, BigQuery or MongoDB. The SQL text of seven relation tests moved on every database from a left join
   against a distinct subquery to a correlated `[NOT] EXISTS`, the same rows (L2, S367 as amended). **Not this work's:**
   on MariaDB, 17 channel B tests over lists pass and fail across reruns of one commit, on both commits compared and
   on the round's base (`3ba3f6249`): a list's order there is not fixed (the lane's reruns, 2026-12-03). And on CI's
   Windows runner `//core:core_tests_exec` reached its 300 s limit at `7ae7b26fc` (it ran 111 s and 115 s there on the
   two runs before; 99.8 s on Linux at the same commit, 95 s to 118 s before; 32 s on a Linux desk): the package's
   tests and the exec code they run did not change in between, the run left no stack, so it is read as the runner's
   stall and rerun with the fix; if it recurs it is this work's to find.
   **The heavy round** (`1351b116b` against `7ae7b26fc`, measured only): PCT channel A on lite's own door, channel B on
   H2 and twice, both corpora's door parity and the answer snapshot did not move. Three manual targets did, none of them
   a product answer:
   - the warehouse's corpus pass lost four tests more (41 -> 45), the four of the order-free join above, by their rows'
     order; the other 41 are lost on both commits.
   - **The reference lane and the world census typed legend-engine's own Pure in lite's edition.** Since L4 that
     edition refuses legend-pure's texts where they are typed (item 22 (7)), so 53 more of `core_relational`'s bodies
     fail in the reference lane (1,011 -> 1,064: 43 `toRepresentation`, 6 an instance's `toString`, 3 `format`'s `%r`,
     1 its `%05d`; none stopped failing), each a body of upstream's code, which means what legend-pure says. The world
     census types it in legend-pure's edition now, as `SpecBodyCensusTest` has since L4 (it counts failures only). The
     reference lane does not yet: it compares each call's resolution with legend-pure's, and legend-pure's edition
     writes some calls as its own functions (a comparison as written, a `sort`, `max`, `min`, `greatest` or `least` that
     keeps its ties, an empty cell's text, `parseJSON`), several overloads to one function, so the lane could not read
     back which overload the code chose. It needs the type-checker to keep a rewritten call's own resolution beside
     the function it becomes; until then it is red, as it was before this work (its golden lists 970 failing bodies
     against 1,011 at the base, and its `PACKAGE assert` class has no reason row). A follow-up of this program, named
     here. Measured again in legend-pure's edition (`7921985a0`), the world census's failing bodies went 1,032 -> 928
     (979 at the base): the 53, and 51 comparisons across types that lite's edition refuses and legend-pure's answers;
     none newly fail. Its ceiling is lowered to 928. It stays red on a load wall that is not this work's: 28 walls
     against its pin of 27 at the base and at `3ba3f6249` before it, the 28th legend-pure's own `cast.pure`
     (`Container2`'s parameterised primitive `P(8)`, "Wrong type variables count (1) for type: P"), the same wall
     channel B lists; a finding of its own, not raised.
   - `update_ratchets_test` was red on both commits: every channel B judge size measured below its pin, and none had
     been lowered; the one that moved between the two commits went down (`channel_b.grammar.judge.plan`, -79). The eight
     are lowered to what they measure (`bazel run //pct:update_ratchets`, 2026-12-03), a shrink; no discovery count
     moved.
31. **A swapped call keeps what its code wrote; the reference lane types in legend-pure's edition** (the user,
   2026-12-03: "Yes add the original when we swap function but make sure nothing uses it for any real decision"; the
   follow-up item 30 names). Where the type-checker gives a call its edition's own function (`Typer.doorsOwn`), the call
   keeps the overload its code resolved to and how many arguments the code wrote (`TypedNativeCall.written`,
   `87624afbf`): provenance for a measurement, left out of equality and the record's text, read by no main class of any
   module (`ArchitectureTest.nothingDecidesByWhatAnEditionSwapped`, run again over the system's jars, bitten by a planted
   reader; `EdgeOnlyDataTest` rules its two components read by no product code). `WrittenAs` and its readers (the
   print door, the asserts, the order-free join) are unchanged: the new field drives no decision. The reference lane
   (`OurResolutions`) types `core_relational` in legend-pure's edition and reports the written overload. The heavy
   session's re-run: our failing bodies 1,064 at `1aa40bab9` -> 960 (104 stopped failing, the 53 edition-text bodies
   and 51 comparisons across types; none newly fail), AGREE 73,147 -> 74,637, the OVERLOAD, PACKAGE and DRIFT rows the
   same as at `1aa40bab9`. The golden, last blessed before this program (970 failing then), re-blessed at `87624afbf`.
   The lane was red since before `3ba3f6249` on one class with no reason, PACKAGE `assert`: an in-body `assert` with no
   message is typed as an `if` raising the assert's kind (`assertRaise`, `e13a9c6d6`, 2026-11-23) at the assert's
   position; `reasons.tsv` says so now.
32. **The 30 November list's decisions, re-checked** (2026-12-03, a read-only pass over the records; the newest copy of
   `WHAT-IS-LEFT-2026-11-30.md` is on `claude/peaceful-wright-7z5yr2`, `063d68dea`, not on `main`). Already ruled, off
   the list: `eq` of two Pairs or Lists built apart (S436, the user's "Yes to all decision", 2026-11-29); slice 7's
   pins 314 / 17 / 102 (F5, the user's "okay", 2026-11-30; the two guards' comments now quote it). Still open, put to
   the user again the same day: `is` (identity in the product, or a ruled refusal on lite's door); "the same JSON
   document" (a product function, or the assert's own definition); the recorded inconsistency of
   `abs(1.5 - 2.5)->cast(@Number) <= 1->cast(@Number)`, false, beside the same arithmetic cast inside, true (fix, or a
   register row); B10, reading the golden instead of printing the actual (unparked: step 9 merged 2026-12-01); and
   deleting the slice 7 scratch branches (17 on the remote). The newer copy adds three of the next program's: phase
   1's design, the core API proposal's decisions A to H, the shrink-only script following a renamed file.

33. **The user's rulings of 2026-12-03 on the open list, and what was done with them** (the answers put that day to
   "1 Any downside to c12? ... 13 what's the reference lane fix?"; the user's reply, item by item: "3/ okay", "4/ (I)
   okay", "5 okay", "7 okay", "8 okay", "9 okay", "11 okay", "12 okay", "Json okay", "Find cause, if not crazy expensive
   fix it", "B10 seems a lot of work for little gain").
   - **C14 done** ("yes the sql lite ran!"): every door's activity reports lite's own SQL for the database the statement
     ran on; `ActivityTexts`, `LITE_ACTIVITY` and legend-engine's form deleted. On DuckDB two corpus tests go fail ->
     pass (`testSubAggregationMultiLevelJoinString`, `testBase64H2`) and one pass -> fail,
     `testQualifierFunctionConsistencyWithDataTypeProperty`: it edits the reported SQL with `replace` looking for
     legend-engine's quoted alias, which lite's DuckDB SQL writes bare -- a print in the middle of a computation (the
     print rule's 5), posted to the user as a register row the same day and ruled ("yes activity reports"): register S461,
     which replaces S310's second half, and `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md` section 35.
   - **Slice 7's 17 research branches** ("okay delete the branches if not needed"): every tip is kept by one archive
     commit, `e2a91bfd5` on `claude/archive-slice7-research-z7trsb` (an empty tree, one parent a branch), so each
     commit the records cite still resolves. Deleting the 17 from a session is refused by GitHub's proxy (403); they are
     deleted from GitHub's branch page by the owner.
   - **C13(i) done** (the test door's half): a generator's timestamp text is a fact of its code's edition, written by the
     type-checker on its node (`TypedTestDataGen#timestampsToTheSecond`, from the edition rows'
     `generatedTimestampsToTheSecond`); legend-engine's to-the-second form is the core's (`LitePrinting.TO_THE_SECOND`);
     the edge's `TestDataRoutes.FUNCTION`, the style's two-form `Printing` and the facet's `testDataTimestampText`
     deleted. The route's layout (C13 (ii)) waits on the user's answer.
   - **The abs/cast inconsistency fixed** (recorded 2026-11-29): two readers said which number family a value typed
     Number holds -- the type-checker's join through arithmetic, stopped by an upcast, and the readers of a comparison's
     held types, which read through an upcast and stopped at arithmetic -- so `abs((1.5)->cast(@Number) -
     (2.5)->cast(@Number)) <= 1->cast(@Number)` was the database's `<=`, true, beside the same arithmetic upcast
     outside, false. One list of the arithmetic natives and one join (`compiler.spec.typed.HeldValues.ARITHMETIC`,
     `joinedType`, `joinedKind`), read by the type-checker's held types (`EqualityClasses.held`) and the lowering's
     (`MixedEncoding.kindThroughUpcasts`): both false, as lite's ordering rule says. The equality ledger shrinks 3 lines.
   - **"The same JSON document" stays the assert's own definition** ("Json okay"): no product function.
   - **B10 (reading the golden instead of printing the actual) is not pursued** ("seems a lot of work for little gain").
   - **The per-package edition map stays as it is for now** ("12 okay").
   - **To do, ruled:** C07b relabelled a harness hook, its core readers moved into `testplan` ("3/ okay"); C05 an edition
     row ("7 okay"); F02 measured, then fixed ("8 okay"); C04 (b), the translator handed to the test planner ("11
     okay").
   - **Put to the user again the same day, waiting:** unifying `WrittenAs` with the swapped call's record (the
     table already decides real things, item 31's guard holds for the field alone); C12 (the one-value JSON shape at the
     edge, the product keeping its always-array shape); C35 (the execution id a product feature, the plan never handed to
     a writer); C13 (ii) (the route's layout re-spelled at the edge from lite's generator); C15 (5 corpus tests a lane,
     all `rewrittenQuery` reads in `nonGroupBy.pure`: delete with a row, or a harness hook); `1 == 1.0` outside a store
     (legend-engine's generated Java answers true for an `Integer[1]` and false for an `Integer[0..1]`: lite keeps Pure's
     false as a row; and lite places a query's own filter over a model-to-model class under a graph fetch inside a store
     query where legend-engine runs it in Java, a placement defect); `is` for instances, enumerations and model elements,
     refused for primitives in lite; C06 (41 corpus tests carry a qualified key, none reads one mid-computation: the
     presenter costs no test); the C14 row; deleting slice 7's 17 scratch branches.

34. **The user's rulings of 2026-12-03 on the second open list** (the answers put that day to "1/ ideally merges into one way
   of writing ... 7/ yes let's do map to see recommendations"; the user's reply to them: "Okay agree with all").
   - **What the code wrote, one way:** the note on each call (`TypedNativeCall.written`) stays and the lookup table
     (`WrittenAs`) is deleted: the table holds only one-for-one swaps and cannot say which overload was written. What
     the code wrote is the same in every edition, so the note is no edition read. Built 2026-12-03: `builtin.WrittenAs` is
     deleted, and a call of a function the type-checker writes only in place of the code's call
     (`Pure.WRITTEN_IN_PLACE_OF_A_CALL`) that holds no record of what the code wrote is refused where it is made
     (`TypedNativeCall`'s constructor; `EditionRowsTest`). No recorded answer moved.
   - **`is`:** an instance by its identity, an enumeration's value and a model element, decided where it is planned; a
     primitive refused where it is compiled, the error naming `==` and `eq`. legend-pure's ten `assertIs` tests are nine
     model elements and one instance; the corpus has none. Built 2026-12-03, register S463: `is` is a platform function
     of the registry (`Pure.AT_BOOLEAN_IS`), planned as `eq` (`Scalars`); the type-checker refuses a side of no identity
     (`EqualityFacts.hasIdentity`, `Typer.compared`; `ObjectIdentityTest`).
   - **`1 == 1.0` outside a store query:** Pure's false, register S462 (legend-engine's Java answers true for two required
     values and false for a value that may be missing; L4's move from true to false moved no recorded answer).
   - **The model-to-model placement defect** (item 33's last bullet): a test first, then the planner's placement rule.
     Built 2026-12-03: a query's own filter on a class a model-to-model mapping makes, under a graph fetch with no
     chained connection, keeps legend-pure's meaning, as legend-engine runs it in its generated Java
     (`Placement.filtersOutside`, `StampedCode.filters`, `StoreResolver.placedFilter`;
     `EngineTablePlacementTest.anUnchainedGraphFetchsOwnFilterKeepsLegendPuresMeaning`). Left as found: under a chain,
     the transforms substituted into a pushed filter are still placed outside, where legend-engine pushes them into its
     SQL (the map's list).
   - **Activity reports:** register S461 (item 33). **Slice 7's branches:** archived (item 33).
   - **The map of what is left** ("yes let's do map to see recommendations"): `one-edition-MAP-2026-12-03.md`, beside
     this plan. Its rule, agreed the same day after the user's question "are we actually sticking to our goal of one place
     to make decisions?": nothing for legend-engine's tests inside the core. The plan-text answers built as a slot the
     planner reads (C07b, the scratch branch `claude/one-edition-c07b-wip-z7trsb`, never verified) broke it, and are
     parked for the map's spike.
35. **The user's rulings of 2026-12-03 on the map's decisions** (`one-edition-MAP-2026-12-03.md`, section 7; the answers
   put that day, then the user's "One object - okay / Connection - okay / Test data - okay ... Yes on run id").
   - **One result as a bare object** (C12c): legend-engine's door's presenter unwraps an array of exactly one object in
     Java; the product keeps its array, and the edge's rewrite of the product's SQL (`EdgeLoweringForms.oneBare`) goes.
   - **An object reference's connection** (C12d): connection data, the connection as the model declares it (the door's
     input, before the harness moves a lane's connection off H2, so legend-engine's goldens still match), printed as
     legend-engine's connection JSON; legend-engine's URL-safe base64 alphabet at its door. Lite's H2 dialect does not
     write base64 yet: lite's gap, to close.
   - **The test-data generator's layout** (C13, its second half): the planner returns the tables and rows as data; the
     route's presenter orders them by schema and table name and words the "no row identifier" refusal from a fact the
     planner states. `TestDataPlanner.Printing` goes.
   - **The run's id** (C35): a fact of every answer, a product feature; no writer is handed the plan -- the four facts
     legend-engine's answer reads from it (its SQL, whether the run writes, whether an answer is sent, its stated
     columns) are facts the result states before it runs. `ResultSink.execution` and `planned` go.
   - **The plan texts** (C07b; the user: "Yes to the first two"): answered on the body after inlining, where the core
     answered them before the spike, through one neutral core step that hands the body out and takes it back checked
     (no user call left, its types intact). The harness alone uses it; nothing in it names legend-engine. The spike's
     staging before inlining (`PlanTextStage`'s walk, `ThroughHelpers`' copy, `BodyDriver.harnessStaged`) goes, and
     `EnginePlans.toSqlString`'s H2 default becomes a refusal. *Built 2026-12-03 (C07a and C07b).* The core's step is
     `planner.AfterInlining`: the planner hands it each statement of a body after inlining and unrolling (and a plan
     handle's call alone, for the rows it registers under the handle), and takes back the statement with its type
     intact and no user call the inliner had removed; a call of a plan text, a DDL text or (outside a handle's rows) a
     plan handle that is still there, or any where no step is installed, is refused by name (`AfterInlining.refusal`,
     S427 amended). The product's doors install none. The harness's door input is the test runner's
     `testplan.UpstreamPlans` (the step, and the seed SQL texts a setup's statements are asserted in), which
     `compat.HarnessDoor.dressed` installs at the two compatibility doors and legend-engine's project door installs
     (`compat.EnginePlanTexts`, over the edge's `EnginePlans.AFTER_INLINING`): C07a's admission list is which doors
     install it, pinned per door (`HookRulingTest.onlyTheHarnessesDoorInstallsThePlanTexts`). Deleted: the style's facet
     (`planner.UpstreamPlans`, `PlanStyle.facet`, `edge.PlanStyleFacets.KINDS`, `PureText.refusePlanText`), the
     routine table (`planner.PlanTextRoutines`), the planner's DDL text records (`Prepared.DdlText`, `DdlTexts`) and its
     generator text in the plan environment; the plan handle's readers moved to the edge. The spike's staging before
     inlining never reached the step branch (it stayed on its scratch branch), so nothing of it is left to delete.
     `toSQLString` over a database argument whose type is not statically readable is refused by name, where the facet
     defaulted to H2. The finish line: the core's C07a and C07b rows gone (5 -> 3), the test runner's input a harness
     hook row (C07).
   - **The routing activity** (C15; the same answer): kept, as a product fact -- the set an aggregation-aware query was
     routed to -- which legend-engine's door prints in its own text from that fact and the query it was given. The
     core's hook (`RoutedQueries`) and the edge's second call of the router go; the 17 tests keep their meaning.
   - **The graph keys** (C06; the user: "For graph I'm fine with presentation rewrite"): a presentation rewrite at
     legend-engine's door. *Corrected the same day.* This record first read that ruling as approving plan data too --
     "the plan states the answer's graph shape (each property and its typed arguments), and legend-engine's presenter
     spells its keys from it ... a ruled entry of `EdgeOnlyDataTest`" -- and it was built so (scratch branch
     `claude/c06-wip-z7trsb`). The user's answer when it was shown: "I don't think I knew I was approving 6 new fields
     on plan for graph presentation - I thought I was approving graph moving to presentation". The plan data was
     withdrawn before it landed. Ruled instead, to the three options then posted (the plan data; the presenter guessing
     from lite's key text, wrong where a date was written with zeros in its fraction or to the minute; lite's key the
     call as Pure writes it): "I kind of also vote for option 3 - if pure not normalizing either", "Okay great I like
     it", "Okay let's do it". A key with arguments is the property call as Pure writes it on every door
     (`synonyms(%2023-10-15T00:00:00)`, `byName('Smith')`, `classification($bd)`; a date at its written precision, which
     Pure keeps as part of the value), and legend-engine's presenter re-spells it in the JSON (a `%date` to the date and
     `+0000` after a time, a String's escapes undone). Nothing about the key rides in the plan. A Float or a Decimal
     argument stays refused (legend-engine's spellings read and posted the same day: a Float by `DecimalFormat("0.0")`,
     a Decimal through its printer's catch-all, `Decimal 1.50`). Register S465. Found while building it: legend-engine's
     door read an executed serialize's values only where the query was written inline; a query compiled from its text
     (`compileLegendGrammar(...)->at(0)->cast(...)`, two milestoning tests) or chosen by a literal `if` reached the
     judge as lite's text. The door now reads the query through the core's own structural selection
     (`ExecuteChainAssembly.selectedQuery`), so the presenter's re-spellings (the keys, C12c's one bare object, C12d's
     references) apply to those too. A key through the after-inlining step
     (the door setting each property's alias) was put and withdrawn the same day: a door editing the program partway
     through planning is neither its input nor its output.
   - **A list's text and a written DateTime's text** (C10 and C11, built 2026-12-03). First built as a two-value
     lowering enum each text rule took (lite's form, legend-pure's form), in place of the plan style's two kinds; the
     user stopped it half-built: "But the enum is just another mode flag disguised as an enum - this is exactly what we
     are trying to delete isn't it? Why do we need this if we have the right function twin?" The enum existed because
     the list printer recursed and its leaves differed; worked through with the user the same day, the differences
     that remained were two. A LIST's text: legend-pure prints `[a, b]`, lite printed a JSON array (S316 (c), the
     user's ruling of 2026-11-10). Offered "all JSON, all Pure, or mixed", the user: "I would pick the one that makes
     the code most simple and fast", then, to the recommendation of Pure's form everywhere, "Okay let's do it": one
     text in every edition, `[a, b]` (register S466), the two-form kind `ListTexts` and its forms deleted. A WRITTEN
     DATETIME's text: legend-pure prints it at its written precision with `+0000` (`%2014-01-01T00:00:00.00` prints
     `.00`, which no timestamp carries); lite prints its canonical text (S312). The user: "And we def need it for
     datetime literal yes?" -- yes: a function legend-pure's edition, and legend-engine's outside a store query (and
     on a database it has no text of its own for), write for `toString` of a DateTime (`dateTimeTextAsPure`) and for
     `format` (`formatAsPure`, a written DateTime in a `%s` or bare `%t` slot): a constant where the DateTime is
     written, lite's text otherwise (a computed DateTime is printed at a last step in Java, the user's "go with lite in
     the middle" of 2026-11-26). An assert's message `format`, built after typing, is the edition's function too
     (`SpecCompiler.asTheEditionMeans`). The two-form kind `DateTimeTexts`, its forms, the lowering's `Styled` and the
     rules' `StyledRule` deleted; `Edition` is the last two-form kind, leaving with the style at L9.

## 3. What is proven (branch `claude/edition-proof-z7trsb`, draft PR #147 for CI)

| Kind | Proof |
|---|---|
| Meaning becomes a core function the type-checker writes | P1, P2, P5, P6, P7: `substring`, `divide`, impossible cast, `trim`, `sort` ties, the comparisons, the host judge's number rule; every answer suite unchanged |
| Placement, for every program | P1, P6, P10; the door's four placement switches deleted; lite's SQL-size pins unchanged |
| Which database | P2; the parseDecimal spike (`6bd77c953`): a different answer per database, from legend-engine's own templates, and the `parsedDecimal` lowering choice deleted. It moved exactly the answers the judging rule said it should (two PCT lane tests reproducing legend-engine's wrong answer, two corpus tests failing on DuckDB as legend-engine's would), which proved the per-database row. Then ruled option A (the user, 2026-12-02): `parseDecimal` is Pure's in every edition, the row deleted (`529e43826`); the per-database row stays proven for the functions that need it |
| Editions as the edge's data; mixing | P3; P4 |
| Connection data | P8; swapping legend-engine's H2 settings for lite's moves 1 corpus test |
| SQL shape only, deletable | measured: `existsJoin` and `whereZones` set to the product's form move 0 tests |
| Each lowering choice's kind | measured one at a time (the flip runs): `objectReferenceConnection` and `executeValues` are format; `parsedDecimal` and `parsedJson` meaning; the list and date-time texts meaning in the middle of a computation |
| Format moves to the presenter | the `executeValues` spike (branch `claude/edition-execvalues-z7trsb`, `4f5c24a3b`). legend-engine's "one result prints as a bare object" rule left the SQL and is applied in Java at the edge, as one more print of the print rule. Every answer is unchanged, the 16 graph-fetch tests included; the only cost is one more core member reached by compatibility |
| The other databases | the database lanes, one session per group, `main` (`f9d7c7c53`) against the proof at `23607e8fd` (P1 to P10 and the parseDecimal spike), PCT channels A and B, test by test: no outcome differs on SQLite, MongoDB, Postgres, Trino, MariaDB, MySQL, ClickHouse, Snowflake, BigQuery or Databricks (Databricks: channel A 1249 pass on both; channel B 1270 verdicts identical, its 21 errors the same old Databricks errors on both). Two defects found on `main`, not the proof's: MariaDB's channel B list order is nondeterministic, and BigQuery's channel B has 19 tests failing with "UNION ALL incompatible types STRING/INT64" |
| The harness behind one setting | not yet proven: the largest remaining job (85 decision points) |

## 4. The landing, in order

Each step is a pull request from a fresh branch off `main`, with the process in section 5. Each says which census
rows it deletes, the numbers before and after, and the guard pins it moves (each on the user's word).

| Step | What | Census rows | Deletes |
|---|---|---|---|
| L1 | **The finish-line guard.** The edition ledger widened to every census mechanism, shrink-only, with section 1's targets. Plus the design's final structural guards, pulled forward: only `compiler.spec.edition` references the edition; no edition field in a plan; door switches in one closed registry with a ceiling; a new hook implementation or style kind refused. | all | nothing yet; nothing can grow |
| L2 | **Dead and SQL-shape-only code.** The edge's dialect subclasses that override nothing, `existsJoin`, `whereZones` (sequenced with step 8 round 2's EXISTS work), and the dead switches. | C01 (part), C12e, C12f, C37, C42, C43, C44, H11, H12 | ~1,000 lines |
| L3 | **The one edition as data.** Editions as rows the edge contributes; per-package editions; the host judge's rule from the code. | C20 (kept), C21, C29a | the comparison settings' door classes, `HostForms`' number rule |
| L4 | **Meaning into edition rows, family by family.** legend-engine's table: `substring`, `indexOf`, `round`, `dateDiff`, `toOne` of empty, Float and DateTime `toString`, `isNumeric`, the parses, `trim`, `splitPart`, `toDecimal`, the ties and extremes, the checks. Then the legend-pure-only texts, `parsedDecimal`, `parsedJson`, the feature flags, the mid-calculation texts. Each built the P1/P2/P5 way and measured, then its row deleted. The fidelity fixes ride here: F04 `parseDecimal`, F05 SQLite, F09 service tests in legend-engine's edition, F10 channel B's rewrites; and lite's answers to S456 to S460 measured, each made Pure's where it is not (section 2 item 14). | C02, C08, C10, C11, C12a, C12b, C16c, C17, C18, C25 | `EditionTable`, `NamedRule`, `LiteEditionTable`, the edge's tables |
| L5 | **Placement and database as planner facts** (P10, P2). The mark goes once L4 empties the table. PCT's harness wraps each case in `from(runtime)` at legend-engine's door, as upstream's adapter does (section 2 item 16), so `Harness.wholeInTheStore` and the two legend-engine styles go. | C16b, C16d, C19 | the door's placement switches, the `outsideStore` mark |
| L6 | **Connection data** (P8). | C03 | `DatabaseSettingsForm` as a style kind |
| L7 | **Formats to the doors' presenters.** Trace cell, graph keys, plan texts (to the harness), test-data printing, activities, routing, spans, error and store words, cell texts, writer hooks, `executeValues`, object-reference connection. And C07a, each door's admission list as a door input with its guard (section 2 item 15). | C05, C06, C07b, C12c, C12d, C13, C14, C15, C24, C29b, C34, C35, C38, C39 | the style's two-form kinds and facets |
| L8 | **The harness behind one setting naming the door.** The engine-text assert arm, the run hook, the plan's compatibility extensions, the ledger recorder, the test audience, the corpus's configuration; the judge's choice loses its link to the style. | C09, C26 (link), C27, C28, C30, C31, C40, H01-H05 | `test.Audience`, the identity checks on styles, the four harness properties |
| L9 | **`PlanStyle` deleted,** and the planner's `Edition` with its interim check. First, its own slice: C04, legend-engine's raw H2 SQL translated as the corpus door's input, the harness's own dialects deleted (section 2 item 19). | C01, C16a | `PlanStyle`, `planner.Edition` |
| L10 | **The matrix test:** every edition row in every edition, and a mixed case (a lite project depending on a legend-engine project, its source in legend-engine's grammar, called from a lite query and a lite test: item 24). Section 1's targets met; the census re-run from the code reads them. | all | - |

**The order, amended 2026-12-02 by L8's dependency read** (a read-only review of `main`'s code, recorded here): L8
needs nothing from L2-L7, so it comes right after L1 (L7 is easier after it: the plan texts it hands to the harness
need the harness's home). The read's corrections:
- **C40, the catalog's preload, stays a plain run option** (the planner reads it: `planner.ProgramKinds`, `PlanMaker`,
  `SystemCatalog`); keyed on the door it would put a door's choice in the planner. L1's table marks it KEEP.
- **Two rows had no step:** C04 (raw SQL in the harness's dialects, which keeps `HarnessText.Style` alive) goes to L8, as
  the corpus door's input translated before planning; C07a (admitting legend-engine's plan-text functions) goes to L7,
  as the query doors' refusal by name. Without them L9 cannot delete `PlanStyle`.
- **Few of L8's sites ask who is asking:** of C09's 29, two (`EngineTextGates`, `SqlTextVerdicts`' identity gate); the
  rest key on whether the arm is installed, and stay. `PlanStyle.answers` has one caller and goes in L8 with its three
  implementations (and defect F03).
- **L8's order:** delete H05 (`legend.judge.mode`, only `host` accepted); one property for H01, H02 and H04
  (`legend.harness.door`, read by one class, each harness's default today's); a `TestHarness` setting in `testdoor` whose
  hooks carry C27 and C28; C09 onto it (`PlanStyle.answers`, the identity gates deleted); C26's link onto the setting's
  judges; C30 (`test.Audience`) folded in; C04; then the re-pins. F01 lands before the run-hook move or with it.

The two product bugs the census found go in early as small fixes of their own:
- F01: a legend-engine project's test whose assert prints always fails.
- F02: legend-engine's door compiles models in lite's grammar.

## 5. How each step runs

**Amended 2026-12-02 by the user** ("We need to massively increase our velocity"; "Can we merge all the PRs ... into single
PR"; "No fan out, all coding work here only, you can use other sessions and lanes to run tests at medium and audits at
high, can also use throw away CI runs to run Linux only CI for faster loop if that is helpful - main thing though is to
batch up more work here before doing heavy gates and tests and audits so we can do more work faster, and when running
heavy/long things in background or other session use that time to do work in parallel here"):
- **One PR** for the whole program: #148. Each step joins its branch once verified; CI runs on it at milestones; it is
  merged once, at the end, on the user's word.
- **All coding in the working session**, no fan-out. Other sessions run tests (medium effort) and audits (high effort);
  throwaway Linux-only CI runs (the gate workflow's dispatch) where they shorten the loop.
- **Batch, then gate.** Several steps are coded and checked narrowly (a compile first, then the one test class or guard
  a change touches) before a heavy round, an audit and the database lanes run over the batch together.
- **Never idle.** While a round, a lane or an audit runs, the next step is coded in a second worktree.
- **One measuring pass for guard pins:** a round regenerates every pin its change is expected to move, each with the
  step's dated reason, and every move is checked to be a shrink (or brought to the user) before it is accepted.
- The moved answers and guard pins brought to the user with their register rows; nothing pushed to `main` without the
  user's word.

Every step's report leads with section 1's numbers.

## 6. Open questions for the user

1. (Answered 2026-12-02, section 2 item 4: the corpus's DuckDB lane and legend-engine's wrong answers.)
2. (Answered 2026-12-02, section 2 items 7 and 8: P10's placement rule, mid-calculation texts.)
3. **The design doc's open questions:** grammar by edition (answered 2026-12-02, section 2 item 9: a door input, not
   the edition), and where a project will declare its edition beyond the stand-in (open).
4. **An Integer and a Float compared outside a store query at legend-engine's door** (item 28, 2026-12-03):
   legend-engine's Java answers `1 == 1.0` true (two primitives, Java's `==`), legend-pure false, lite false since L4.
   Keep Pure's answer and register it (S461, recommended: item 14's rule and the tenet), or answer legend-engine's.
5. **C04's form** (item 29, 2026-12-03): item 19's door rewrite needs a second fold of Pure string expressions at the
   door; or the test planner's one fold, with a translator the harness door hands it (recommended); or C04 left until
   `PlanStyle` goes.

## 7. Overlaps

- **Step 8 round 2** (`claude/step8-r2-*`) works on EXISTS, the same `existsJoin`/`whereZones` code L2 deletes. On hold
  since 2026-12-02 (section 2 item 11): the landing takes that code over.
- **Open PRs #139 and #140** touch the lowering and the dialects; each step rebases over them.

## 8. Where everything is

- Branches:
  - `claude/jolly-dirac-z7trsb`: the records;
  - `claude/edition-proof-z7trsb`: P1-P10 and the parseDecimal spike, draft PR #147;
  - `claude/edition-execvalues-z7trsb`: the presenter spike;
  - `claude/edition-flip2-z7trsb`: the flip measurements.
- Records:
  - the census and its three scans: `one-edition-code-census-2026-12-02.md` and its folder;
  - the proof: `one-edition-proof-2026-12-02.md`;
  - the design: `one-edition-holistic-design-2026-12-02.md`;
  - the doc-based census of 2026-12-01, superseded by the code census as the baseline:
    `one-edition-census-2026-12-01.md`.
