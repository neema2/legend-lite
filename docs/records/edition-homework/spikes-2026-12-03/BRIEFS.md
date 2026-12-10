# The one-seam spikes: the briefs (2026-12-03)

*The briefs the spike sessions were started with (the user, 2026-12-03: "the thing that has been working is real spikes
for each thing we are unsure about instead of trying to guess and then doing the work expertly after spike proves";
"do we want to do the spikes all in parallel in opus high/xhigh sessions?"). The list and its order are in the plan of
record, section 0a, "As amended". Each session gets the common part and its own part. A spike's product is its ANSWER;
its code is throwaway. The orchestrating session reads each report against the code, has each spike's diff audited
independently, and builds what passed, in order. Results are filed in this folder as they arrive.*

## The common part

You are running ONE SPIKE for the one-edition program of the repository neema2/legend-lite. A spike is throwaway code
whose product is an ANSWER: PASS, FAIL or PARTIAL against the criterion below, with evidence. It is not a landing, and
nobody will merge your branch.

HARD RULES
- Work only on a scratch branch you create from the base, named as your part says. Push it when you report, so the
  orchestrator can read your diff. Never push to `main`, `claude/one-edition-l4-z7trsb`, `claude/jolly-dirac-z7trsb` or
  the base branch. Open no pull request.
- Never make a guard green by moving a pin, a ceiling or an allowlist. A spike may leave guards red: list each red
  guard with one line saying why (expected by the change, or a real problem).
- One Bazel at a time in your container. Start long runs in the background and read or edit meanwhile; never sit in a
  foreground wait loop. Edit in a second worktree, never in the tree Bazel is building.
- No model identifiers in commit messages or files.
- Stay on the question. If the approach cannot work, STOP and report why, with the evidence; do not redesign around
  it. If you find a second problem, note it in your report and move on.
- Every answer that moves (a test whose verdict or message changes, a refusal that appears or goes) is listed in your
  report. Never "fix" one by editing an expectation, a golden or a roster.

READ FIRST, in the checkout
1. `AGENTS.md`: the section "The one-seam goal" WITH its amendment of 2026-12-03 (five places; zero calls from outside
   a hook's place), and "The fast dev loop".
2. `docs/CLOUD_SESSIONS.md` (Bazel in a cloud session: `tools/cloud-distdir.sh`, the disk allowance, running as root).
3. `docs/records/edition-homework/handoff-2026-12-03/START_HERE.md`: its head "State as of 2026-12-03 (late)" and
   section 6 (how to work; how to read failures from `test.xml`).
4. `docs/records/edition-homework/one-edition-PLAN-2026-12-02.md`, section 0a, "As amended".
5. `docs/records/edition-homework/one-edition-MAP-2026-12-03.md`, section 5: what the earlier spikes found and what
   their audit found. Do not repeat a failure recorded there.
Then what your part names.

MEASURE
- First the narrow runners: compile; the tests of what you touched (`--test_filter`); one corpus test with
  `bazel run //spec:corpus_one -- <duckdb|h2> <test fqn>` (about 2 minutes).
- Then the corpus on DuckDB and H2: `bazel test //spec:corpus_duckdb //spec:corpus_h2 --keep_going --jobs=3
  --local_test_jobs=2`, in the background (about 40 minutes a lane). Compare with the BASELINE of the same base commit,
  which a measure-only session pushes to the branch `claude/spike-baseline-f4703r` (its `spike-baseline/BASELINE.md`
  says where each lane's measured rosters and failure messages are). If it is not there when you need it, run the base
  yourself. The criterion is IDENTICAL: the same tests pass, fail and skip, with the same failure messages.
- The guard's numbers: `bazel test //compatibility/test-runner:guardrails --test_filter=OneSeamLedgerTest`; where its
  pins no longer match, its failure message prints "The measure, as pinned" (read it from `test.xml`). Report the
  numbers; do not re-pin.
- Setup: `export PATH=/root/.local/bin:$PATH; tools/cloud-distdir.sh <your targets>` (about 8 minutes cold). At
  Bazel's default concurrency the container's memory kills a heavy test now and then: keep `--jobs=3
  --local_test_jobs=2`, and rerun alone a target whose log ends mid-run.

REPORT, with `send_message` to the orchestrator's session, under about 700 words, starting
"SPIKE <name>: PASS", "FAIL" or "PARTIAL":
1. The answer to the question, in two sentences.
2. What you built (the files, the shape), your scratch branch and its head commit.
3. The measurement: per lane, base against spike; every moved test with both outcomes and the first line of each
   message; the guard's numbers.
4. Guards left red, one line each.
5. What you would do differently in the real build, and what you could not check.
Then stay available with your logs and your warm Bazel.

## Baseline (measure only)

MEASURE-ONLY. Edit no tracked file of the product, the tests or the guards. Your one push is a scratch branch that adds
a results folder, `claude/spike-baseline-f4703r`, made from the base.

WHAT IS MEASURED: the base the spikes start from (the scratch branch "batch A" with its audit's fixes). It has only
ever run the focused round, never the corpus, so this is also the first measurement of batch A itself against the
committed rosters: report every test where the measured outcome differs from the committed roster, prominently.

RUN, on the base:
1. `bazel test //spec:corpus_duckdb //spec:corpus_h2 --keep_going --jobs=3 --local_test_jobs=2` (background).
2. Then the focused round: `bazel test $(cat docs/records/edition-homework/handoff-2026-12-03/focused-round-targets.txt)
   --keep_going --jobs=3 --local_test_jobs=2`.

COLLECT, per corpus lane: the pass, fail and skipped counts; the measured rosters (the fail, skipped and unordered
rosters the lane measures: `docs/GATES.md` says where a corpus lane's passes write their logs, ledgers and reports);
for every failing test, its name and the first line of its failure message; whether the lane is green against the
committed rosters and, if not, exactly which tests differ and how. For the focused round: every failing test with its
message.

PUSH: a folder `spike-baseline/` at the repository's root holding those files and a `BASELINE.md` that says what each
is, the base commit, and the counts, on the branch `claude/spike-baseline-f4703r`. Then message the orchestrator
("BASELINE: ...", under 400 words): the counts, the differences from the committed rosters, the focused round's
result, how long each run took. Stay available.

## Spike A: the H2 setup SQL at the step after inlining; then `PlanStyle` deleted

Scratch branch: `claude/spike-a-setup-sql-f4703r`. Two parts; the second only if the first passes.

**A1. THE QUESTION:** can legend-engine's H2 setup SQL be translated by the harness at the planner's one step after
inlining, so that `SqlDialect.raw` and the harness's two SQL-writer subclasses are deleted, with no corpus verdict or
message moved?

BACKGROUND. The translator is `compat.RawSqlBoundary` (the harness's, about 220 lines of pattern rewriting: keyword
column names quoted, H2's type names mapped). Today it is reached by `compat.HarnessText`'s `DuckDb` and `Postgres`,
which subclass the product's SQL writers and override `raw(statement, writtenFor)`. `raw` is called in exactly two
places: `setup.CsvSeed.Step.Sql#runOn` (the core) and `testplan.EffectPlanner#statements` (the test runner). Because the
harness subclasses the writers, every call to any SQL writer counts as a call into a harness hook: 120 of the guard's
297. The step after inlining is `planner.AfterInlining`, called through `planner.StepAfterInlining#handed`, installed
by the doors that run legend-engine's and legend-pure's tests (`compat.EnginePlanTexts` over
`edge.EnginePlans.AFTER_INLINING`).

PRIOR SPIKE (read its code and its audit; do not copy its staging). Commits `b946effbb` and `932e3198c` on the branch
`claude/one-edition-spikes-z7trsb` translated the text in a stage BEFORE the core plans (`testplan.SetupTextStage`),
rebuilding the execution context through its 16-part constructor (fragile) and reading through helpers with a copy of
the inliner. No corpus verdict moved. Its audit (the map's section 5, finding 5) found that it missed setup SQL the
core builds at planning: the runtime handed to `execute(...)` in a body (`ExecuteChainAssembly`, its
`testDataSetupSqls`, to `LoadPlanner.statementSeeds`).

WHAT TO TRY. The harness's step after inlining rewrites, in the statement it is handed: (i) an `executeInDb` call's SQL
text (it may be built from lets or mapped over a list: fold it as the effect planner does, `Literals.joined`); and (ii)
the setup SQL an execution context carries. The core and the test runner then run every raw statement as written. If
the statement's shape makes (ii) fragile, say what ONE narrow core entry would make it clean; do not rebuild a 16-part
record by hand. The text the referee's ledger records (`EffectPlanner.Statement.recorded`) stays the text as authored.

PASS: `SqlDialect.raw` and both `HarnessText` writer subclasses deleted; the translation called from one place, the
harness's step; the corpus identical on DuckDB and H2; the guard's numbers reported.

**A2 (only if A1 passes). THE QUESTION:** with the harness needing no SQL writer of its own, can `database.PlanStyle`
and `planner.Edition` be deleted -- the SQL writer chosen from the connection's data; H2's two settings
(`edge.PureText`: `MODE=LEGACY`, `DEFAULT_NULL_ORDERING=HIGH`) handed with the connection; the edition handed to the
type-checker directly -- with no corpus verdict moved?

CONTEXT: the map's section 3, piece A. The guard's list has `PlanStyle` called from 17 places (`dialect`,
`objectReferenceConnection`, the edition hand-off `twoForm`) and `planner.Edition` from one.

PASS: both types deleted, or reduced to nothing a door installs; the corpus identical; the numbers reported. If
something else still needs the style, name it exactly and stop.

## Spike B: the step after inlining as ONE call

Scratch branch: `claude/spike-b-one-step-f4703r`.

**THE QUESTION:** can the planner hand statements to the step after inlining at ONE point, under a contract that is
exactly its signature (a statement in, a statement out; nothing written into the planner's state), with every
plan-text corpus test keeping its verdict?

BACKGROUND. Today `planner.StepAfterInlining#handed` is called from five roads: `planner.ProductStatements#prepared`,
`planner.BodyPlanner#stagedSide`, `planner.PlanAllocations#registerPlanRows`, `testplan.BodyDriver#helperAssertRoot`
and `testplan.Seeds#ddlTexts`. The harness's step (`edge.EnginePlans#answered`) also WRITES a plan handle's rows into
the planner's environment (`PlanEnv#planRows`), for which `ArchitectureTest`'s `PLANNER_ENTRIES` was widened. The test
runner carries the step and three more members in `testplan.UpstreamPlans` (`afterInlining`, `engineSeedSql`,
`engineSeedSqlFromRecords`, `check`), called from four places; and the edge's lambdas of
`compiler.spec.NativeDispatch.Routine` are a third hook type. The guard counts 6 + 7 + 1 = 14 calls for the one
plan-text decision. Why after inlining and not before: the map's section 5, spike 1 and its audit.

WHAT TO FIND OUT, in this order:
1. Why are there five roads? Is there one point all five pass through, or can they be made to pass through one? Name
   it.
2. Can a plan handle's rows travel as data the step RETURNS, which the planner registers itself, instead of a write
   from the edge?
3. Can `testplan.UpstreamPlans`' other members become part of the same one call: a seed's setup SQL text as a call in
   a statement the step answers; the body's check as the product step's own refusal?

PASS: `planner.AfterInlining` called from one place and nothing else called for plan texts; no write into planner
state from the edge; the corpus identical. PARTIAL is a fine answer: say which of 1 to 3 held, which did not, and
exactly what stopped it.

## Spike C: a printed side and an error's words through one presenter call

Scratch branch: `claude/spike-c-one-print-f4703r`.

**THE QUESTION:** can a test run's printing go through ONE call -- the run hands a side's typed rows to the door's
presenter once and takes the side's value back -- covering the four printed answers and a caught error's words?

BACKGROUND. `testexec.EdgeHearing` has `printedText`, `printedLines`, `printedInteger` and `printedBoolean`, called at
four sites in `testexec.TestRunner.Moved#printed` (one for each of `TestPlan.Side.Printed.Answers`), and `caught`
(`testexec.BodyRun#caughtMessage`). `AGENTS.md`, "The print rule", step 3, names the point: the side's typed rows are
back in Java, the edge prints, the host judge judges the assert it was given, and the edge compares nothing.

WHAT TO TRY. One method that takes the side's print record, its columns and its rows and returns the side's value rows
(the text, its lines, the Integer or the Boolean: which one is the plan's data, already on the side), called once in
`Moved`. And the error's words through the same presenter, or through the hook that already words an error
(`error.ErrorRecord.Words`): say which is right, and why. Add no flag and no enum the test runner branches on.

PASS: five calls to one (or to two, with the reason); the corpus on DuckDB and H2 and
`//compatibility/test-runner:tests` and `:tests_as_legend_engine` identical.

## Spike D: one SQL-text assert shape judged at the verdict; then the referee's ledger

Scratch branch: `claude/spike-d-replay-f4703r`. Two parts.

**D1. THE QUESTION:** for ONE SQL-text assert shape -- `assertEquals('<golden sql>', toSQLString({|...}, mapping,
DatabaseType.H2, extensions))` at a body's root -- can the assert be judged at its verdict step in the run, with our
rows read at the assert as a side and the referee called once there, with no hold and no decision after the run, and
every corpus test of that shape keeping its verdict?

BACKGROUND (read the code). Today it happens in three moments.
- Planning: the harness's arm (`compat.SqlTextVerdicts`, reached through `testplan.EngineTestText` and the gates in
  `testplan.EngineTextGates`; 15 calls, from `testplan.AssertVerdicts` and `DatabaseAsserts`) recognises the assert,
  finds the query behind `toSQLString` and plans "our rows" into an `Appeal` record (the test plan's extension).
- The run: at the verdict, `testexec.BodyRun#judged` hands the two texts to the hearing (`compat.Appeals`, through
  `SqlTextRuns.judge`). Equal texts hold. Otherwise the assert is HELD and the run goes on.
- After the run: `Appeals.decide` reads our rows (each a plan of its own, through a `SideReader` of the harness's) and
  the referee (`compat.SqlReplayReferee`; its implementation is `spec/src/test/java/com/legend/harness/ReplayReferee.java`)
  replays the golden on its H2 copy; the reports kept back are released in order.

The hold-then-decide exists for a reason that is gone: the rows were once planned during the run, so the whole appeal
moved after it; since 2026-11-06 they are planned with the assert (`SqlTextRuns`' comments). And a side read only on
demand already exists: an assert's message (`TestPlan.Verdict.message`, read through the runner's own reader only where
the verdict fails).

WHAT TO TRY. Plan "our rows" (and the population, where the arm plans one) as sides of the verdict read on demand; at
the verdict, where the texts differ, read them through the runner's own reader and call the referee once; the verdict
is immediate and in order. For this spike leave the arm's recognition where it is (the planning-side call is another
question): change only WHEN and HOW the appeal is decided.

THE KNOWN RISK; answer it explicitly. On the H2 lane the referee replays the golden on the body's own session
(`SqlReplayReferee.verify` takes the session). In the middle of the run that is a statement outside the plan
(`AGENTS.md`, invariant 3: exec runs only the plan's statements; `SentStatementsAreThePlansTest`). Does it break a
guard, a transaction or a savepoint? If it does, name the smallest honest alternative (the H2 lane replaying on a copy
too, or the decision staying after the run on H2 alone) and say which you would take; do not build both.

PASS: for that shape, no hold and no decide in `compat.Appeals`, no report kept back, no `SideReader` of the
harness's; the corpus tests of that shape, and the whole corpus, identical on DuckDB and H2. List what of
`compat.Appeals`, `compat.SqlTextRuns` and `testexec.EdgeHearing` could then be deleted if every shape followed.

**D2 (if D1 passes, or is partial with the judging in the run). THE QUESTION:** what is the least the referee's ledger
needs from the run? Today it is `testexecutionplan.Edge` (`effect` and `seed` at planning; `seeded` and `effectRan` at
the run; the flag `records()`; 9 calls), with the referee's copies made inside the test runner (`testplan.RefereeCopy`,
`EffectPlanner.Statement.recorded`). Can it be the two step events the run already reports (`ProgramRunner`'s sink has
`seeded` and `effectRan`), with the copies made by the harness? Report a design in half a page, with the calls it
leaves; build it only if it is small.

## Spike E (2026-12-04): an SQL-text assert recognised ONCE, at the door (the planning half of the referee)

*Added after spike D5 and its audit, and after the user's question of 2026-12-04 ("can you teach me ... how the referee
stuff will happen? Is the design right?"). Spike D settled WHEN an SQL-text assert is judged (at its verdict, one call).
This spike is about WHERE it is recognised and planned.*

Branch `claude/spike-e-door-text-f4703r`, made from the head of `claude/spike-d-replay-f4703r` (`fa571648`, spike D5:
every SQL-text assert judged at its verdict). That base's corpus results are identical to the baseline; six guards of
compatibility's are red there by D5's own change (`RESULTS.md`, the audit of spike D5): not yours to fix or to count.
A correction to the common part: a corpus lane takes about 3 minutes warm, not 40.

READ, after the common part's list: `RESULTS.md` in this folder (spike D with its follow-ups, D5 and its audit; spike
C and build C, the print rule's run half); `AGENTS.md`, "The print rule"; then the code: `compat.UpstreamPrints`
(`marked`: the door's rewrite of a typed body, installed as `compat.Harness`'s `marks`, a `UnaryOperator<TypedQuery>`),
`compiler.spec.typed.TypedPrinted`, `compat.PrintedSides`; and the arm: `testplan.EngineTestText`, `EngineTextGates`,
`EngineTextPlanning`, `TextAsk`, `TextPlanned`, `TextCollector`, their call sites in `testplan.AssertVerdicts`,
`DatabaseAsserts`, `BodyDriver` and `JudgePlans`; `compat.EdgeEngineTestText`, `compat.SqlTextVerdicts` (1,609 lines),
`compat.Appeal`, `compat.EngineTextJudgment`.

WHAT IS THERE. legend-engine's tests assert its SQL text against a golden; lite never writes that text, so the harness
judges such an assert by ROWS (the golden replayed on the reference H2 against our rows). Today the TEST PLANNER asks the
harness about it while it plans: is this helper a root arm's (`isRoot`), do an equality's sides reach upstream's text
(`reachesUpstreamText`), plan the arm (`plan(TextAsk)`, the planner's environment handed over inside an opaque
carrier), is its answer "not a constant" and why; and the arm calls back into the planner through `EngineTextPlanning`
and a `TextCollector` (`collect`, `planning`, `marking`, `restoreMarking`, `defer`). By the scoreboard: `EngineTestText`
15 calls from outside a hook's place, `TextCollector` 10.

The print rule did the same kind of job another way, and it is the precedent: the DOOR rewrites the typed body before
the test planner sees it and leaves a typed record on one node that the planners carry and never read; the test
planner plans the operand as it plans any side; at the verdict the run hands the typed rows to the harness.

THE QUESTION. Can the SQL-text assert go the same way? That is: the door's one rewrite recognises every SQL-text
assert in the typed body and replaces it with ONE marked node that says, as data, (1) the sides to plan, each an
ordinary typed expression the test planner plans as it plans any side (the golden's text; our text, still answered by
the step after inlining; "our rows", the query executed; a paged chain's population), and (2) a typed record for the
harness alone (what `Appeal` and `EngineTextJudgment` carry today: the kind, the mapping's and the class's names, the
enumerations, the temp tables). The test planner then plans that node GENERICALLY, an assert judged at the edge over
its sides, and knows nothing of SQL text: no `EngineTestText`, no `TextCollector`, no `TextAsk`, no gates, no
`EngineTextPlanning`.

STAGES. Report after stage 2 if it fails; do not redesign around a failure.
1. THE CENSUS, no product code: every shape `SqlTextVerdicts.plan` claims (the equality arm over a `toSQLString`
   producer, over an executed result's SQL, `assertSameSQL`, the dual golden, a golden read at the step, the plan-text
   goldens, the population and in-list temp goldens, any other). For each: how many corpus asserts on each lane (a
   temporary print in the build tree, reverted, never committed), and EVERYTHING it takes from the planner while it
   plans: what it reads off `TextAsk.env`, the splice hook, what it asks the collector, each call into
   `EngineTextPlanning`. That list of "ways back into the planner" is the heart of the answer: for each, say whether
   it is (a) something a rewrite BEFORE planning can state as an ordinary side or as data, (b) a fact about a side the
   test planner already works out for any assert (whether a side's chain ends in a sort, and on which keys), which a
   generic node could hand over, or (c) something that exists only inside the arm's own planning, and why.
2. ONE SHAPE END TO END, the commonest, with the old arm still serving the others: the door's rewrite, the generic
   node, the test planner's generic path, the judgment at the verdict as D5 has it. Both corpus lanes identical to the
   baseline: the tests, the messages, and the referee's outcome for every test (`[corpus2] referee-outcome` and the
   per-test lines).
3. MORE SHAPES, the commonest first, as far as the time allows; say for each one left why it is left.
4. THE NUMBERS: the first guard's (`OneSeamLedgerTest`), and the scoreboard's for `EngineTestText` and
   `TextCollector` (the test is on `claude/spike-scoreboard-f4703r`,
   `compatibility/test-runner/src/test/java/com/legend/OneSeamScoreboardTest.java`, with its line in `tests.bzl`:
   copy both in, report what it prints, pin nothing).

RULES OF THIS SPIKE, beyond the common part's.
- The door rewrites a program and nothing else: it plans nothing and runs nothing.
- No new hook, no flag, no "what am I". The node's record is DATA the harness alone reads; the test planner carries
  it and never branches on what it holds. If the core's typed tree needs a node, it is a generic carrier in the manner
  of `TypedPrinted`, and the core learns nothing of SQL text.
- Prefer the simplest carrier that works, and say which you tried: the node may be no new node at all (an ordinary
  call the door writes, of a function the harness declares, over ordinary sides and one record).
- Do not touch how our text is produced (the step after inlining: spike B's subject) or the referee itself.
- When you claim a path is taken, show the condition that takes it.

PASS: stage 2 holds, and the census shows every shape as (a) or (b). PARTIAL: stage 2 holds and some shape is (c):
name it, with the code, and what it would take. FAIL: stage 2 cannot be made identical; say exactly what moves and why.

ALSO ANSWER, in two lines each, from what you learn: what is the least the test planner must offer for this (the
node, the facts about a side); and how much of `SqlTextVerdicts`' 1,609 lines is recognition (the door's), how much is
planning that the generic path would do, and how much is the record's making.

## Spike F (2026-12-04): ONE road to the step after inlining (the planner's two inliner set-ups merged)

*Added after build B and its audit, and the user's question of 2026-12-04 ("Is it worth doing spikes for the 3 things
less sure about?"). Build B made the step after inlining ONE call of its hook, reached by THREE roads of the planner.
This spike asks whether there can be one road, and what it costs. Its size is unknown: that is why it is a spike.*

Branch `claude/spike-f-one-road-f4703r`, made from the head of `claude/build-b-one-step-f4703r` (`8b28d15`, or later
if its session has pushed fixes: take the head you find and say which). That base is green on the corpus against the
baseline but for one moved answer (`testAdjustDateTranslationInMappingAndQuery`, a false pass exposed); its audit's
fixes are being made by another session on that branch: do not make them. A corpus lane takes about 3 minutes warm.

READ, after the common part's list: `RESULTS.md` in this folder, the whole section "Spike B, the step after inlining
as one call" (its variants (a) and (b), what stopped one road, the audit's condition 7), "Build B" and "The
independent audit of build B" (its findings P2 and P4: behaviour that depends on which road plans a thing), and in
"Spike A" the follow-up A3 (the seeds planned from a statement before the step sees it). Then the code:
`planner.StepAfterInlining`, `planner.ProductStatements` (`prepared`, `prepare`, `inline`), `planner.BodyPlanner`
(`stagedSide`, `stagedRoot`, `inlinedSide`), `planner.PlanMaker`, and in the test runner `testplan.BodyDriver`
(`planHostSide`, the helper root) and `testplan.TestKinds`.

WHAT IS THERE. `StepAfterInlining#afterInlining` is the one call of the hook. Three planner methods lead to it:
`ProductStatements#prepared` (a statement), `BodyPlanner#stagedSide` (an assert's side), `BodyPlanner#stagedRoot` (a
helper's root). Behind them are TWO inliner set-ups, `ProductStatements.inline` and `BodyPlanner.inlinedSide`: the
planner's own duplication (G1: one road). What stopped one road in spike B: the host judge folds a program's literals
BEFORE the step runs (`BodyDriver.planHostSide`); spike B's variant (b) moved the step inside the side's inlining and
then `toSQLString(..)->replace(a, b)` became literals joined in Java where the database computed the replace on the
base, 13 corpus tests a lane sent one statement fewer, and one pinned test went red.

THE QUESTION. Can an assert's side and a helper's root be prepared by the SAME preparation a statement is (one
inliner set-up, one place the step is applied), so that the step after inlining has ONE road in, with no answer
moving? And where an answer or a statement count must move, exactly which, why, and is the new one right?

STAGES. Report after stage 1; do not redesign around a failure.
1. THE MAP, no product code: the two set-ups side by side. Every difference between `ProductStatements.inline` and
   `BodyPlanner.inlinedSide` (what each inlines, unrolls, folds, binds, refuses, and in what order), and for each
   difference whether it is (a) accidental (the same thing written twice), (b) needed by what a side IS (say why a
   statement must not get it, or the reverse), or (c) the order problem above (the fold before the step). Count the
   callers of each road. This map is the heart of the answer.
2. THE MERGE, as far as the map allows: one set-up, the side's road going through the statement road's preparation
   (or the reverse, if the map says so: say which and why). Keep the fold AFTER the step where the base computes in
   the database; never make Java compute a value the database computed on the base (tenet 1 of the six).
3. MEASURE: both corpus lanes against the baseline (the tests, the messages, the host judge's ledger, the per-test
   statement origins and counts); the five guard targets; the focused round; PCT channel A on DuckDB and channel B on
   DuckDB (`//pct:pct_channel_b`). The first guard's numbers and the ways into the step.

RULES OF THIS SPIKE, beyond the common part's.
- No new hook, flag, or "what am I"; no function-typed parameter added to carry a difference between the roads.
- The product's own roads (lite's query door, where the step refuses) must not change an answer: say which tests show
  that.
- If the merge needs the test runner to call the planner differently, the test runner's reach into the planner may
  only shrink (`CoreContractLedgerTest`): report the count, pin nothing.
- When you claim a path is taken, show the condition that takes it.

PASS: one set-up and one road to the step; the corpus and PCT identical to the base of this spike (or a statement
count that only goes DOWN, each case listed and shown to compute in the database what the base computed there).
PARTIAL: fewer roads or fewer differences, with what stops the rest named in the code. FAIL: the two set-ups differ
for a reason of kind (b) that cannot be stated as data; say which.

ALSO ANSWER, in two lines each: how large the real build would be (files, the risky part); whether findings P2 and
P4 of build B's audit and spike A3's seed problem disappear with one road, and why.
