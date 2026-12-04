# Spike F: ONE road to the step after inlining -- the result (2026-12-04)

Branch `claude/spike-f-one-road-f4703r`, made from `claude/build-b-one-step-f4703r` at `8b28d15` (build B's head as
found). Throwaway code; the product is the answer. The map (stage 1) is `MAP.md` beside this page.

## What was built (stage 2)

**One preparation, one way into the point.** `planner.BodyPlanner.inlined(statements, mark, testBody, frameAnswered,
frames, framesLets, specs, env)` is the planner's ONE inliner set-up and the ONE caller of
`StepAfterInlining.afterInlining`. It builds the inliner (`UserCallInliner.ofTestBody`), inlines, inlines once more
where the frames ask (`ResultEnvelopeSplice.Frames.inlineAgain`), reads a test program's last `execute(...)` as its
frame's rows where asked, puts the lets the inlined body still READS in the environment, hands the body to the step,
and returns `Inlined(written, body, lets)`: the body as the inliner left it, and as the step handed it back.

- A statement: `ProductStatements.prepared` calls it with the program's recorder (`ProgramFrames.Recorder`) as its
  frames. `ProductStatements.inline`, its `Inlined` record and `frameAnswered` are deleted.
- An assert's side and a helper's root: `BodyPlanner.side(value, letPrefix, specs, env, frames)` calls it with no
  mark, as a test body's code, with the judges' frames. `BodyPlanner.inlinedSide`, `stagedSide` and `stagedRoot` are
  deleted; `BodyPlanner.resolvedSide(Inlined, ...)` resolves a side's stepped body (what `stagedSide` did after the
  step). `sideBody` is `resolvedSide(side(...))` and package-private (only `bare` calls it).
- The host judge's fold (`BodyDriver.planHostSide`) reads `Inlined.written`, the form BEFORE the step; the step has
  already run, once, at the one point. The helper root reads `Inlined.body`.

**The frame sources made one type.** The two roads already read frames through one interface,
`compiler.spec.ResultEnvelopeSplice.Frames` (the program's recorder; the judges' frames in `BodyDriver.spliceHook`),
but the side carried its frames as a bare `BiFunction` hook. The test runner's carrier `AssertVerdicts.SpliceHook`
now extends `Frames` (same name, so every guard row that names it still reads), `BodyDriver.spliceHook` returns the
frames themselves, and the three places that hand the hook to a compiler inliner wrap it with
`ResultEnvelopeSplice.hook(..)` (`AssertVerdicts` x3, `EngineTextPlanning.splice`). The program road's second
inlining (B10: a frame pasted more than once read as its CTE) is `Frames.inlineAgain`, a default member answering no;
the recorder answers it in place (`Recorder.again`, which made a second recorder, is gone).

**The lets: one rule.** A side used to keep EVERY let its inliner consumed in the body's shared environment; a
statement keeps the ones it still reads. The spike measured both: (7b) the side keeping every let after the point,
then (7a) the side taking the statement's rule. Both are identical to the base on both corpus lanes; the head is 7a.

No new hook type, flag or "what am I": the frame sources were already two implementations of one interface (by road,
not by who is asking), and the merge adds one default member to it.

## The measurement (stage 3)

Base: my own run of `8b28d15` (both corpus lanes), and the shared baseline branch (`claude/spike-baseline-f4703r`).

**Corpus, both lanes: IDENTICAL to the base**, at three commits: `6abad93` (the merge, the side keeping every let:
7b), `57724e3` (7a, the side taking the statement's let rule) and `ca6626d` (the head: 7a, and the recorder's CTE set
a final field).

| Lane | pass / fail / skipped | rosters (fail, skipped, unordered) | failure messages | host judge's ledger | statement-origin census | SQL census |
|---|---|---|---|---|---|---|
| DuckDB | 2,277 / 279 / 7, as the base | 0 lines differ | 0 differ | 0 lines differ | identical (every origin's tests and statements, and its top list) | round trips 15,452 and SQL characters 30,407,950, as the base (only the detach timing differs) |
| H2 | 2,148 / 414 / 7, as the base | 0 | 0 | 0 | identical | identical |

Against the shared baseline the one difference a lane is build B's (`testAdjustDateTranslationInMappingAndQuery`, "SQL
dialect for database type 'DB2' is not implemented yet"). `//spec:update_rcorpus_duckdb_0_test` and `_2_test` are red
on the base as here (the committed rosters are stale on the base: build B's audit). No statement count moves.

**The paths are taken** (temporary prints in the build tree only, at `37c7f31`, the DuckDB lane, reverted after the run,
never committed): the one preparation ran 146,562 times (the statement road 129,831, the side road 16,841, 81 of them
helper roots); the recorder's second inlining (`inlineAgain` true) 30 times; the step answered something on 174
preparations (16 statements, 158 sides). Of the host judge's sides, 7,700 folded from the pre-step form, and on NONE of
them had the step answered anything (`fold=true answered=true`: 0); 157 sides the step answered were not folded, so the
database computed their value as on the base. Where the prints stood: `BodyPlanner.inlined` (after the step, and in
the second-inlining branch), `BodyPlanner.side`, `ProductStatements.prepared`, `BodyDriver.planHostSide` (after the
fold) and `BodyDriver.helperAssertRoot`.

**The focused round** (42 targets, at `ffcd825`): 39 green; red `//core:guardrails` (the code-shape guard: my mutable
`ProgramFrames.asCte`, fixed in code at `ca6626d`, where the target is green), `//core:census` and
`//compatibility/test-runner:guardrails` (the rows below). The core's own tests (`core_tests_planner`, `_server`,
`_exec`, `_compiler`, `_lowering`, `_protocol`, `_sql`, `_testing`) are green: the product's query door, which goes
through `ProductStatements.prepared` and now the one preparation with the same inputs, answers as before.

**PCT** (at `ffcd825`): channel A on DuckDB (`//pct:pct_duckdb`, 5 suites and the discipline test) green; channel B
(`//pct:pct_channel_b`) 13 of 14, the red `pct_channel_b_lite_essential`, "Essential judge characters grew: 667997 >
667950": the base's own size pin with the same number (the drift `spike-baseline/pct-ratchet-drift.md` traced to
`0784e1c`), not this spike's.

**The guards at the head `ca6626d`** (none re-pinned):

| Guard | Reading | What it is |
|---|---|---|
| `OneSeamLedgerTest` | hooks 31 (unchanged); call sites 287 -> 285; `AfterInlining` 4 -> 2: `StepAfterInlining#afterInlining` (the hook's one call) and `BodyPlanner#inlined` (its one wrapper) | a shrink |
| `CoreContractLedgerTest` | count 9 = 1,367 (unchanged: out `BodyPlanner#inlinedSide`, `#sideBody(.., BiFunction)`, `#stagedRoot`, `#stagedSide`; in `#side`, `#resolvedSide`, `BodyPlanner$Inlined#written`, `#body`); count 5's doors 241 -> 240 (the four out, three in: `side`, `resolvedSide`, `written`) | a shrink (the lists diffed against the base's own run of the guard, which passes there) |
| `SystemJavaEvalLedgerTest` | `AssertVerdicts` 1,269 -> 1,265, `BodyDriver` 519 -> 518 | shrinks |
| `OneEqualityLedgerTest` | 12,070 -> 12,066 | a shrink |
| `JavaEvalLedgerTest` | `BodyPlanner` 291 -> 329 | a MOVE: the statement's set-up came in from `ProductStatements` (no pin; +17 -68 lines there), and the side's three methods became `inlined`, `side`, `resolvedSide` and `Inlined` |

By the amended goal's measure: calls into the point's place from outside it, 3 -> 1 (`BodyPlanner#inlined`). Into the
one preparation: `ProductStatements#prepared` (a statement, its own environment) and `BodyPlanner#side` (an assert's
side and a helper's root, the body's environment).

## The answer

**PASS.** One inliner set-up (`BodyPlanner.inlined`) and one way into the point (it is the only caller of
`StepAfterInlining.afterInlining`), every statement, assert side and helper root prepared through it; both corpus
lanes identical to the base (verdicts, messages, rosters, the host judge's ledger, the statement-origin and SQL
censuses), PCT on DuckDB identical (channel A green, channel B's one red the base's own pin), the focused round green
but for the guards' rows above.

What made it possible, from the map: no difference between the two set-ups was of kind (b) that could not be stated as
data. The order problem (c) is answered by handing back the pre-step form: the host judge's fold reads `written`, and a
side it folds can hold nothing the step answers (measured: 7,700 folds, the step had answered on none). The frame
sources were already one interface. The let rule was a difference of kind (a), and the statement's rule serves a side
with no answer moving on either corpus lane.

What is NOT merged (noted in the map, row 8): the ENVIRONMENT each road hands the preparation. A statement's is fresh
(the query's options, `refuseAnothersEdition`, the features with the statements' own `withFeatureFlags`); a side's is
the body's (the options' features alone, so a side that writes `withFeatureFlags` is resolved without them). That is an
input, not the set-up; a latent difference for the next step. And after the point each road keeps its own
continuation (a statement: resolve, `executesOn`, the guards, `BodyPlanner.prepare`; a side: `resolvedSide`, then
`SidePlanner.staged`; a root: nothing).

## For the real build

- Size: 12 code files, +197 -177 (core 5: `BodyPlanner`, `ProductStatements`, `ProgramFrames`,
  `ResultEnvelopeSplice`, `StepAfterInlining`'s javadoc; the test runner 7), plus the guards' rows (the `BodyPlanner`
  pin as a move, the shrinks pinned down) and tests: a unit test that a `replace` over a plan text stays the
  database's on the side road (the fold reads the pre-step form), one for `Frames.inlineAgain`, one for the side's
  let rule.
- The risky part: the side's let rule (a side no longer leaves its unread lets in the body's environment, where the
  judges' frame chains read lets through `ExecuteChainAssembly`): identical on both corpus lanes, the focused round
  and PCT on DuckDB, but NOT run on PCT H2/Postgres, channel B on H2, the database lanes or the cloud lanes. The
  recorder's second inlining made in place (30 times on DuckDB) is the other.
- Build B's audit: **P4 goes** as a difference between roads: every road prepares through one inliner set-up that
  dissolves each let into its readers before the point, so a let-bound lambda handed to `executionPlan` is substituted
  alike wherever it stands, and a test on any road covers all of them. **P2 stays**: it is about what reaches the point
  (a handle only inside an `assertError`'s lambda that no road prepares), not by which road; one road changes nothing
  there. **Spike A's A3 does not go by itself**: the seeds are still planned from the raw statement
  (`TestKinds.seed` -> `LoadPlanner.statementSeeds`) before any preparation; but one road gives A3's designed one-point
  form a place: the answered body now exists in one method (`Inlined.body`), and the seeds can be planned from it there.
- Not checked: PCT beyond DuckDB, the database and cloud lanes, Postgres; the per-test statement-origin file
  (`corpus2-statement-origins.tsv` is written to the host pass's undeclared outputs, which the action does not keep):
  the per-origin census lines, with their top lists, were compared instead.
