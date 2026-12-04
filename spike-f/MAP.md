# Spike F, stage 1: the map of the planner's two inliner set-ups (2026-12-04)

Base: `claude/build-b-one-step-f4703r` at `8b28d15`. Read from the code; nothing built for this page.

## The three ways into the point today

`StepAfterInlining.afterInlining` (the one call of `AfterInlining.statement`) is called by three planner methods:

| Way in | Its inliner set-up | Its callers |
|---|---|---|
| `ProductStatements.prepared:177` (a statement) | `ProductStatements.inline` (private) | the `prepare` overloads: `PlanMaker` 6 (`:125`, `:201`, `:491` the plan-handle let pre-pass, `:605`, `:641`, `:685`), `TestKinds` 4 (`:401` a frame's eager run, `:412` a frame's CTE, `:474` an effect, `:498` a text form's bound effect), `ProductStatements.lowerTestDataSeed` 1: 11 |
| `BodyPlanner.stagedSide:221` (an assert's side) | `BodyPlanner.inlinedSide` (public) | `BodyPlanner.sideBody` (from `BodyDriver.planBare` <- `planValue` <- `DatabaseJudge:91,92,492`; and `BodyPlanner.bare` <- `FramePlanner.bareLowering`, `BodyPlanner.viewFetch`), `BodyDriver.planHostSide:753` (<- `JudgePlans:189`, `:257`, `DatabaseJudge:408`) |
| `BodyPlanner.stagedRoot:231` (a helper's assert root) | `BodyPlanner.inlinedSide` | `BodyDriver.helperAssertRoot:301` (<- `AssertVerdicts:73`, `:121`, `:775`) |

`inlinedSide` itself is called three times: by `sideBody`, `stagedRoot` and the test runner's `planHostSide`.

## The two set-ups, difference by difference

Both build the SAME inliner (`UserCallInliner.ofTestBody(specs, hook, testBody)`) and call its `inlineBody`, which
dissolves every `let` into its readers and unrolls with the same literal arms in both. What differs is what they hand it
and what they do around it.

| # | What | Statement road (`ProductStatements.inline` + `prepared`) | Side road (`inlinedSide` + `stagedSide`/`stagedRoot`) | Kind |
|---|---|---|---|---|
| 1 | The frame source the inliner's splice hook reads | `ResultEnvelopeSplice.hook(recorder)`, the PROGRAM's frames (`ProgramFrames.Recorder implements ResultEnvelopeSplice.Frames`) | the caller's `BiFunction`, made by `BodyDriver.spliceHook` as `ResultEnvelopeSplice.hook(<the judges' Frames>)` over the test runner's `ExecFrame`s, or null | (a): one interface (`ResultEnvelopeSplice.Frames`) under both; only the type the side carries it in (a bare `BiFunction`, through about 14 test-runner files) differs |
| 2 | A frame read more than once | two passes: `Recorder.again(body)` counts the pastes of each frame's chain in the first inlining, and a second inlining reads those frames as their CTE (B10's per-statement rule) | one pass: the judges' `Frames.frame` reads a planned frame by reference at once when a verdict batch is open | (a): one rule written twice, once in each frame world; statable as data if "inline again?" is a member of the frame source (no second pass by default) |
| 3 | The test-body stamp (`testBody`) | `!frame && frames.ofATestBody()` | always `true` | data, already a parameter: a side is always the test's own code |
| 4 | `stampStoreFree` | `true` | `false` (`inlineBody(single)`) | (a), and no effect: an inliner made for a test body returns before reading it (`UserCallInliner.stampedIfStoreFree`, `if (testBody)`) |
| 5 | The statement's mark (its objects' sites) | the statement's index, or null for a whole query | null | data: a side is no statement of the program |
| 6 | `frameAnswered` (a test program's last `execute(...)` read as its frame's rows) | where the caller asks | never | (b), but data already: only a program's answer is a frame's rows |
| 7 | The consumed lets put into the environment | only those the inlined body still READS free (`FreeVars.ofBodyReadingTrees`), plus the program frames' consumed lets read free, into the statement's own fresh environment | ALL of them (`putAll`), into the body's shared environment, where they accumulate from side to side | (a): the statement road's rule was corrected (a let dissolved everywhere, bound in the resolver, renames a lambda parameter of its name); the side road kept the old one. One rule can move an answer: to be measured |
| 8 | The environment the step and the resolver see | a fresh one: the query's options, the step from the program's frames, `refuseAnothersEdition`, the features WITH the statements' own `withFeatureFlags`, the frame's runtime renames | the body's: the options and step from `PlanningOptions`, the options' features only (a side's own `withFeatureFlags` are not added before its resolution), the body's renames and frame | (a), and outside the set-up: the environment is an input of the preparation. Noted, not merged (a latent difference for a side that writes `withFeatureFlags`) |
| 9 | A fold before the step | none | the host judge's alone (`BodyDriver.planHostSide`): `Literals.joined`/`tokens` over the inlined form; a constant there is answered and the side never reaches the step or the resolver | (c), the order problem |
| 10 | After the step | resolve (`stampedCode`), `executesOn`, `CrossStoreGuard.check` and `oneSession`, the frames' renames, `BodyPlanner.prepare` | `stagedSide`: resolve (`sideStamp`, which IS `stampedCode`), `CrossStoreGuard.check`, then `SidePlanner.staged` (route, prepare, lower); `stagedRoot`: nothing | after the point: each road's own continuation, not part of the set-up |

Not different: the inliner class and its unroll; the step's `letPrefix` (the inlined body, one statement, on both
roads); the refusals at the point (the step's own). A quantified assert's SOURCE is reduced by a third set-up
(`UserCallInliner.forVerdictSource`, `AssertVerdicts:1222`) that never reaches the step; out of scope.

## The order problem (9), precisely

`planHostSide` inlines, then folds the inlined form, then hands it to the step. The fold accepts only `TypedCString`,
`TypedCInteger`, a collection of them, a let-bound variable, `+`, `joinStrings` and `replace` (`Literals.fold`): no call
the step answers (a plan text, a DDL text, a plan handle, a seed's setup SQL) can stand in a side the fold answers, so
the step on such a side is the identity, and the product's refusing step refuses nothing there. So the fold can read
the PRE-step form, handed back as data beside the stepped one, with the step applied once at the one point: Java folds
exactly what it folded on the base, and `toSQLString(..)->replace(a, b)` stays the database's (the step answers the
text, the fold never sees the answered form). Spike B's variant (b) broke because the fold read the answered form.

## What the map says

No difference of kind (b) that cannot be stated as data: (3), (5), (6) are data already; (4) has no effect; (9) is
solved by handing the pre-step form back; (7) needs one rule (the statement road's), to be measured; (1) and (2) need
the side to hand the planner its frames as the `ResultEnvelopeSplice.Frames` they already are, with "inline again?" a
member of that interface (the judges' frames answer no). That last is the real cost: a retype of the side's hook from
a bare `BiFunction` to `Frames` across the test runner's assert planners (about 14 files), no behaviour in it.

The merge to try (stage 2): ONE planner method, the set-up and the point together, called by all three roads --
statements in, `(written: the inlined form before the step, body: the form the step returned)` out; the frame source a
`ResultEnvelopeSplice.Frames` (nullable), the mark, the test-body stamp and `frameAnswered` as data; the lets by the
statement road's rule. `StepAfterInlining.afterInlining` then has one caller.
