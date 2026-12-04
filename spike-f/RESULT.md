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

[filled in below as the runs land]
