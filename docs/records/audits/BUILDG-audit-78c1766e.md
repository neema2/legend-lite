# Audit of build G2 (head 78c1766e53, base b5f4db7f8a)

Read only: `git diff b5f4db7f8a 78c1766e53` (12 files), traced at both commits. No Bazel run.

Numbers as the guard pins them: calls from outside a hook's place 117 -> 80 (3 deleted, 34 reclassified); raw 284 -> 281;
method level 261 -> 258; flags 3 -> 3; hook types 20 -> 20. The arithmetic matches the per-hook rows: server hooks ruled
6 -> 0 (3 deleted, 3 at SERVER); ResultSink ruled 42 -> 11 (31 reclassified).

## Blockers

### B1 (checks 2 and 6). WRITER_CHOICES is lowered by a wrapper: legend-engine's door still chooses its writer in 4 routes, plus 2 places the guard cannot see. CONFIRMED
- `core/src/main/java/com/legend/edge/EngineAnswers.java:37-45`: `EngineAnswers.run` chooses nothing. It takes the
  receiver as a parameter (`presented`) and wraps it: `runner.run(query, runtime, new Output.Rows(presented))`. Its
  javadoc heading, "LEGEND-ENGINE'S DOOR'S ONE CHOICE OF WRITER", is false.
- The 4 choices are still made where they were:
  - `PureV1Routes.java:340`: the lifted print's sink, made by PrintedRelations;
  - `PureV1Routes.java:353`: `EngineAnswers.engine(...)`;
  - `PureV1Routes.java:413`: `EngineAnswers.arrow(...)`;
  - `TestDataRoutes.java:544`: `new OneText(out)`.
  What moved is the `new Output.Rows(...)` wrapping, which is not a decision (Rows is the only variant the edge uses).
- AGENTS.md: "A call site is each place in main code that calls a hook, directly or through a wrapper". It also says "a
  hook 'in one class' called from many places is not consolidated". By that definition the door's call sites are still
  4, and the guard's own doctrine says "A NUMBER LOWERED BY WRAPPING IS NOT CONSOLIDATION".
- `OneSeamScoreboardTest.java:2270-2296` (`writerChoices`, `theDoorsChooseTheirWriterOnceEach`) counts only
  `new Output.*` calls per class. It claims to find "where a door says what its answer is written by", and it does not:
  - legend-engine's host halves choose writers with no Output at all, so the measure never sees them:
    `HostAnswers.java:85-86` (`legendPureCells(new ArrowWriter(...))`) and `HostAnswers.java:433-434` (`PureV1Writer.value`
    or `relation`, chosen by shape).
- Scenario: a fifth legend-engine route calls `EngineAnswers.run(runner, q, rt, new AnotherWriter(out))`. It adds a
  fifth choice of writer to the door, and WRITER_CHOICES stays green at 1.
- Effect on the numbers: the 117 -> 80 headline does not rest on this. The claim "ruling 1's code half: the door chooses
  once" does, and the record, the guard's javadoc and EngineAnswers' javadoc all state it.
- Fix (either way the headline is unchanged):
  - either count the callers of a method that makes an Output from its parameter, pin legend-engine's door at its true
    number, and say that HostAnswers is not measured;
  - or revert `EngineAnswers.run` and pin PureV1Routes 3 and TestDataRoutes 1.
  Then reword the three texts and the record to say that ruling 1's code half is not done, and take back to the user
  what "one choice per door" means for a door with several answer kinds.

### B2 (check 7). The AGENTS.md SERVER row misdescribes the code. CONFIRMED (a wording fix, no code)
- `AGENTS.md:218` names one hook (`LegendHttpServer.Mount`) and one call site ("the server's start, once
  (`LegendHttpServer`'s constructor, entered from `EdgeServer#main` / `#loopback`)"). The guard places three hook types
  at SERVER, each with its own call site:
  - `MountProvider.engines()` is called in `LegendHttpServer#configured` (`LegendHttpServer.java:594`), reached from
    `LegendHttpServer#main`, not from the constructor;
  - `Routes.answer` is called per request in `ModuleHandler#handle` (`LegendHttpServer.java:337`), not at start;
  - only `Mount.routes` is in the constructor (`:125`).
- The row names the wrong entries. The shipped artifact `//core:server` has main class `com.legend.server.LegendHttpServer`
  (`core/BUILD.bazel:544`, K2 "Product root, edge opt-in"), and the row omits it. `EdgeServer#main` is the main class
  only of two testonly planted bite artifacts (`core/BUILD.bazel:2963`, `:2974`).
- The rest of AGENTS.md now contradicts the five-row table:
  - `AGENTS.md:225` still says "The table is back to four places";
  - `AGENTS.md:260` says the same;
  - `AGENTS.md:270` says "four since build 3's commit Z".
- Scenario: a session reads the table and concludes that MountProvider and Routes are outside the seam, or that the
  shipped server starts at EdgeServer. That is the misunderstanding the table exists to prevent.
- Fix: name the three hook types and their three call sites, all in `LegendHttpServer`. Name the entries as
  `LegendHttpServer#main` (shipped) and `EdgeServer#loopback` / `#main`. Update the "four places" sentences.

## Checked, no blocker
1. The 31 ResultSink reclassifications, read one by one. None chooses anything by door, format or edition. CONFIRMED.
   - `Output#told`, `Batcher` x4, `ProgramRunner$Through` x4, `TestRunner$Moved#batch` and `#end`,
     `PlanRunner$Streamed` x4 and `HostRows#stream` x3 forward columns, batches and the end.
   - `ProductRun#run` and `TestRunner#run:104` call `writerFor` on the caller's Output. TestRunner gates this on plan
     data (`answers() && sendsTheAnswer()`).
   - `Execution` x8 and `TestExecution` x3 forward the caller's Output.
   - The walk residue (`SideShapes$Cardinality`, `Moved#columns`, `SideShapes#host`) stays counted in `RULED_LAYERS`.
   - A new ResultSink call still fails the exact raw and method pins (42/42).
   - The 3 server sites are at `LegendHttpServer`, by ruling 6. CONFIRMED.
2. The 3 deletions are real.
   - `Routes.prefix()` is gone from the interface; the prefix is the mount's map key, as data.
   - MountProvider's `engine()` and `mount()` (3 calls) are now one `engines()` call; the decision is unchanged and
     inside SERVER.
   - `EngineAnswers#run` is not a switch; see B1. CONFIRMED.
3. No uncounted new hook, flag or call site.
   - `EngineAnswers.run` is edge code calling the edge's runner, which was never counted before or after.
   - `engines()` answers a Map, not a flag.
   - The lambdas for Routes and Mount are found by M1 (hook types are 20 at both commits).
   - The named objects `USER` and `LITE` are unchanged. CONFIRMED.
4. No moved answer.
   - Prefixes are identical: `/api/pure/v1/`, `/api/pure/v1/query`, `/api/server/v1/currentUser`, and lite's own.
   - pure/v1's non-POST answer is still 405 with the same body.
   - USER's refusal text is byte-identical (the prefix was the same literal).
   - The store's and current user's answers are unchanged.
   - The `Map.of` order does not matter: the JDK HttpServer matches the longest prefix.
   - `configured`'s refusal text is the same with the one provider.
   - The 4 runs are identical, and PlannerSurfaceTest's TreeSet gives the same route order. CONFIRMED.
5. No fallback or default.
   - `EngineAnswers.run` takes the receiver explicitly.
   - `configured` still refuses an unknown engine by name; `LITE` for no `--engine` is the K2 ruling, not new.
   CONFIRMED.
6. WRITER_CHOICES bites on a new class row or a second `new Output.*` in a pinned class (exact countMoves). It does not
   measure what it claims; see B1.
7. See B2.

## Follow-ups (do not hold the landing)
- The round ran on 2a0f5c28, not on the head. The head adds merges 33d72e4f and b5f4db7f8a: OutsideAStoreQuery,
  ExactTypes and tests, disjoint from this build, and train 1's tail kept 117. Rerun
  `//compatibility/test-runner:guardrails` and `//core:guardrails` at the head, because the pins are exact. PLAUSIBLE
  risk: low.
- WRITER_CHOICES has no planted bite test, unlike the other measures. It reads `getConstructorCallsFromSelf` only, so an
  `Output.Rows::new` constructor reference would escape it. PLAUSIBLE.
- `RULED_LAYERS`' stale-row message ("name the build that deleted it") would also fire on a rename of a still-counted
  site. The unchanged raw and method pins would show it, but judging it is left to the reviewer.
- Ruling 1 (ResultSink is a ruled LAYER with 11 counted residue sites) is recorded only in the guard. Consider a line
  beside the new AGENTS.md note.
- SERVER is a POINT with 2 ways in (target 1). `EdgeServer#main` serves only two testonly plants; re-rooting them would
  allow deleting it, which gives 1.
- `configured`'s "this server carries ..." list follows `Map.of` order, which is nondeterministic if a provider ever
  mounts more than one engine.
- BUILD.md's "Not done here: AGENTS.md ... no SERVER row" is stale since c4831cd3b2.

VERDICT: land after fixing 2 blockers
