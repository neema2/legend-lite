# Build 7: the last calls (the one-edition program, 2026-12-04)

*Branch `claude/build-last-calls-f4703r`, from the guard's branch (`claude/build-guard-f4703r`), the fixed guard merged
in. Three parts were planned (`PROGRESS.md`, "Build 7, the last calls"): (b) the print's hearing asked through the run's
record, (a) the WebAssembly edge handing lite's own paths to the product's tab boundary, (c) the referee's ledger handed
its data at run. (c) is not built: a known remainder for the user (`build-5.md`, its section on the referee's ledger).*

## (b) The print's hearing asked through `BodyRun` (`a8bf803`): NO CALL FEWER

**What changed.** `testexec.BodyRun` answers the print (`printed(side, operand)`) as it answers the word
(`caughtMessage`) and the judgment (`judged`); its getter `hearing()` is deleted, and `TestRunner$Moved#printed` asks
`BodyRun.printed` where it asked the hearing itself.

**What it is, said plainly.** No call fewer: the run still asks the harness's hearing for a print, from the same place
(`TestRunner$Moved#printed`), once per printed side; the call now goes through `BodyRun`. What it gives is that the
hearing is reachable from ONE class: every call of `EdgeHearing` is written in `BodyRun`. Whether that is a place is
the user's to rule: `BodyRun` is the hook's PROPOSED place (HARNESS), not a ruled one.

**The three headlines, before and after (b)** (the fixed guard, on the guard's branch at `d956d80` and on this branch
with (b), `e2c5525`):

| | Before (b) | After (b) | What it means |
|---|---|---|---|
| (i) raw, no places | 639 (the hearing 7) | 638 (the hearing 6) | NOT progress: the chain's bound. Before, `TestRunner$Moved#printed` was itself the caller, so its class's own code and the two calls that reach it by dispatch (`TestRun$Handler` -> `TestRun$Judges.sides`) counted; after, it calls `BodyRun.printed`, which answers a `PrintedAnswer` (no hook, flag or part of one), so the chain stops there. The literal fixed point reads one MORE (6,293 -> 6,294) |
| (ii) method level, no places | 398 (the hearing 7) | 397 (the hearing 6) | the same as raw: the edge implements all three of the hearing's methods |
| (iii) under the proposal (not ruled) | 60 counted (the hearing 3) | 57 counted (the hearing 0) | lowered ONLY under an unruled label (the hearing's place `BodyRun`): the guard refuses it, "a label's drop, not the code's" |
| ways into the HARNESS point | 9 | 10 | one more way in: `TestRunner$Moved#printed` -> `BodyRun.printed`; refused, "up only on the user's word" |

**The pins are left at their values before (b), pending the user's word.** On this branch the guard reads red on
exactly (b)'s lines, as it should:

```
DOWN 3 -> 0 counted under the proposal (refused: the raw count fell 1: a label's drop, not the code's; the user's word): com.legend.testexec.EdgeHearing
DOWN 7 -> 6 raw (pin it down in this change, ...): com.legend.testexec.EdgeHearing        [not pinned: the chain's bound, above]
DOWN 7 -> 6 method level (pin it down in this change, ...): com.legend.testexec.EdgeHearing [not pinned, the same]
THE PROPOSAL'S COUNTED TOTAL 60 -> 57 (refused: ... a label's drop, not the code's; the user's word)
UP 9 -> 10 (refused: a pin moves up only on the user's word): HARNESS
```

The raw and method-level drops say "pin it down" because the guard cannot tell a drop the chain's bound makes from one
the code makes; they are not pinned here, because the literal fixed point says which it is (it rose). The guard's
javadoc names this limit since this merge.

**Hidden switches added: none** (the seven measures before and after): no hook type, flag, named object, function door,
flag door or edge-only check is added or moved; the only moves are the hearing's counts and the harness's ways in,
above.

**Re-read with the guard's second audit in (its fixes 1 to 7, `a8ec5f0`; this branch at the merge that follows it).**
The method level now counts template calls, so every number moved by the measure alone; (b)'s own moves, against pins
that leave it out:

| | Pinned (with (a), without (b)) | Measured (with (a) and (b)) | The guard's answer |
|---|---|---|---|
| (iv) the ruled seams alone | 416 | 415 (the hearing 7 -> 6) | pin it down -- but see the chain end |
| (i) raw / (ii) method level | 812 / 573 | 811 / 572 | the same |
| (iii) counted under the proposal | 134 | 131 (the hearing 3 -> 0) | read as a real consolidation (the raw drop 1, one call more at the place, one way in more: fix 4) |
| the hearing at its place / its ways in | 2 / 2 | 3 / 3 | pin it, with a dated note |
| ways into the HARNESS point | 9 | 10 | REFUSED, up only on the user's word |
| the chain ends | `TestRunner$Moved#sides` | `BodyRun#printed` | REFUSED: a new chain end (fix 5) -- the end-pinning catches exactly the wrapping that lowers raw by one |

So (b) still waits on the user, held by three refusals now: a way into the harness more, a new chain end, and the
edition-reads ledger's new key (below).

**Found running the system guards after (b): a second guard refuses it too.** `SystemEditionReadsLedgerTest` ("a new
read of the edition after the type-checker ... this ledger grows only on the user's word") reads a NEW key,
`testexec.BodyRun -> testexec.EdgeHearing.printed` 0 -> 1, beside the key it replaces,
`testexec.TestRunner -> testexec.EdgeHearing.printed` (1 -> 0): the same one read, moved from `TestRunner` to `BodyRun`.
Left standing, pending the user's word, as the scoreboard's lines are.

## (a) Lite's own paths and the held models handed to the product's tab boundary (`planner.Boundary`)

**Why the two types were hooks.** `server.LiteV1Api.Models` and `server.LiteV1Planning.Runner` were hook types for ONE
reason, found by reading: the WebAssembly edge (`com.legend.edge.wasm.EdgeBoundary#pureV1`) re-served lite's own
`/api/lite/v1/*` paths with its own copy of the tab's held models (an anonymous `Models` delegating to
`planner.Boundary.withModelText`) and its own refusing runner (a lambda), and handed that copy to legend-engine's routes
too.

**What changed.**
- `planner.Boundary` (the product's tab boundary) gains `liteV1(path, body)` -- `LiteV1Api.route` with the refusing
  runner, its words moved verbatim, on the boundary's own held models -- and `heldModels()`, its held models as a route
  reads a model's text. `withModelText`, which only the edge's copy called, is deleted.
- `EdgeBoundary#pureV1` answers legend-engine's paths with `PureV1Routes.route(..., Boundary.heldModels())` and lite's
  own with `Boundary.liteV1(path, body)`; its copy of the models and its refusing runner are deleted. No edge class
  implements either type any more.
- The moved route plans as the server's route does (`TypedQuery::projectPlan`), as the edge's did; the tab's own
  exports plan with `TypedQuery::executionPlan`. That difference is older than this change and unchanged by it.

**The refusal keeps its words, pinned before and after.** `wasm/engine_routes.mjs` asks the engine module lite's
`query/run` (one request added, `f443ed1`); its answer -- `500`, kind `internal`, "IllegalArgumentException: this engine
runs no query itself: the host runs the plan (query/plan) with its own runner" -- was captured from the module BEFORE
the move and pinned in `wasm/engine-routes.json` with a dated note (`dd3f0d6`; every other pin captured again then,
identical); `//wasm:engine_routes_test` passes with all 36 pins after the move.

**Members only the edge calls (asked: no READ_API row silently).** `planner.Boundary.liteV1(String, String)` and
`planner.Boundary.heldModels()` are public members only `EdgeBoundary` calls; the tab's own exports (`TabExports`) use
neither (they reach lite's operations through `Boundary.modelCheck`, `queryParse` and the rest, over the one road
`LiteV1Api.operate`). `EdgeOnlyMembersTest` counts members of `com.legend.*` classes alone, so it does not see
`planner.*` (the deleted `withModelText` stood the same way): no row is needed and none is added. Whether the edge-only
census should read the authored doors' `planner` package is the user's to rule.

**Guard files changed with it, each by its own rule.**
- `PlannerSurfaceTest`: the boundary's doors list `heldModels` and `liteV1` where it listed `withModelText`; `liteV1`'s
  body, lite's own routes' bodies dispatched by path, is named in `CLOSED_ROUTE_FILES` (each route CLOSED by its row of
  `LITE_ROUTES`), since a path-routed body must be named open or closed.
- `OneSeamLedgerTest` (the first guard): its two rows unpinned ("gone (unpin it)", its own shrink rule): hooks 28 -> 26.
  Its only edit; it is not retired.
- `OneSeamScoreboardTest`: re-pinned for (a)'s deletions alone, each with a dated note; (b)'s lines left at their values
  before (b), refused. Two labels left with their types ("gone with its hook type", a rule the guard gained
  for this: a deleted type's label leaves with it; a label that moves while its type stays is still refused).

**The seven measures before and after (a)** (pins, the guard's branch at `d956d80` against this branch; re-read with the
second audit's guard: the ruled seams 425 -> 416, raw 821 -> 812, method level 582 -> 573, counted 136 -> 134, the same
two hook types, DOOR_INPUT 5 -> 2, and three chain ends gone with them -- `LiteV1Api#operate`, `#route`,
`LiteV1Planning#queryRun`):

| Measure | Before | After (a) |
|---|---|---|
| M1 hook types | 30 | 28 (`LiteV1Api$Models`, `LiteV1Planning$Runner` gone) |
| M2 raw / method level / counted / at a layer | 639 / 398 / 60 / 533 | 630 / 389 / 58 / 533 |
| M3 ways into DOOR_INPUT | 5 | 2 (the lite route's three ways in left with its hook types; the server's two remain) |
| M4 flags (raw / method level) | 24 / 5 | 24 / 5 |
| named objects | 9 (29 reads) | 8 (28: `LiteV1Api$Models.COMPILED` is no hook's object now) |
| M5 function doors | 13 (17 rows) | 12 (16: `planner.Boundary.withModelText` deleted) |
| M6 flag doors | 64 rows, FLAG 8 | 64 rows, FLAG 8 |
| M7 edge-only checks and class tests | 27 | 27 |

**Hidden switches added: none.** Every move is down; no hook type, flag, named object, function door, flag door or
check is added. The two new public members are the tab boundary's (product), and the refusing runner now implemented by
the product is no hook (no edge class implements its type).

**What was run (this branch, with (a) and (b)).** `//wasm:engine_routes_test`, `//wasm:differential_test`,
`//wasm:round_trip_test` (its legend-engine and legend-pure archives seeded by `tools/cloud-distdir.sh`),
`//wasm:product_module_test`, `//wasm:conformance_test`, `//core:lite_api_conformance_test` (the server's and the tab's
lite API answers against the conformance suite), `//core:guardrails`: all PASSED. `//compatibility/test-runner:guardrails`:
every test but four -- `OneEqualityLedgerTest` (red by design on the working branch, not this build's), and three that
are (b)'s refusals pending the user's word: the scoreboard's M2 and M3 lines above, and `SystemEditionReadsLedgerTest`'s
new key.
