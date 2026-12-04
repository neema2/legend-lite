# Build 7's (a): the WebAssembly edge hands lite's own paths to the tab boundary (2026-12-04)

*Branch `claude/build-wasm-boundary-f4703r`, from the working branch (`claude/c07-wip-z7trsb` at `a6e0cfd`, builds 4, 1
and 3 in), carrying (a) alone: no part (b), no scoreboard (`OneSeamScoreboardTest` is pinned once, on the integrated
tree). The fuller account, with (b) held, is `build-7-last-calls.md` on `claude/build-last-calls-f4703r`.*

**Why the two types were hooks.** `server.LiteV1Api.Models` and `server.LiteV1Planning.Runner` were hook types for ONE
reason: the WebAssembly edge (`com.legend.edge.wasm.EdgeBoundary#pureV1`) re-served lite's own `/api/lite/v1/*` paths
with its own copy of the tab's held models (an anonymous `Models` delegating to `planner.Boundary.withModelText`) and
its own refusing runner (a lambda), and handed that copy to legend-engine's routes too.

**What changed.**
- `planner.Boundary` gains `liteV1(path, body)` -- `LiteV1Api.route` with the refusing runner, its words moved
  verbatim, on the boundary's own held models -- and `heldModels()`. `withModelText`, which only the edge's copy called,
  is deleted.
- `EdgeBoundary#pureV1` answers legend-engine's paths with `PureV1Routes.route(..., Boundary.heldModels())` and lite's
  own with `Boundary.liteV1(path, body)`; its copy of the models and its refusing runner are deleted. No edge class
  implements either type any more.
- The refusal's answer (500, kind `internal`, "IllegalArgumentException: this engine runs no query itself: the host runs
  the plan (query/plan) with its own runner") is pinned BEFORE the move (`wasm/engine_routes.mjs` asks lite's
  `query/run`; `wasm/engine-routes.json`), checked on this base before the move, and holds after it.

**Guard files, each by its own rule.** `PlannerSurfaceTest`: the boundary's doors list `heldModels` and `liteV1` in
place of `withModelText`, and `liteV1`'s body (lite's own routes, dispatched by path, each closed by `LITE_ROUTES`) is
named in `CLOSED_ROUTE_FILES`. `OneSeamLedgerTest`: its two rows unpinned by its own shrink rule ("gone (unpin it)");
it is not retired.

**Members only the edge calls.** `planner.Boundary.liteV1(String, String)` and `planner.Boundary.heldModels()` are
public and called by `EdgeBoundary` alone; the tab's own exports use neither. `EdgeOnlyMembersTest` reads `com.legend.*`
classes alone, so it does not see them (nor did it see `withModelText`): no row added; the blind spot is on the
program's list.

**One difference this change keeps, unchanged:** the moved route plans with `TypedQuery::projectPlan`, as the edge's
did and as the server's route does; the tab's own exports plan with `TypedQuery::executionPlan`.

**Hidden switches added: none.** Two hook types and nine calls into them go; nothing is added.
