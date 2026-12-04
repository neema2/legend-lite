# Build 7 (a), parked: the facts its session sent before it parked (2026-12-04)

*Piece 4 of the queue (`one-edition-CLOSE-OUT-PLAN-2026-12-04.md`, section 6). Nothing here is decided or built; it is
kept so the piece starts from facts when its turn comes. The session's account, from the code; not checked by the
orchestrator. Parked at `claude/build-wasm-boundary-f4703r` `ab462c42fe`; the guard at `claude/build-guard-f4703r`
`4e6bfbba26`; build 7 (b) at `claude/build-last-calls-f4703r` `8a18d58995`.*

**Who calls lite's own v1 paths on the legend-engine module: nothing but one test.** The browser's engine module is
reached only for `/pure/v1/...` paths (engine-client's `wasm-edge.ts`, `planning-client.ts`); lite's operations go to
the product module. Python's edge entry is called only for paths starting `/api/pure/v1/`, and
`python/tests/test_edge.py:46` asserts the edge does NOT serve `/api/lite/v1/query/parse`. The only caller is
`wasm/engine_routes.mjs` (lite `model/check` twice, `query/parse`, `query/run`).

**The two `query/plan` answers are one operation with two bindings, by design.** `LiteV1Api.operate` takes a `Plans`
argument: the server's `TypedQuery::projectPlan`, the tab's `TypedQuery::executionPlan` (`LiteV1Api.Plans`' javadoc
names both). For one small query the two plans are identical but for ONE field, `plan.root.sql.target.database.project`
(the tab's `null`; the server's road's a project key). Build 7 (a) put the SERVER's binding inside the tab's class,
reachable only from the engine module.

**The finish the facts support:** the engine module stops serving lite's paths (every path goes to
`PureV1Routes.route`, which already answers 404 "no such legend-engine API in legend-lite: <path>"). Then
`Boundary.liteV1` and the refusing `LiteV1Planning.Runner` are deleted (`Runner` 2 implementers to 1, the server's),
`planner.Boundary` answers `query/plan` one way, and the two guard rows the audit objected to go.
- *Answers that move, all on the engine module and asked only by that one test:* `/api/lite/v1/model/check` (200) to
  404; `/api/lite/v1/query/run` (500 refusal) to 404; `/api/lite/v1/query/parse` to 404. Pins: drop the three requests
  (36 to 33), or keep one pinning the 404.
- *The one open point, `Models`:* (A) the edge passes the product's `LiteV1Api.Models.COMPILED`: no product member only
  the edge calls, `withModelText` and `heldModels` both deleted; cost, measured on the engine module in node: about 10 ms
  more per legend-engine request that reads a model, for a DataCube-sized model (the first call's 574 ms warm-up is paid
  either way), answers unchanged. (B) keep `heldModels()`: one product member only the edge calls stays, the user's word.
  The session recommends (A).

**For the user when the piece's turn comes:** the three moved route answers on a module nothing but a test asks; (A) or
(B).
