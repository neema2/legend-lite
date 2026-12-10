# 2026-09-22 — views stage 4: the accessor test passes as ordinary compiled Pure on every lane

**The ruling (user).** Part B of the first cut — verdict arms that read the test's JSON
fragments, a listener event, batch/runner/census plumbing, two ledger bumps, all for one
AlloyOnly test — was REVERTED in full. The principle: the harness knows nothing about a test's
spelling. The test body `assert($json->contains('"sql":"…"'))` / `contains('"result" : {…')`
compiles as one statement; if the PRODUCT's SQL text and result JSON are the engine's, a plain
`contains` passes; if it then fails, that is data or setup.

**What landed (product only).**

- `TypedViewRelation` — a view as a NAMED relation (the engine's `ViewSelectSQLQuery`): minted by
  the user-call inliner on a lifted view's body (the checker now emits the call, not a splice);
  the engine-text lowering emits it as a subselect named by the view (the alias plan already
  groups a named frame — `personview_0`, its root table `"root"` inside); the product SQL stays
  flat. `TemporalFrame.replaceScan` recurses into it (milestoning applies inside the view).
- The activities SQL renders for a RELATION-rooted chain without a mapping (the null-mapping
  guard at the call site was the only obstacle; the resolver and the root form take none).
- **The result envelope is the engine's bytes.** `JsonEmission` spelled the `executeLegendQuery`
  result through the database's `json_object` (compact); the engine's
  `RelationalResultToJsonDefaultSerializer` is a hand-written stream with its own separators
  (`{"builder": ` … `, "activities": [` … `], "result" : {"columns" : [` … `], "rows" : [` …
  `{"values": [` … `]}`). The TDS envelope is now string-built with exactly those bytes; the
  compact pieces (builder, activities, column names, cell arrays) stay the database's compact
  JSON, which is Jackson-compact. No JSON function is needed for the skeleton, so the H2 lane
  passes it too.

**Measured.** `testRelationStoreAccessorOnView` PASSES on all four lanes — both asserts as plain
compiled `contains`, no verdict arm involved (DuckDB 108→107, H2 363→362; rosters regenerated
from the runs). Differential agree 5,851 · disagree 0. ONE PIN, reasoned in code: the strength
census counts a test whose asserts are all bare `assert(…)` as a count-only pass (it classifies
by spelling); the ceiling rises 26→27 on each lane with the reason beside it, as the
store-substitution leg did on 2026-09-13.

**Chain GREEN (gates 1,2,3,4,5,6,7,8,9,10), sequential:** G2 39, G1 47, G3 8, G4 87, G5 43,
G6 125, G7 47, G9 32, G8 127, G10 39 — 594 s (a loaded box; the previous run of the same gates
took 417 s).

**Next (homework §8b):** stage 2 — the lift runs before the mapping normalizer and hands its
bodies in; view-on-view becomes a call → stage 3 under the TDG program.
