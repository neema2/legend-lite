<!-- An independent audit's report, filed verbatim (a subagent's read-only audit; the orchestrator's brief named the commit in the file name). -->

## Follow-up audit of PR #161 at 748f63d4

**Verdict:** the code is ready to land. Before it lands, the user has to rule on the new S362 wording, and some documentation and comment leftovers need fixing (see SHOULD-FIX).

### A. The earlier audit's findings

| Finding | Status | Evidence |
|---|---|---|
| MUST-1: the SQL decoder | FIXED (the test only partly) | `AsorReaders.java:103-104` now matches `(\{.*\}|[^{}]*)`. `AsorSqlDecodeTest` would fail without the fix: on DuckDB and SQLite every segment came back empty. Two gaps: H2 is pinned as refused (lite's H2 dialect has no base64 decode), and the decoded key is never used to find the `T_ITEM` row. The table is declared in the test model but not used. |
| MUST-2: LITE-PCT channel A | FIXED | `PctPlanRoute.java:118-122,149-151`. `HarnessDoor.connectionData()` is deleted, so this cannot come back. |
| MUST-3: C01 and the rename damage | PARTLY | C01 is closed: `OneEditionFinishLineTest.java:100`, `CORE_TO_GO` 0 with a dated note (:272-275), and the system twin's `SYSTEM_TO_GO` is 0. The anchors are back to their original names (`GuardNamesExistTest.java:137,151-154`, `OneEditionFinishLineTest.java:118,122`, `SystemOneEditionFinishLineTest.java:78`). Three rewritten history comments remain (listed under SHOULD-FIX). |
| 4a: empty settings meant the product's | FIXED | `ConnectionData.java:36-40` refuses empty settings; the product's are a named value, `PRODUCT_SESSION_SETTINGS` (:48). Also `Databases.java:93-99` and `Target.java:83`. `ProductSettingsTest` would fail without the fix. |
| 4b: the overlay inside the door's admit | FIXED | In main code `withConnectionData` is called only at `EngineComparisons.java:26` and `PureComparisons.java:36`. These are also the only non-lite `inEdition` calls, so the edition and the connection data are always set together. `HarnessDoor`'s field, accessor and null branch are gone, and so are the overlays in `EdgeServer`, `HostAnswers`, `PureV1Routes` and `EngineProjectAudience`. `DoorEditionsTest.eachDoorsAdmitSetsItsConnectionData` would fail at ca533d47. |
| SHOULD: two named connections | FIXED (option b) | The refusal is kept (`Target.java:64-68`) and listed for the user (PLAN.md, "For the user" item 2). |
| SHOULD: the connection-data surface | FIXED | `SystemArchitectureTest.java:2791-2831` now checks who makes and who overlays connection data, and the planted classes bite. Caveat: the whole `com.legend.edge` package is exempt from the overlay rule, not just the two admits. The pin on who reads `ENGINE_CONNECTION_DATA` (`ArchitectureTest`, :2552-2562) covers most of that gap. |
| SHOULD: edge-only rows | FIXED (no longer needed) | `ConnectionDefinition#withData` is now called by product code (`FromProtocol.java:508,533`). `PureModelContext#withConnectionData` is reached only through the `ModelContext` row (`EdgeOnlyMembersTest.java:453`). |
| SHOULD: the vacuous measurements | FIXED | `PctPlanRoute.java:185-208`; `DoorParity.java:193-201,282-293,361-366`. |
| SHOULD: the model name parsed from `$` | FIXED | `ConnectionDefinition.inRuntime`, carried from `FromProtocol.java:507-509,533-534`; `NameResolver.java:1617-1619` now keeps the connection's data. |

### BLOCKERS
None in the code.

### SHOULD-FIX
- **S362 is stale.** `docs/SEMANTICS_REGISTER.md:247` still says the product's connection segment is EMPTY and names `PlanStyle#objectReferenceConnection` and `PureText.EDGE_CONNECTION`. The product now writes the connection's model name. The new wording is only proposed, in PLAN.md "For the user". Under AGENTS.md this needs the user's ruling before landing, together with the two-connection refusal.
- **PLAN.md "For the user" is wrong in two items.** Item 4 says the renamed scoreboard row was `ConnectionData.dialect(DatabaseType)`, a method that never existed; it was `PlanStyle.dialect`. Item 6 lists `ConnectionData$SessionSetting#<init>` as an added edge-only row, but the fixes removed that row (`EdgeOnlyMembersTest.java:450-452`). The user would be ruling on wrong facts.
- **Rewritten history comments are still there:**
  - `OneSeamScoreboardTest.java:169`: `{@code ConnectionData.DECLARED}` was `PlanStyle.PRODUCT`, and `ConnectionData.DECLARED` no longer exists either.
  - `OneSeamScoreboardTest.java:1744`: "ConnectionData.dialect(DatabaseType) until then".
  - `EditionReadsLedgerTest.java:182`: "PureText.ENGINE_CONNECTION_DATA = new PlanStyle(...)", which was `EDGE_CONNECTION` at that time.

### NITs
- Orphaned javadocs: in `PctPlanRoute.java:179-187` the G3 javadoc now sits above `PRODUCTS_CONNECTION`'s javadoc, not above `onePlan`. In `ChannelB.java:461-471`, `DOOR`'s javadoc sits above `sessionData`'s.
- `OneEditionFinishLineTest.java:99-101` says the overlay is applied "inside its admit (compat.HarnessDoor)". It is applied in `edge.EngineComparisons` and `edge.PureComparisons`.
- `DoorParity.dataOf` turns any exception from `objectReferenceName()` into a null name. Also, if reading the product's data fails, the result is reported as `DOOR_REFUSES`.
- `PlantedDialect.java:26` and `PlantedHostDoors.java:29` build `ConnectionData(List.of(), …)`, which now throws. They are only read as bytecode, never run.
- `ChannelB.sessionData` admits a dummy `"|1"` query to read its door's settings back. It never asks which door it is, but it is a read of a door's data outside a run.

### B. Did the fixes (ca533d47..fad9a8a6) break AGENTS.md rules?
- **New hook, flag, function-typed parameter or "what am I" method:** none in main code.
- **New default or fallback:** none. The one-argument `Databases.dialect(type)` and `H2()` defaults were already on main.
- **A door's data read outside its admit:** none in main code.
- **Pins:** every pin moved down, each with a dated note: `CONTRACT_MEMBERS` 1397→1395; the `DoorEditionsTest` switch count 5→3; `EngineComparisons → Edition.ENGINE` 3→1; `CORE_TO_GO` and `SYSTEM_TO_GO` 1→0.
- **Allowlists:** the new `CONNECTION_DECLARERS` lets `FromProtocol` make connection data. That widens who may make it; it is dated and listed for the user (item 3).

### C. The three merges
- **888435c8 and d78b6860:** `git show --remerge-diff` is empty, so they are clean merges with no manual changes.
- **dabf88f2:** 10 files had conflicts; each was resolved as B1a's side without the deleted style, and nothing from either side was dropped.
  - `ExecuteOptions` now defaults to BOTH. The merge base had HOST and B1a changed it to BOTH, so this is correct.
  - `PlanningOptions.withJudges` takes B1a's one-judge rule.
  - `ProductStatements` and `PlanMaker` take B1a's deletion of `frameAnswered` (piece 2(b)).
- **Code beyond taking both sides, all needed adaptations:** the new `ChannelB.sessionData`, which replaces B1a's `DOOR.bodyStyle()`; `PctBackend.connect` retyped to take `ConnectionData`; and the style removed from `FrameBoundaryTest`, `SetupReplay` and `PlantedPlannerQuestion`. `FrameBoundaryTest`'s routes still get legend-engine's connection data through their admits.

### D. The two commits after the merges
- **476bf3d7:** docs only, one line of S384 in `docs/SEMANTICS_REGISTER.md`. No code.
- **748f63d4:** comment only, two lines at `SystemArchitectureTest.java:335-336`. The user's quote it cites matches PLAN.md:3.

### What I verified and found fine
- Every edge route types its query through `EngineComparisons.query` or `asTheDatabases`: pure/v1, the host routes, the test-data routes and the seed.
- `withBody`, `UpstreamDdlTexts`, `UpstreamPrints` and `withExecutionOverlay` keep the overlay.
- `ServiceTestRunner`'s reserved-name connection is overlaid by the admit before anything names it.
- No code anywhere still references `PlanStyle`, `withStyle` or `EDGE_CONNECTION`.
- The new tests are inside the core test packages that the build runs.
