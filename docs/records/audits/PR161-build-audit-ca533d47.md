<!-- An independent audit's report, filed verbatim (a subagent's read-only audit; the orchestrator's brief named the commit in the file name). -->

**Verdict: LAND AFTER FIXES.** PlanStyle is gone from main code and nothing carries it under another name: no planner, lowering, exec or test-runner signature, field, thread-local or static. Every dialect is read from the query's model connections through `Compiler.executesOn`. Planning opens no session, so C2a holds. legend-engine's door sends the same H2 settings in the same order and the same connection JSON. I read and grepped only; nothing was run, so the pins and the corpus are not confirmed.

**MUST-FIX**
1. **Wrong product answer: the product's own object references no longer decode in SQL.** The SQL decoder was not changed. `core/src/main/java/com/legend/lowering/AsorReaders.java:101-102` only accepts a connection segment that is a JSON object or empty. The product now writes a model name there (`store::Conn`), so the regex fails and every segment comes back empty.
   - Scenario: a runtime `objectReferenceIn` over references from a serialized graph fetch, or `decodeObjectReferencesAndGetPkMap`, matches no rows instead of refusing.
   - `AsorRefRoundTripTest` decodes in Java only, so no test sees it. The file's own comment says the same break was fixed on 2026-12-03 for the empty segment.
2. **The LITE-PCT lane's channel A throws a NullPointerException on every case.** `pct/.../PctPlanRoute.java:122,151` calls `.withConnectionData(door.connectionData())`, which is null for `HarnessDoor.LITE`, and `PureModelContext.java:607` requires non-null.
   - The `pct_duckdb_lite_*` targets are manual, in `//gates:heavy`, so CI will not show it.
   - The call is redundant (`admittedQuery` already overlays); deleting it is the fix.
3. **A guard was re-anchored instead of shrunk, with no dated justification.**
   - `OneEditionFinishLineTest.java:96` now anchors "C01 the door's plan style" on `model.ConnectionData` as live, and `CORE_TO_GO` stays at 1. By the guard's own reading that makes this a relabel.
   - Meanwhile `EditionReadsLedgerTest` does not count ConnectionData as a carrier, which is how 70 -> 50 was reached. One of the two must give; that is for the user.
   - A mechanical rename also rewrote several "held deleted" anchors to members that never existed (`ConnectionData#traceCell`, `#graphKeyDate`, `JudgePlans#shapeOf(ConnectionData)`), and rewrote history comments.
4. **A new default and a new flag.**
   - `Databases.java:93`: an empty settings list silently means the product's H2 settings. A door that overlays empty settings gets the product's H2 mode without anyone noticing.
   - `HarnessDoor.java:167-168` adds a per-door null branch where LITE used to hold a value. By AGENTS.md that is a flag, and the guards do not count it.

**SHOULD-FIX**
- **The door data is attached per query, not once per model.** About 6 call sites in core's edge plus the harness, compatibility and PCT, a 1:1 swap of the old arguments. A route that forgets it silently plans with the product's data.
- **Product regression:** a runtime that binds two named connections now refuses any object reference (`Target.java:64`). Bring this to the user with the S362 rewording.
- **Protection lost:** the surface `PlanStyleSurfaceTest` pinned is not pinned for ConnectionData.
- **Edge-only rows have gaps:** `PureModelContext#withConnectionData` and `ConnectionDefinition#withData` are not covered.
- **Two measurements made vacuous:**
  - `PctPlanRoute.onePlan` now compares the edge with itself.
  - `DoorParity:345` uses a null reference name as "the product's", which refuses rather than naming the connection.
  - `DoorParity:199-200` calls `objectReferenceName()` outside a try, so it can abort the whole run.
- **The model name is parsed out of the synthetic name:** `ConnectionDefinition.modelName` splits on `$`.

**Guards:** every pin I checked moves down: one-seam 166 -> 164 (and its siblings), contract 1,398 -> 1,397, edition reads 70 -> 50 and 53 -> 48, hook entries 2 -> 0. Apart from the four rows you already listed, the only widening is the C01 re-anchor in MUST-FIX 3. In the edited tests, the only expected values that changed are the ASOR reference and the PCT null.

**Not checked:** whether the ledger pins are what the guards measure, whether the corpus or PCT move, and whether legend-engine's own decoder parses the connection segment as JSON.

The full report is in `/tmp/claude-0/s/840299938062/scratchpad/audit-planstyle-build.md`.
