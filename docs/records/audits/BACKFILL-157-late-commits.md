# Backfill audit: PR #157's late commits (c5bd99ff, 760f9513, 3c8d3dcd, 99bfc8c7, c1d6cc6e, 57a67a86)

Filed verbatim (2026-12-07 ~04:25Z). An independent audit agent was given the diffs and the rules, not the author's
conclusion. It read the code and ran nothing.

**BLOCKERS:** none found (read-only; nothing run).

**SHOULD-FIX**
1. **A pin moved up without the user's word.** `CoreContractLedgerTest.java:198-201` went 1,399 → 1,400 in 760f9513 to
   pay for a new reach: `ProductStatements.handleRefused` made public (`ProductStatements.java:378`), called from
   `BodyDriver.java:653`. Every earlier growth in that history carries "RULED by the user"; this one says only "net
   zero against main" (a count can't show a member swapped for another, so the new reach is hidden). The user's
   19:50Z ruling covered S128, S486 and WholeResults, not this pin. `BUILD.md:27` ("pins moved up: none") and
   `BUILD.md:314` ("reach shrank") are stale.
2. **The revert's moved answer is credited to legend-engine without support.** `FrameBoundaryTest.java:140-163` and
   BUILD.md §4 call this passing test body "legend-engine's answer":
   `{| assert(m::P.all()->filter(p|$p.id == 1)->from(m::M, m::RT.runtimeValue)->toOne().id == 1.0);}`. The cited
   router lines apply only to routed code (an execute's lambda, or a product query). In a legend-engine test body a
   top-level `from(t, m, runtime)` is `<<NotImplementedFunction>> { $t }` (pinned
   `core/pure/mapping/mappingExtension.pure:404-407`), and no Java intercepts it, so it is never routed. Main's
   `false` → `true` is lite's own choice, with no register row and not among the items the user ruled. No upstream
   corpus test has this shape (grep), so no corpus verdict moves.
3. **A wrong refusal is now pinned as intended.** `WholeResultTest.java:122` pins refusing the whole Result of
   `execute(|#>{s::DB.T}#->select(~[NAME])->from(s::RT), ^Mapping(name=''), ^Runtime(), [])`. Cause:
   `PlanAllocations.java:99` (no mapping → no activity); the message says the SQL "is not written", but it is written
   and runs, and a relation query needs no mapping. Pure answers this Result with an activity. The code predates these
   commits (fb6b0cc3); the new test locks it in; no register row.
4. **The activity text now hides keyed regions.** `PlanAllocations.java:166-167` (`sent`): the old `render` went
   through `SqlWriter.text()` (`SqlWriter.java:227-237`), which fails loudly on per-key regions and bound parameters;
   `renderStatement(...).sql()` returns the template (one copy of the region with `?` for the key), where the runner
   writes one copy per key. S486 records the `?` for bound parameters; keyed regions are not in its list (a)-(d).

**NITs**
- `PureTestRunnerTest.java:91`: the assertion is tautological for both quoted inputs (expected is `call.function()`);
  the middle element's round trip is never checked, and the input `meta::'my pkg'::set Up` is already quoted.
- `TypedFrom.java:44-48`: the 5-argument constructor defaulting `executeRows=false`, restored by the revert, has no
  caller in main or test code (a dead default).
- `TypedFrom.java:33` says "A query's own from() never carries it", which contradicts `ExecuteChainAssembly.java:
  578-580` (it marks the from-envelopes an execute's query carries itself).

**Verified fine**
- **The B2 revert is exact:** `git diff 392ff224 3c8d3dcd` is empty for `ExecuteChainAssembly`, `UserCallInliner`,
  `TypedFrom`, `ProgramFrames`, `EngineTablePlacementTest`. No "every `->from` is a boundary" text is left in code,
  tests, `SEMANTICS_REGISTER.md` (S462 never edited) or `DIFFERENCES_FROM_LEGEND_ENGINE.md`.
- **No rebuild drops `executeRows`:** every `new TypedFrom(` in main checked (`SubQueryLift` runs after inlining; the
  harness's are not frames).
- **`sent` matches the runner's steps:** same order as `PlanMaker.java:160` (`EnumValueTables`, then
  `DataSources.read`); `lowerAndPrepare` applies neither, so nothing is applied twice.
- **`BodyDriver`'s handle refusal** matches decision 4; inlining `TestKinds.answerRead` keeps `PlanMaker.answer` at one
  call site.
- **No new hook, flag or "what am I" method;** `executeRows` is a fact of the program's shape, not of who is asking.
- **Pins:** c1d6cc6e FramePlanner 166→162 (down, dated); 57a67a86 BodyPlanner 289→288 (down, dated); the
  `WholeResults.java` register entry is dated and marked RULED in 2d945a7a (`JavaEvalLedgerTest.java:997-1003`);
  99bfc8c7 moves no pin.
