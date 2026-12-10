# Audit of spike B (variant (a) 0a86ac48, variant (b) 05a5d849, base 6e8cd3b0)

VERDICT: stands with conditions -- Q2 (rows as data) and Q3 (UpstreamPlans folded) hold in substance; Q1 does not (3 ways in for (a), 2 for (b), one from the test runner); the spike leaves ~12 guards red and adds growth that needs the user's word.

## Findings (most severe first)
1. Guards not moved; several moves are GROWTH (need user's word):
   - OneSeamLedgerTest:174/168/199 exact pins (AfterInlining 6, Routine 1, UpstreamPlans 7) -> measured (a): AfterInlining 4 (1 direct in StepAfterInlining#afterInlining + wrapper callers ProductStatements#prepared, BodyPlanner#stagedSide, BodyDriver#helperAssertRoot), Routine gone, UpstreamPlans gone. (b): 3.
   - LiteralJoinCensusTest (core) PINS: new Literals.joined( site in core/src/main/java/com/legend/edge/EnginePlans.java (seedSqlAnswered) -> fails; "a new site is a ruling first".
   - CoreContractLedgerTest CONTRACT_MEMBERS 1366 exact: new reach Prepared$EffectfulMap#map() (TestKinds:485), StepAfterInlining#afterInlining replaces #handed, EnginePlans#engineSeedSql/FromRecords no longer called by compat.
   - EdgeOnlyMembersTest READ_API: withUpstreamPlans x2 stale; NativeDispatch#stage/Routine#value now unused; new edge-only member TypedPlanHandleRows#<init>.
   - ArchitectureTest.thePlannerEntriesAreTheMeasuredOnesExactly: row "planner.PlanEnv#planRows()" for EnginePlans (ArchitectureTest:1162) now unused -> fails (shrink).
   - HookLambdasTest:156,193-195 stale; :470 bite expects PlantedFacetReach#plans() which the spike deleted -> fails; FACET_FORWARDERS lacks PlanningOptions#afterInlining().
   - HookRulingTest:355,661; SystemOneEditionFinishLineTest:37,173,185,216; SystemEditionReadsLedgerTest:38-40,148,150; OpenClassMembersTest:59; PlannerSurfaceTest:1196 -- all name deleted types/members.
   - TypedSpecChildrenTest: TypedPlanHandleRows has a TypedNativeCall component outside children() and no dummy rule for TypedNativeCall -> fails.
   - ArchitectureTest.thePlanHandlesScansLetTheRawSqlRefusalThrough names "registerPlanRows" (gone; already red at base) -- its real subject, the edge's catch in EnginePlans.handlesAnswered, is unguarded.
2. TypedPlanHandleRows.children() = List.of() hides the handle: StepAfterInlining.afterInlining checks holdsAUserCall(back) BEFORE registered(), so a user call inside an answered handle passes the step's contract check; no escape guard except CollectionLanes:198 (one lowering lane); StoreEscapees does not name it.
3. setUpDataSQLs answered everywhere it stands (EnginePlans.seedSqlAnswered), incl. the execution surface (seed form mapped over executeInDb, which TestKinds plans from the RAW statement via CsvSeed and discards the step's answer): EngineSeedText.setUpDataSqlsText throws IllegalStateException on TIME/unknown cells (EngineSeedText:284,299) where base never called it for execution-only seeds. CSV folded with no lets (Literals.joined(arg, List.of())) vs base evalStringArg through the let prefix -> an unanswered call falls to SeedSqlForms and gets the S427 refusal at a harness door.
4. Refusal coverage of the deleted check: handles never handed to a way in (a let captured only by an unread lambda; a handle met by the resolver's registrar BodyPlanner:79-85) are no longer refused; PlanAllocations.registerHandleRows EXECUTION_PLAN arm (PlanAllocations:276-279) is now a silent no-op (invariant 4).
5. Rows recomputed (full planModel lowering) for every handle in every statement on every way in; putIfAbsent keeps the first, later disagreement/throw unchecked; letPrefix differs by road (whole body list vs side).
6. Second implementations in the edge: routinesAnswered = NativeDispatch.stage (now dead in main, ruled READ_API "compiler work"); recordsArg twin of SeedSqlForms.recordsArg; ContextOwner skip x4.
7. Ways in: (a) 3 incl. BodyDriver#helperAssertRoot (test runner -> planner point); two inlining roads (ProductStatements.inline vs BodyPlanner.inlinedSide) = G1 duplication; guard's one-level wrapper rule undercounts (stagedSide/inlinedSide callers unseen).
8. TestKinds reaches Prepared.EffectfulMap.map().source() positionally (size mismatch -> IllegalStateException).
9. Stale docs: AfterInlining javadoc (#handed, registerPlanRows, "handed alone for its rows"), EnginePlans AFTER_INLINING / engineSeedSql javadocs (compat.EnginePlanTexts).

## Variant
(a): base's computation order kept (DB computes replace over the edge's text; same as base's stagedSide). (b): Java (Literals.joined under Fold.EDGE_TEXT, a TEMPORARY carve-out "until B3", Q-S7a) computes a compared value the DB computed on base -- widens a carve-out's reach: user's word first. Build (a), with the helper root reached through a planner method, not a test-runner call.
