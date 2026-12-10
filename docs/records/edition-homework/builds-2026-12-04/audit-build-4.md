# Audit of build 4 (3ebef226 over 8a84aa09) -- findings as they go

## 0. Main diff read (12 files)
- PlanStyle: interface -> record(settings, objectReferenceConnection, writers); Writers @FunctionalInterface (javadoc says HOOK, pending ruling); PRODUCTS = Databases::dialect; PRODUCT; withWriters public; canonical ctor public.
- Databases.dialect(type, settings): new public overload; H2() == H2(PRODUCT_SETTINGS) so product unchanged.
- PureText: UPSTREAM = PURE_V1 = ENGINE_TESTS = one record (ENGINES_H2_SETTINGS, ENGINES_TEST_CONNECTION, PRODUCTS). PureText.dialect(type) = UPSTREAM.dialect(type): same as base (H2 on engine settings, others product).
- HarnessText.writer: `type == DuckDB`, `type == Postgres` comparisons are the base's HarnessText.dialect(type), moved verbatim; the else changed from PureText.dialect(type) to Databases.dialect(type, settings) -- equivalent for H2 given UPSTREAM's settings.
- PlanEnv.edition()/refuseAnothersEdition deleted; two callers (ProductStatements:143, TestPlanner:150) deleted.

## 1. Main-code checklist notes (in progress)
- No comparison of a style/writers with a named value found in main (grep `== PlanStyle`, `.equals`, `style ==`): none. PRODUCT used as an argument at TypedQuery:219,263,279; PlanMaker:202,215,529; OutputPlan:103; ProductStatements:479; ExecuteOptions:33 -- the base's uses, passed not compared.
- HarnessText.writer (HarnessText.java:36-45): `type == DuckDB` / `type == Postgres` are the base's HarnessText.dialect(type) lines, moved; not new.
- Stale javadoc: HostAnswers.java:~244 "legend-engine's meaning at this door is that style's edition's" -- the style carries no edition now.
- Latent path no longer caught: ServiceTestRunner.planJson(svc,suite,test,options) (compat test-runner main :253-264) types the body with Compiler.queryResolved (lite) and plans it under caller options; on base an edge style in options -> refuseAnothersEdition threw; now silent. No caller passes an edge style today (ServiceTestProvisionKeyTest uses ExecuteOptions.recording -> product style). New guard (ii) does not see it (reads no CONNECTION_DATA field).
- EdgeServer.runner (public, edge): plans any query handed in PURE_V1 without admitting; named exception in READS_WITHOUT_ADMITTING; its callers (PureV1Routes) admit via EngineComparisons.query. Reason true for the shipped routes; the runner is public and test callers are not held.

## 2. Guards: ledgers
- OneSeamLedgerTest: PlanStyle 17 -> gone; PlanStyle$Writers 1 (GROWN pending). The 1 is PlanStyle#dialect -> of. By AGENTS.md's definition ("each place ... calls a hook, directly or through a wrapper") the Writers hook's call sites are PlanStyle.dialect's callers outside the edge: PlanAllocations:180, PlanMaker:552, SystemCatalog:38, PlanEnv:90, SystemRoutes:32, TestPlanner:50, BodyDriver:182 (7; + PureText:164 in the edge). The guard follows only STATIC wrappers (its own stated limit), so 17 -> 1 overstates the drop; the honest pin is ~8. Nothing in the diff states this. FINDING (honesty, F).
- EditionReadsLedgerTest: growth marked pending (PureText->PRODUCTS 1, PureText-><init> 1); system twin: HarnessText->withWriters 2 pending. Deletions' subjects gone. OK.
- CoreContractLedgerTest: 1366->1364 shrink; TEST_ONLY_DOORS 240->241 GROWN pending (withWriters). OK as marked.
- EdgeOnlyMembersTest: RULED_J21 +withWriters, "pending the user's word" but placed in a map titled "ruled ... Not counted" -- a pending entry in a RULED (uncounted) list = exempted before the ruling. FINDING (D, minor-moderate).
- DialectBoundaryTest: PureText rows 2->0, 1->0 (shrinks; the edge's switch gone); Databases 12 unchanged (switch moved to the overload). OK.
- JavaEvalLedgerTest: rows of deleted files removed. OK.
- ArchitectureTest EDITION_READS cluster deleted with planner.Edition; subject gone. What held "nothing after the type-checker reads the edition" via planner.Edition now = EditionReadsLedgerTest over compiler.spec.edition.Edition (PlantedEditionReader re-pointed). OK.

## 3. Meaning (B)
- On the base, the style's edition was read in main ONLY by PlanEnv.refuseAnothersEdition (git grep of 8a84aa09: PlanEnv:189,203 alone). Typing never came from the style. So no main path types code differently: every door's edition is set where it was (PureComparisons.asPures:29 PURE; EngineComparisons.asTheDatabases/query:24,35,41 ENGINE; ModelInput ENGINE; LiteV1Planning/Compiler LITE; HarnessDoor PURE/ENGINE admits; EngineProjectAudience.read -> UpstreamTestBodies.admitted; ServiceTestRunner.runOne admits; PureTestRunner:237,303 admit before planning). Planning output: UPSTREAM/PURE_V1/ENGINE_TESTS differed only by edition on the base (same dialect, same ORC) -> merger faithful; HarnessText writer == base Style.dialect.
- LOST with the check, nothing catches now: (a) a door that plans with edge connection data a query it never admitted (lite meaning, silent) -- guard (ii) sees only classes that read a named constant FIELD; (b) a door that admits in the WRONG upstream edition (e.g. HarnessDoor.ENGINE's admit swapped to asPures): base refused (PURE vs ENGINE_TESTS), now no test pins each door's admit edition (no test calls HarnessDoor.X.admitted* and checks the edition; PctPlanRouteAudienceTest.eachDoorPlansAPctCaseInItsStyle now compares PURE and ENGINE against one identical value -> can no longer tell them apart).
- Latent: ServiceTestRunner.planJson(...options) types lite and plans under caller's options (no edge caller today).

## 4. New guards (C)
- (i) connectionDataMadeOutsideItsMakers: <init> outside com.legend.edge, withWriters outside com.legend.compat; references counted. Holds for main classes of core+test-runner+edge+compat. Not seen: reflection; tests (by design). Product cannot reach edge constants (build wall). OK.
- (ii) doorsThatReadConnectionDataAndAdmitNothing: class-level, field reads of 6 hand-listed constants, "calls or references" any of 6 admits. Limits stated honestly in its javadoc. Blind: style obtained via accessor/parameter (HarnessDoor.bodyStyle/style(harness), Harness.style, EngineProjectAudience.options, ExecuteOptions.withStyle); PureText.dialect(type) (engine H2 settings) not listed; a NEW constant of connection data not listed (list not derived: could be "every static field of type PlanStyle in edge/compat"); HarnessDoor passes only by holding method refs to admits. Named exceptions' reasons verified true (PureText declares; HarnessText derives; EdgeServer.runner's only callers PureV1Routes:340,353,414 admit via EngineComparisons.query:322,411).
- Bites: PlantedConnectionDataMaker (new PlanStyle + withWriters in testexec) and PlantedUnadmittedDoor (reads PURE_V1, plans) really violate. Member-existence check prevents silent staleness of listed names; does not detect incompleteness.

## 5. Tests (E) -- all checked conversions map UPSTREAM->EdgeDoors.PURE (asPures), PURE_V1/ENGINE_TESTS->EdgeDoors.ENGINE / UpstreamTestBodies.admitted, PRODUCT->Door.LITE. A2's four named tests fixed (EngineTestsStyleTest explicit PURES/ENGINES; EngineSubstitutesTest asTheDatabases; HostOnlyCompatibilityTest plant != PRODUCT; UpstreamTiesTest no-row vs admitted). No fail()/empty plants added. Test-side "what am I": BodyRouterParityTest:2280 and Program.liteDoor compare style.equals(PRODUCT); GeneratedTestData*Test, EdgeCasesGoldenTest, DatabaseHalfDe5Test compare door == named door -- test code only.

## 6. Stale docs
- compiler/spec/edition/Edition.java:15-18 and EditionRules.java:14 still say the interim reader refuseAnothersEdition remains.
- HostAnswers.java:246 "legend-engine's meaning at this door is that style's edition's".

## Verdict: ready with fixes (see final report)
