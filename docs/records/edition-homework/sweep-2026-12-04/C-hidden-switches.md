# C: hidden switches no guard sees (sweep at 79d41997)

Legend: [R] verified by reading; [I] inferred from grep. Verdict: SWITCH = a real switch by who is asking; OWN = the program's own structure; UNSURE.

## Cat 4 -- instanceof / pattern switch on variants only a compatibility door constructs
(TypedPrinted is written only by compat.UpstreamPrints; TypedJudgedAtEdge only by compat.SqlTextAtTheDoor / the door; TestPlan.Side.Printed and HostJudgment.EdgeJudged are planned only from those two nodes.)
- core/.../compiler/spec/OrderView.java:149 `s instanceof TypedPrinted -> OrderView.DEFINED` [R]. A door-written node makes the product compiler call an order DEFINED (a sort() after a print is the print's). SWITCH (a typed-tree flag after the type-checker).
- core/.../compiler/spec/StatementEffects.java:137 `isVerdictCall: TypedJudgedAtEdge -> true` [R]. SWITCH (product compiler knows the door's node).
- core/.../lowering/Lowerer.java:3987,3994 throw on TypedPrinted / TypedJudgedAtEdge in `scalar` [R]. Refusal arms; SWITCH-shaped but only refuse (low).
- core/.../lowering/CollectionLanes.java:193,198 same two refusal arms in a pattern switch [R]. Low.
- test-runner/.../testplan/TestPlanner.java:148,277-285 `carriesRows`: TypedJudgedAtEdge with non-empty `carried()` + system-routed -> NotImplementedException [R]. SWITCH (cat 3 too: `carried` list only the door fills).
- test-runner/.../testplan/AssertVerdicts.java:173 `HostJudgment.EdgeJudged -> IllegalStateException` in the database gate [R]. Refusal; SWITCH-shaped.
- test-runner/.../testplan/AssertVerdicts.java:310 `listenerName`: TypedJudgedAtEdge -> `judged.name()` (the door's label) [R]. SWITCH (name source chosen by door node).
- test-runner/.../testplan/AssertVerdicts.java:739-741 TypedJudgedAtEdge -> `EdgeJudgedPlans.plan(...)`, a whole separate planning road [R]. SWITCH.
- test-runner/.../testplan/HostJudge.java:381 `args.get(1) instanceof TypedPrinted p ? p.operand()` then OrderView decides Json(incidentalRoot) [R]. SWITCH.
- test-runner/.../testplan/JudgePlans.java:219-243 TypedPrinted -> TestPlan.Side.Printed with an `Answers` enum derived from the type [R]. SWITCH.
- test-runner/.../testplan/JudgePlans.java:295-298 `p.side() instanceof Side.Printed` -> `lines` boolean [R]. SWITCH.
- test-runner/.../testplan/HostSideBatching.java:159,201 nullable `printed` chosen by instanceof, re-wrapped when batched [R]. SWITCH (cat 1 too).
- test-runner/.../testexec/TestRun.java:391,410,422 Side.Printed unwrapped to its operand for reads [R]. OWN-ish plumbing but door-only variant: SWITCH (low).
- test-runner/.../testexec/TestRunner.java:320-334 `verdict.base().get(i) instanceof Side.Printed` -> calls `run.hearing().printed(...)` [R]. SWITCH (the print rule's one call; table-sanctioned seam? it's the edge hearing hook, not one of the five places).
- test-runner/.../testexec/HostJudgments.java:310 `case EdgeJudged e -> run.judged(e, sides)` [R]. SWITCH (hook call from the host judge).
- test-runner/.../testexecutionplan/HostJson.java:1077,1127 codec arms for EdgeJudged [R]. OWN (serialisation of a sealed variant).

## Cat 5 -- "what am I" on a hook / identity with named product objects / do-nothing singletons
- test-runner/.../testexecutionplan/Edge.java `boolean records()`; NoEdge.NONE answers false [R]. Branched on at:
  - test-runner/.../testplan/TestDoor.java:158 `if (edge.records())` plans the ledger texts per step [R]. SWITCH.
  - test-runner/.../testexec/TestRunner.java:157 `!edge.records() && !planned.extensionsByStep().isEmpty()` -> refuse [R]. SWITCH (cat 3 too).
  - test-runner/.../testexec/TestRunner.java:406 `if (!e.records()) return;` in seeded() [R]. SWITCH.
  - test-runner/.../testexec/TestRunner.java:433 `if (e.records())` in effectRan() [R]. SWITCH.
  (A no-arg boolean on a hook: the existing guard sees the method; it does not see the four call sites as flags.)
- Singletons standing where compatibility plugs in (product/test-runner) [R]:
  - testexecutionplan.NoEdge.NONE (for compat's recording Edge) -- named by ExecuteOptions.NONE, ExecuteOptions(...) default, TestDoor.java:110.
  - testexec.NoEdgeRun.NONE + its private Hearing (for compat's EdgeRun/EdgeHearing) -- named by test.Audience.PRODUCT, TestExecution, TestRunner.
  - testplan.NoUpstreamPlans.NONE (for compat.EnginePlanTexts / HarnessDoor plans) -- named by PlanningOptions 6-arg ctor, BodyDriver.
  - test.Audience.PRODUCT (anonymous; for compat.HarnessDoor/EngineProjectAudience) -- options NONE, edgeRun NONE, admitted identity.
  - testdoor.ExecuteOptions.NONE.
  - database.PlanStyle.PRODUCT / PlanStyle.PRODUCTS (Writers) -- named by name in 10 product sites: OutputPlan:103, PlanMaker:202,215,527, ProductStatements:467, Compiler:963,965, TypedQuery:219,263,279, TestDoor:111, ExecuteOptions:33 [R]. Compat sets PureText.EDGE_CONNECTION and HarnessText.HARNESS_CONNECTION (withWriters(HarnessText::writer)).
  - planner.StepAfterInlining.REFUSING (named in AGENTS.md; the sanctioned 5th seam).
  - server.LegendHttpServer.LITE (Mount) vs edge.EngineMount via ServiceLoader `--engine` [R]. Door-level; OWN (a door).
  - planner.PlanMaker.java:73 NO_TEST_KINDS (ProgramKinds lambda answering false) [R]. Product vs test runner, not compat: OWN.
  - testexec.HostRules.LITE -- referenced by nobody (dead) [R].
  - testexec.LiteHostForms.STRICT (one-constant enum, used by Equality) [I]. UNSURE.
  - compiler.spec.LiteCrossTypeRule vs CrossTypeRule.AS_WRITTEN (see cat 9).
- `== PlanStyle.PRODUCT` identity comparisons: none found in main code [R] (grep `== *PRODUCT`, `PRODUCT.equals`).

## Cat 7 -- statics, thread-locals, system properties, environment
Every read in main code [R]:
- compat/HarnessDoor.java:113 `System.getProperty(PROPERTY)` -- chooses the DOOR a harness runs at. SWITCH by who is asking, but in compat (the harness seam's one read).
- core/TypedQuery.java:299 `Boolean.getBoolean("legend.plan.roundtrip")` -- product planner round-trips the plan through JSON when set. UNSURE (a test switch in the product planning path).
- core/lowering/StampCensus.java:43 `LL_STAMP_COUNT` -- switches an invariant from THROW to print-and-continue in product lowering. SWITCH-shaped (test/measurement mode in product), not compat.
- core/builtin/DecisionProbe.java:79 `LL_SHADOW` -> ServiceLoader-installed probe (test-runner/src/test binds probe.Shadow); calls from builtin overloads/pick. Measurement; OWN-ish but a hook installed by env.
- core/diagnostics/Diagnostics.java:57 `-Dlegend.diagnostics` switchboard; readers: StatementOrigin:85 (sql-sizes), TestPlanner:215 (plan-json), BodyClass:747 (body-class, read by name). Prints only. OWN.
- core/diagnostics/Diagnostics.java:109 `LEGEND_LITE_DUMP_SQL`; test-runner/CanonWrapSql:296. Print only.
- core/planner/PlanAllocations.java:123, resolver/StoreResolver:735, resolver/Anchors:406 `LL_TMP_DEBUG` -- Anchors:406 RETURNS a different value (debug text) [I]; others print. Anchors:406 only suffixes an error message [R]. OWN.
- core/error/MappingResolutionException.java:32 `legend.mapping.trace`; compiler/spec/SpecCompiler.java:135 `legend.spec.trace`; Lowerer:3247 `LEGEND_LITE_CARRY_TRACE`; TemporalFrame:719,904,1331; Substitution:1435; NavMaterializer:1056,1086; ScanRelations:945,2526; InferenceKernel:1711; Typer:2072 `LL_TDG_DEBUG`; PureTestRunner:306,404, ServiceTestRunner:307 `LEGEND_LITE_STACKS`; TdsCompare:174 `LL_ORD_COUNT`; CompiledPureHostForms:36 `LL_TOL_COUNT`; StatementOrigin:86/Diagnostics:91,102 `legend.test.current`; Shadow:85-86. Trace/print only [I from grep context]. OWN.
- server/LegendHttpServer.java:637,676,684,692 PORT, LEGEND_LITE_BIND, _SOURCE_DIRS, _ALLOWED_ORIGINS. OWN (server config).
- Static mutable state: base/RunScope thread-locals (separation proof), base/Attribution LABEL, exec/SystemDatabase.CURRENT, PlanningObserver AtomicReference (server query log), Census/VerdictCensus/CanonicalDivergence counters, BareNames/NameResolver caches, Shadow ROWS. None carries a compat value into a product decision [R/I].
- ServiceLoader seams (bindings in META-INF/services): compat/test-harness binds testexecutionplan.ExtensionCodec -> compat.EdgeCodec (TestPlanJson.java:342-387 loads it); core/main/edge binds compiler.spec.edition.EditionRows -> edge.PureEditionRows, EngineEditionRows (the edition seam); core/main/edge_server binds server.MountProvider -> edge.EngineMount. The ExtensionCodec one: test-runner's plan JSON reader/writer behaves differently by what is on the class path. UNSURE (a codec, not a decision, but an invisible plug-in).

## Cat 1 -- nullables / option components as flags
- testplan.PlanningOptions.catalogPreloaded (boolean component, set only via ExecuteOptions.withCatalogPreloaded from PureTestRunner.java:149, itself set by the corpus harness spec/.../rcorpus/MinimalCorpus.java:346 `TestExecution.preloadCatalog`) [R]. Read at: planner/PlanMaker.java:438,463 (via ProgramKinds.catalogPreloaded() default method, planner/ProgramKinds.java:52), testplan/TestPlanner.java:203, BodyDriver.java:178,596. Product PLANNER branches on a harness setting. SWITCH (already a "live" row C40 in SystemOneEditionFinishLineTest; not seen by the hook guard).
- testplan.PlanningOptions.judges (Set<JudgeMode>), set by compat.HarnessDoor:273 and compat.EngineProjectAudience:54 to {HOST}; checked in PlanningOptions' constructor (refuses) [R]. SWITCH-by-door (refusal only; ruled L8).
- testplan.PlanningOptions.judgeMode: HarnessDoor picks BOTH (lite door) or HOST (pure/engine doors); TestPlanner.java:36,118,177; AssertVerdicts.java:418,1481 branch on it [R]. UNSURE (a product concept -- two judges -- but in practice the value a door chooses).
- testplan.PlanningOptions.style (PlanStyle): compat sets PureText.EDGE_CONNECTION (EngineProjectAudience:50) or HarnessText.HARNESS_CONNECTION (HarnessDoor:271). Product reads `style.dialect(type)` in 7 places (PlanStyle.java's own count). Data + the Writers hook; settings are data read by H2 [R]. Known hook (pending ruling).
- testexecutionplan.TestPlan.extensionsByStep (map only the edge fills; empty under NoEdge): TestRunner.java:157 (`isEmpty` -> refuse), :409 and :434 (`texts == null` -> refuse / systemStore skip), TestPlanJson.java:167 (`!isEmpty()` -> writes the key) [R]. SWITCH.
- core Compiler.parseSources(..., @Nullable BiConsumer parseWallSink, ...) Compiler.java:313-345: `parseWallSink == null ? throw : record-and-continue` [R]. Only callers are the corpus/spec harness tests (spec/.../rcorpus/MinimalCorpus.java:265-376, ManifestWorldCensusTest, Phase3bProbesTest) [R]. A nullable callback the harness alone supplies switches strict vs tolerant parsing in a product entry. SWITCH (harness).
- test.PureTestRunner.Result.refereeMatched: set from the `refereed(name, outcome)` listener callback when `"MATCH".equals(outcome)` (PureTestRunner.java:393-398) [R]; the outcome string is compat's (compat/SqlTextRuns.java:54 `rv.outcome().name()`). Product test runner carries and records a compat label. SWITCH (low: records, decides no verdict) -- also cat 2.
- testexecutionplan.AssertListener default `refereed(...)` and testexec.IsolatedRun.java:72,121 REFEREED event kind [R]: a product listener protocol with a member only the compat referee calls. UNSURE.
- testplan.HostSideBatching.java:159-201 `@Nullable Printed printed` (from a door-only variant) [R]. SWITCH (see cat 4).
- TypedQuery.bodyRewritten (TypedQuery.java:34,78) [R]: refuses inEdition after withBody. OWN (any rewrite, product's too).
- core TypedQuery.unchecked() (TypedQuery.java:73) [R]: public product API whose only caller is pct/src/test/.../PctPlanRoute.java:200 (and a core edge test). It retypes with CrossTypeRule.AS_WRITTEN (legend-pure's rule). SWITCH-shaped: a compat measurement entry in the product.
- core SpecCompiler.unchecked (SpecCompiler.java:84) = `new SpecCompiler(ctx, CrossTypeRule.AS_WRITTEN)` used by Compiler.lowerResolved (Compiler.java:946) and testplan/ProgramFacts.java:108 [R]. Picks legend-pure's cross-type rule outside the edition package. UNSURE (cat 9 too).
- planner.PlanAllocations.activityOrNone (PlanAllocations.java:117-131): `catch DialectCapability -> null` = "the activity records no SQL" [R]. Cat 8; OWN-by-database but the comment says "the engine-style render". UNSURE.

## Cat 2 -- labels / names compared to choose behaviour
- core compiler/element/type/PlatformTypes.java:614-628 ASSERT_EQUALS_DUAL_GOLDEN = legend-engine's test helper `meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible`, ASSERT_SAME_SQL; `isVerdictFunction` names them [R]. Used by test-runner/testplan/AssertVerdicts.java:183 and :388 to plan a dual-golden root as `assertEquals(upgraded, actual)` [R]. A legend-engine test-library FQN recognised by name in the product test runner (the build plan says this rewrite moves to the door). SWITCH.
- test-runner/testplan/DatabaseJudge.java:177,206 `name.equals("assertEq")`, `name.endsWith("Eq")` [R]. OWN (assert family by name) -- but name-suffix dispatch.
- test-runner/test/PureTestRunner.java:395 `"MATCH".equals(outcome)` (above). SWITCH (low).
- core planner/StepAfterInlining.java:59, test-runner/testplan/BodyClass.java:1070, GeneratedTestData.java:92, compiler/spec/GeneratorSplice.java:153,659: `"plan"/"generate"/"seedString".equals(g.flavor())` on TypedTestDataGen, flavour written by the type-checker from which native was called (GenerateTestDataChecker.java:57,89,106) [R]. OWN (program structure), stringly typed.
- core builtin/Comparisons.readByADoor / emptySideByPlace / asWrittenInPlace / doors() -- function-id predicates naming "a door" [R]; read after the type-checker in lowering/Lowerer.java:421, lowering/AsWritten.java:52, compiler/spec/edition/OutsideAStoreQuery.java:74,78, edition/OfTheDatabase.java:74. OWN by the edition design (edition-specific functions the typer writes); flag as UNSURE because the names say "door".
- core server/LegendHttpServer.java:603,655,621 `--engine NAME` -> ServiceLoader MountProvider whose engine() equals NAME [R]. OWN (a door's configuration).
- No product/test-runner comparison against "pct", "corpus", "harness", "legend-engine", "legend-pure" strings found [R] (KeyedPivot `_pct_ord` is a pivot alias, OWN).

## Cat 3 -- lists/maps/sets a door fills, tested for emptiness or membership
- TestPlan.extensionsByStep (above) [R]. SWITCH.
- TypedJudgedAtEdge.carried() `!j.carried().isEmpty()` TestPlanner.java:280 [R]. SWITCH.
- EdgeJudgedPlans.java:46-84 iterates `j.carried()`, `tr.isEmpty()` (table replace) [R]. Inside the door-only road.
- PlanningOptions.judges membership (above).

## Cat 6 -- function values compatibility passes in
- database.PlanStyle.Writers (functional interface): compat/HarnessText.java:43 `withWriters(HarnessText::writer)` [R]. Known hook, pending ruling.
- compat.Harness enum constructor lambdas `(door, query, runtime) -> query` and HarnessDoor's `UnaryOperator<TypedQuery> admitsBody/admitsQuery`, `Function<Throwable,String> words` [R]: compat-internal; reach product only through the hook objects (Audience.admitted, EdgeRun).
- Compiler.parseSources BiConsumer (above, harness-only).
- AssertVerdicts SpliceHook / rawHook BiFunction (AssertVerdicts.java:50-196) [R]: made by test-runner BodyDriver.spliceHook; no compat supplier. OWN.
- Lowerer withers (withFloatLiteralKind Supplier, withInstanceIds, withObjectIdentity...): no compat caller [R]. OWN.
- testplan.UpstreamPlans methods take a `Function<String, Optional<DatabaseDefinition>> lookup` supplied by test-runner SeedSqlForms.java [R]: product passes a function INTO the compat hook. OWN direction.
- core/edge's EdgeServer, TestDataRoutes lambdas: edge-internal [R].

## Cat 8 -- catches that change the road (read ~30 of 165 candidates; full list tools/catches.tsv)
- core planner/OpSeeds.java:245 `classOrNull`: LegendCompileException -> null; comment: "a corpus class whose property types the model does not carry (engine source referencing protocol classes)" [R]. A fallback for an upstream shape in the product planner's seeds. SWITCH-ish (upstream shape accommodated by catch); invariant-4 smell.
- core planner/PlanAllocations.java:120 DialectCapability -> null ("the engine-style render reaches a reduction its dialect cannot encode") [R]. UNSURE.
- core compiler/spec/UserCallInliner.java:939 NotImplementedException -> "the call stands" [R]. OWN (fallback by program shape).
- core resolver/GraphEmission.java:2603 NotImplementedException -> null; resolver/ClassSources.java:1064 wall deferred per key; resolver/InnerDemand.java:621 NotImplemented|LegendCompile -> null; lowering/Scalars.java:2680 ISE -> null; lowering/SeedableLets.java:44 probe [R]. OWN (program-shape fallbacks; invariant-4 smells, not who-asking).
- core Compiler.java:339 (harness-only sink, above) SWITCH; Compiler.java:1010,1023 walls map [R] OWN (tolerant API by design).
- test-runner testplan/HostSideBatching.java:90,122; VerdictBatch.java:526,686,729: DialectCapability -> each side its own statement ("the split rung") [R]. OWN-by-database (not who-asking); fallback.
- test-runner testplan/AssertVerdicts.java:95,797; DatabaseAsserts.java:302,495,536,558; HostAsserts.java:171,297,305,322,345,438,450: RuntimeException -> a planned raise at the assert's turn iff `Failures.atItsTurn(e)` (testexecutionplan/Failures.java:45: AssertFailed, DataError, or a CompileKind with atRun(), which encodes "upstream raises it at run") [R]. OWN by the user's ruling D (2026-11-21), but the criterion is upstream's behaviour encoded in product error codes. UNSURE.
- test-runner testplan/EdgeJudgedPlans.java:51 RuntimeException -> CarriedRead(null, failure), continue [R]. Inside the door-only road. SWITCH (cat 4).
- test-runner test/PureTestRunner.java:294,305 -> Result FAIL [R]. OWN.

## Cat 9 -- edition / grammar / door read after the type-checker
- core resolver/ClassSources.java:245-247, resolver/StoreResolver.java:3111, compiler/spec/UserCallInliner.java:211,295,361 call compiler.spec.edition.OutsideAStoreQuery (resolver = phase H, inliner = G½) [R]. That class reads EditionRules.puresOwn, Comparisons.asWrittenInPlace and `EditionRules.crossTypes(Edition.PURE)` (OutsideAStoreQuery.java:60). Edition-package code run AFTER the type-checker by the resolver and the inliner. SWITCH by the letter of "only the typer reads it" (the classes live in the edition package, but their callers are outside the type-checker).
- core planner/BodyPlanner.java:75 `withDatabaseSettled(n -> OfTheDatabase.settle(n, env::database, ...))` [R]: the planner calls the edition package (OfTheDatabase:74 checks AT_LEGEND_LITE_EQUAL_AS_WRITTEN_IN_PLACE). SWITCH by the letter (same reason).
- core lowering/Lowerer.java:421 `Comparisons.emptySideByPlace(call.callee().id())` -- legend-engine's equality recognised in lowering [R]. UNSURE (function identity, ruled design).
- core Compiler.lowerResolved / ProgramFacts via SpecCompiler.unchecked -> CrossTypeRule.AS_WRITTEN [R]. UNSURE.
- testexec.HostEquality (HostEquality.java:22-66): the plan's BodyFacts.equality STRING (the edition-chosen function id, TestPlanner.java:232-234) selects LITES / AS_WRITTEN / AS_WRITTEN_IN_PLACE; Equality.java:170,302 branch on `exactNumbersByValue()` [R]. A value the edition chose, carried in the plan, branched on in the test run. Ruled (item 12, P7) -- UNSURE; by the checklist's line 2 it is a flag "as data on a plan record".
- GrammarLevel: read only by the parser/door/ide and Compiler entry points (pre-typer) [R]. OWN.
- Compiler.compileFailures(model, edition) and LiteV1Planning.java:59 (Edition.LITE) [R]: the door choosing the edition. OWN (door).

## Late additions
- core planner/ProgramKinds.java (hook: product's PlanMaker.NO_TEST_KINDS vs test-runner's testplan.TestKinds) "what am I" defaults `ownsItsTarget()`, `catalogPreloaded()`, `answersAsATest()`, nullable `targetOf(...)`, `plannedAhead()` [R]. Branched on in the product planner PlanMaker.java:435,438,450,455,463,468,474,490,567,675,690,694,715 [R]. `answersAsATest` changes the ANSWER: a last-statement constant holding an empty value is answered as [0..1] with no row (ProductStatements.asATestAnswers, ProductStatements.java:300), and a handle is answered as an empty scalar instead of refused (PlanMaker.java:690-699). SWITCH by door (test door vs query door) inside the planner; `catalogPreloaded` is the corpus harness's (cat 1).
- core planner/PlanMaker.java:216 `decided.getClass() != dialect.getClass()` [R]: a class comparison of dialects; under the harness the dialect is compat.HarnessText's subclass of DuckDb/Postgres, so the comparison answers differently by who is asking (refuses a snapshot copy). SWITCH-shaped (cat 4/5), probably latent.
- core exec DatabaseSettings check (ExecutionPlan.DatabaseSettings, PlanJson.java:859-868, H2.settings): data from the door's connection (legend-engine's H2 MODE=LEGACY) verified at run [R]. OWN (connection data, A3(c)).

## Counts (items listed / of which judged SWITCH / UNSURE / OWN)
- Cat 1 nullables/options: 13 / 7 / 4 / 2
- Cat 2 labels/names: 6 / 2 / 1 / 3
- Cat 3 door-filled lists: 4 / 3 / 0 / 1
- Cat 4 instanceof on door-only variants: 16 / 15 / 0 / 1
- Cat 5 what-am-I / named objects: 4 call sites of Edge.records() + ProgramKinds (13 reads) + PlanMaker getClass, all SWITCH; 13 singletons listed (1 dead: HostRules.LITE)
- Cat 6 function values: 7 / 1 harness-only (dup of cat 1) + 1 known hook / 0 / 5
- Cat 7 env/props/statics: ~30 reads / 1 (compat's own door property) + 1 SWITCH-shaped (LL_STAMP_COUNT) / 2 / rest OWN (trace/print)
- Cat 8 catches: 165 candidates (tools/catches.tsv), ~30 read: 3 SWITCH-ish / 2 groups UNSURE (atItsTurn, 13 sites) / ~14 OWN
- Cat 9 edition after the typer: 8 / 6 sites SWITCH by the letter / 4 UNSURE / 2 OWN

## Ten worst
1. ProgramKinds.answersAsATest (+ ownsItsTarget, targetOf) read 13 times in product PlanMaker; changes an answer by door.
2. PlanningOptions.catalogPreloaded: the corpus harness's setting read by the product planner (PlanMaker:438,463).
3. OrderView.java:149 TypedPrinted -> DEFINED: a door-written node changes the product compiler's order judgement.
4. Edge.records() x4 + TestPlan.extensionsByStep emptiness/null x4 in TestDoor/TestRunner.
5. legend-engine's assertEqualsH2Compatible recognised by FQN in PlatformTypes and AssertVerdicts:183,388.
6. compiler.spec.edition code (OutsideAStoreQuery, OfTheDatabase, Edition.PURE) invoked from resolver, inliner and planner.
7. Compiler.parseSources nullable sink: strict vs tolerant parse, harness-only.
8. TypedQuery.unchecked / SpecCompiler.unchecked: legend-pure's cross-type rule outside the edition package; unchecked() public for PCT alone.
9. TypedJudgedAtEdge handled by name in product/test-runner: StatementEffects:137, AssertVerdicts:310,739 (a second planning road), TestPlanner:280.
10. BodyFacts.equality string -> HostEquality.exactNumbersByValue in the host judge (edition carried as plan data).
