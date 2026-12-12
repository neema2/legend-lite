"""THE EDGE'S TESTS (Phase 7's build half, 2026-11-17): the core test files that reach an edge class (com.legend.edge),
compiled in core_edge_tests_lib against the edge; core_tests_lib, the product's tests, compiles without it, so a product
test cannot reach the edge (Bazel's strict deps; ArchitectureTest.productTestsReachNoEdge reads this list too). A file
joins only when it tests the edge's own behaviour.

Measured at the split (2026-11-17, A5): test cases per family before (f-guards e422d7035) and after, each target
green -- host 6335 = 5429 product + 906 edge; judges 9788 = 8168 + 1620; the h2 lane 2322 = 1956 + 366; the sqlite
lane 2322 = 1956 + 366; guardrails 208 = 61 + 147. Nothing runs twice, nothing dropped."""

EDGE_TEST_SRCS = [
    "src/test/java/com/legend/ArchitectureTest.java",
    # the core rule's planted reach of the test door (step 9's S6, 2026-11-30): it names the test runner, so it compiles here
    "src/test/java/com/legend/PlantedTestMachineryReach.java",
    "src/test/java/com/legend/AuditRound3Test.java",
    "src/test/java/com/legend/CellTextDirectTest.java",
    # (the guards whose evidence spans the core, the test runner and compatibility -- GuardNamesExistTest,
    # UpstreamBranchesTest, HookRulingsAgreeTest, OpenClassMembersTest, OpenLineMarkedTest, PlanStyleSurfaceTest,
    # ServiceLoaderSitesTest, SqlFnSortedTest, HookLambdasTest, ProductFormsUseTheirArgumentsTest, EdgeOnlyDataTest and
    # the rest of the boundary's guards -- are compatibility's system guards since step 9's S6, count 8, 2026-11-30:
    # //compatibility/test-runner:guardrails, which reads every module's jars, as :guardrails_edge did)
    # the presentation program's guards, report-only from S0 (2026-11-18): G6, today's mode branches counted; G1, the
    # text-producing MIR the edge builds or reaches
    "src/test/java/com/legend/OnePlanGuardTest.java",
    # the one-edition program's E-1 (2026-12-01): every read of the edition after the type-checker, counted; it reads
    # the style's kinds off the edge's PlanStyleFacets, so it compiles here
    "src/test/java/com/legend/EditionReadsLedgerTest.java",
    # the one-edition program's L1 (2026-12-02): the finish line (every census mechanism live or gone as pinned, the
    # count still to leave shrink-only, no edition in a plan, the hooks' implementations closed; it reads the style's
    # kinds off the edge's PlanStyleFacets, so it compiles here) and the door's inputs' closed registry
    "src/test/java/com/legend/OneEditionFinishLineTest.java",
    "src/test/java/com/legend/DoorInputsRegistryTest.java",
    # P3 (the one-edition program's proof, 2026-12-02): legend-pure's and legend-engine's editions as the edge's rows
    "src/test/java/com/legend/edge/EditionRowsTest.java",
    # L4 (2026-12-02, census C08): the texts only legend-pure writes, admitted by the code's edition
    "src/test/java/com/legend/edge/PureOnlyTextsEditionTest.java",
    # build 3 of the one-edition program's commit Y (2026-12-04, RULED by the user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays)): legend-engine's plan handle,
    # admitted by the code's edition -- refused in lite's, admitted in legend-pure's and legend-engine's, whose rows
    # come with the edge
    "src/test/java/com/legend/edge/PlanHandleEditionTest.java",
    # P4 (the one-edition program's proof, 2026-12-02): code of two editions typed together
    "src/test/java/com/legend/edge/EditionMixingTest.java",
    # legend-engine's toOne() of nothing inside a store query is NULL, in the query and in model code (B1a, 2026-12-06)
    "src/test/java/com/legend/edge/EngineToOneOfNothingTest.java",
    # a function body's rows named by its code as written, the same in every edition (2026-12-07, the door-parity
    # lanes' move on #159): it types in legend-engine's edition, whose rows the edge installs
    "src/test/java/com/legend/resolver/FunctionBodyScopeIdTest.java",
    # the proof's open checks (2026-12-02)
    "src/test/java/com/legend/edge/ProofChecksTest.java",
    # the edge's package a boundary: no dotless prefix check, no edge class in a product jar (the GUARD stream, C.14)
    "src/test/java/com/legend/EdgePackageBoundaryTest.java",
    # the planted product class and edge caller of EdgeOnlyMembersTest (compatibility's system guards since step 9's S6,
    # count 8): planted classes stay where the classes they stand for are
    "src/test/java/com/legend/PlantedEdgeOnlyApi.java",
    # (EngineProjectAudienceTest, PrintedSidesTest, UpstreamPrintsTest and EngineSubstitutesTest: their classes'
    # tests, compatibility/test-runner's since step 9's S7, 2026-11-30 -- //compatibility/test-runner:tests)
    "src/test/java/com/legend/edge/PlantedEdgeOnlyCaller.java",
    # K2's shipped-artifact roots (2026-11-18): it reads the genqueries guardrails_edge declares
    "src/test/java/com/legend/ShippedArtifactRootsTest.java",
    # the build answers ShippedArtifactRootsTest reads (step 9's S6, count 8, 2026-11-30: EdgeSeparationTest's helper
    # until that guard went to compatibility's system guards)
    "src/test/java/com/legend/BuildAnswers.java",
    # the comment-stripped code of a Java source, the core's EdgePackageBoundaryTest's and compatibility's
    # OpenLineMarkedTest's (step 9's S6, count 8, 2026-11-30: OpenLineMarkedTest's own until it moved)
    "src/test/java/com/legend/JavaText.java",
    # the planted class the core's edge rule must refuse, naming the core's edge (step 9's S6, count 8, 2026-11-30:
    # compatibility's for one commit, while it named the harness's CompatEdge)
    "src/test/java/com/legend/planner/PlantedEdgeReach.java",
    # EdgeOnlyDataTest's planted shapes (J28's and J31's), a product-package node and its edge maker (the guard is
    # compatibility's system guards' since step 9's S6, count 8)
    "src/test/java/com/legend/sql/PlantedEdgeOnlyMir.java",
    # L-B's planted rewriter (2026-11-18, train 18): a read to decide is a use, a read to rebuild a copy
    "src/test/java/com/legend/sql/PlantedDecidingRewriter.java",
    "src/test/java/com/legend/edge/PlantedEdgeOnlyMirMaker.java",
    # the edge's extension records walked as data (census C2, 2026-11-17: the appeals moved to com.legend.edge)
    # the judges' strict JSON and the edge's test-body door cleaning the two goldens json-simple read past (register
    # S144; until 2026-11-24, B3 step 2, upstream's JSON grammar, the edge's form of JsonGrammar, census C1)
    # the edge's refusal of a non-constant text side, recorded by its kind (train 17, 2026-11-18: NotAConstant moved to
    # com.legend.edge, raised by its text collector)
    # census C1's K14 (the orchestrator, 2026-11-17): upstream's behaviour tested on the edge's door
    # G10 (2026-11-17): an assert whose sides both raise, under the compatibility rules on the edge's door too
    # census C1 (2026-11-17): a run whose style and hook disagree, refused by name
    "src/test/java/com/legend/ReferenceIntegrityTest.java",
    "src/test/java/com/legend/ResultWritersTest.java",
    "src/test/java/com/legend/edge/EngineSpansTest.java",
    # legend-pure's text of a relation in Java, each rule at the pinned sources' examples (stage B's B2b S1, 2026-11-24)
    "src/test/java/com/legend/edge/PureRelationTextTest.java",
    # a program's final toString/toCSV of a relation lifted at the doors (stage B's B2b S2, 2026-11-24)
    "src/test/java/com/legend/edge/PrintedRelationsTest.java",
    # a test's walk over legend-engine's result JSON, its closed list pinned (step 8's part B, B8a, 2026-11-30)
    "src/test/java/com/legend/edge/JsonWalkTest.java",
    # the tail of a lifted print, its closed set pinned (the edition program's step 8, 2026-11-26)
    "src/test/java/com/legend/edge/PrintTailTest.java",
    # a String property read through a join from an INT column, planned in each edition at the edge's connection (the
    # honest-verdicts build's confirming audit, S4, 2026-12-05; RULINGS item 17)
    "src/test/java/com/legend/edge/DeclaredTextEditionsTest.java",
    # a DateTime's text inside a store query at legend-engine's door, a literal's too (step 8, 2026-11-26)
    "src/test/java/com/legend/edge/EngineDateTimeTextRowTest.java",
    # a Float's text inside a store query at legend-engine's door, a row of its table (step 8, 2026-11-26)
    "src/test/java/com/legend/edge/EngineFloatTextRowTest.java",
    # each member of the tail against lite's own SQL for the same call, on every lane
    "src/test/java/com/legend/integration/PrintTailParityTest.java",
    # a DateTime's text inside a store query at legend-engine's door, run on every lane (step 8, 2026-11-26)
    "src/test/java/com/legend/integration/EngineDateTimeTextTest.java",
    # the net under the harness's H2 sessions (the audit's J22, 2026-11-17)
    "src/test/java/com/legend/edge/EdgeH2SessionTest.java",
    # a value as written at legend-pure's door (piece 2A's audit, the orchestrator, 2026-12-06)
    "src/test/java/com/legend/edge/AnyCastAtPuresDoorH2Test.java",
    # a plan's envelope read by place: exempt only for a relation or TDS query (piece 2A's second audit, 2026-12-06)
    "src/test/java/com/legend/edge/PlanEnvelopeOrderH2Test.java",
    # a dynamic pivot's text refused where the edge would compose it (J40, 2026-11-18)
    "src/test/java/com/legend/edge/DynamicPivotTextRefusalTest.java",
    "src/test/java/com/legend/edge/PresenterTest.java",
    "src/test/java/com/legend/edge/PureComparisonsTest.java",
    "src/test/java/com/legend/edge/EngineTablePlacementTest.java",
    # legend-engine's keys of a graph's JSON, re-spelled at its door from the call as Pure writes it (census C06 of the
    # one-edition program, 2026-12-03; integration.GraphKeyTextTest until then, the plan style's two spellings)
    "src/test/java/com/legend/edge/PresenterGraphKeysTest.java",
    # where equal numbers of different types land, at lite's door, legend-pure's and legend-engine's (the edition
    # program's step 6, slice 6.2, 2026-11-26)
    "src/test/java/com/legend/edge/PureMeaningEngineTest.java",
    # the edge's words of a raise site from its record (stage B's B1, 2026-11-20)
    "src/test/java/com/legend/edge/PureMessagesWordedTest.java",
    # a failure's words from its record, planned or live (stage B's B1, 2026-11-20)
    "src/test/java/com/legend/edge/PureDatesArrowTest.java",
    "src/test/java/com/legend/exec/InterimEdgeSitesTest.java",
    "src/test/java/com/legend/exec/SeamBenchmark.java",
    "src/test/java/com/legend/exec/SeamBenchmarkDuckDbTest.java",
    "src/test/java/com/legend/exec/SeamBenchmarkH2Test.java",
    "src/test/java/com/legend/integration/CsvJsonColumnTest.java",
    "src/test/java/com/legend/integration/DataReleaseTest.java",
    "src/test/java/com/legend/integration/EmbeddedDataKindsTest.java",
    "src/test/java/com/legend/integration/FloatLiteralKindTest.java",
    "src/test/java/com/legend/integration/FloatTextTest.java",
    # legend-pure's text of a relation in Java against the edge's SQL text, carrier by carrier, on each lane (stage B's
    # B2b S1, 2026-11-24)
    "src/test/java/com/legend/integration/PureRelationTextParityTest.java",
    "src/test/java/com/legend/integration/JoinedTextTest.java",
    # the edge golden net's missing cases, EDGE-1 to EDGE-3 on DuckDB and H2 under both edge styles (S0 of the
    # presentation program, 2026-11-18)
    "src/test/java/com/legend/integration/PureOnlyTextTest.java",
    "src/test/java/com/legend/integration/RelationToOneGuardTest.java",
    "src/test/java/com/legend/integration/RenderCsvIntegrationTest.java",
    "src/test/java/com/legend/integration/TextPlanSourceTest.java",
    "src/test/java/com/legend/integration/TypeInferenceIntegrationTest.java",
    "src/test/java/com/legend/integration/WritePlansH2Test.java",
    # the engine execute()'s values root, the edge's fold beside the product's array (the audit's J3, 2026-11-17)
    "src/test/java/com/legend/lowering/ReadThroughExecuteValuesTest.java",
    "src/test/java/com/legend/lowering/AggOrderNullPlacementTest.java",
    "src/test/java/com/legend/lowering/OptionalCollectionNullDropTest.java",
    "src/test/java/com/legend/plan/RelationTypeJsonTest.java",
    "src/test/java/com/legend/planner/BoundaryLiteExportsTest.java",
    "src/test/java/com/legend/planner/BoundaryRequestsAreClosedTest.java",
    "src/test/java/com/legend/planner/DuckDbOutputPlanTest.java",
    "src/test/java/com/legend/planner/DuckDbSnapCopyTest.java",
    "src/test/java/com/legend/planner/HostOperationsTakeNoSqlTest.java",
    "src/test/java/com/legend/planner/PlantedBoundary.java",
    # the repointed V3 and S144 rules' planted violator (the edge audit's K16, 2026-11-17)
    # the CODE guard reads the sql package (the edge audit's K16, 2026-11-17): its planted reads, arm and dispatch
    "src/test/java/com/legend/sql/PlantedSqlReach.java",
    "src/test/java/com/legend/sql/dialect/PlantedSqlRendererArm.java",
    "src/test/java/com/legend/sql/dialect/PlantedRendererNest.java",
    # review F of the guard line (2026-11-18, SHOULD 1): a varargs or array keeper, an ordinal or a name kept; one shape
    # a class, and the number or the name handed to a keeper (the review of the guard line, G, SHOULD 1, 2026-11-18)
    "src/test/java/com/legend/sql/dialect/PlantedLaunderVarargs.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderArrayKeeper.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderOrdinal.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderName.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderOrdinalHanded.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderNameHanded.java",
    "src/test/java/com/legend/sql/dialect/PlantedRendererByInterface.java",
    "src/test/java/com/legend/sql/dialect/PlantedWordedRaise.java",
    "src/test/java/com/legend/sql/dialect/PlantedBoundRaise.java",
    "src/test/java/com/legend/sql/dialect/PlantedDialectBase.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderReturn.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderLambda.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderBuild.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderField.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderArray.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderAdd.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderThrow.java",
    "src/test/java/com/legend/sql/dialect/PlantedLaunderSetter.java",
    "src/test/java/com/legend/sql/PlantedSqlSwitch.java",
    "src/test/java/com/legend/sql/PlantedSqlSwitchNamed.java",
    "src/test/java/com/legend/planner/PlantedRendererHide.java",
    "src/test/java/com/legend/planner/ProductStatementsTest.java",
    "src/test/java/com/legend/planner/QueryDoorTest.java",
    "src/test/java/com/legend/planner/SnapCopyTransactionTest.java",
    "src/test/java/com/legend/server/ConnectionLeaseTest.java",
    "src/test/java/com/legend/server/CreateClassTest.java",
    "src/test/java/com/legend/server/EdgeServerTest.java",
    "src/test/java/com/legend/server/ServerBootTest.java",
    "src/test/java/com/legend/server/EngineAnswerRefusedBeforeTheRunTest.java",
    "src/test/java/com/legend/server/LegendHttpServerIntegrationTest.java",
    # the serving path's step 0 (2026-12-12): legend-engine's routes, the edge's module, called with no socket and over
    # one, the same answers
    "src/test/java/com/legend/server/EngineRoutesNoSocketTest.java",
    "src/test/java/com/legend/server/PureV1EdgeGoldenTest.java",
    # legend-engine's API door types its queries in its edition (the audit of build 4 of the one-edition program, fix 1,
    # 2026-12-04)
    "src/test/java/com/legend/edge/EngineComparisonsEditionTest.java",
    # the SQL text a legend-engine request asks for, after A2 (the compatibility program's stage A, 2026-11-19)
    "src/test/java/com/legend/server/PureV1SqlTextTest.java",
    "src/test/java/com/legend/server/PureV1HttpTest.java",
    "src/test/java/com/legend/server/SavedQueriesTest.java",
    # both doors' JSON answers streamed over HTTP (#171's step 1, 2026-12-11): legend-engine's execute is the edge's
    "src/test/java/com/legend/server/StreamedJsonTest.java",
    # the serving path's step 5 (2026-12-12): legend-engine's JSON answer in the capped heap, the edge's module mounted;
    # it runs in //core:arrow_scorecard_heap_test beside lite's (tagged perf, so in no package's suite)
    "src/test/java/com/legend/server/EngineJsonHeapTest.java",
    "src/test/java/com/legend/server/TestDataRoutesTest.java",
    "src/test/java/com/legend/sql/dialect/BinaryCollateTest.java",
    "src/test/java/com/legend/sql/dialect/BoundaryRequestFieldsFuzzTest.java",
    "src/test/java/com/legend/sql/dialect/CapabilityMatrix.java",
    # (PureAssertsTest: core's lane since 2026-11-21, item 3's S2 -- legend-pure's words, edge.EdgePureWords, went;
    # it pins the product judge's decisions and the catalog's sentences)
    "src/test/java/com/legend/sql/dialect/CapabilityReach.java",
    "src/test/java/com/legend/sql/dialect/CatalogGridTest.java",
    "src/test/java/com/legend/sql/dialect/DialectVocabularyTest.java",
    "src/test/java/com/legend/sql/dialect/EngineSeedRowTest.java",
    "src/test/java/com/legend/sql/dialect/IdentifierEscapingTest.java",
    # LegacyTextTest.java (legend-engine's legacy text of windows and aggregates) went 2026-11-19 with the printers (A2)
    "src/test/java/com/legend/sql/dialect/PreQuotedNamesTest.java",
    "src/test/java/com/legend/sql/dialect/RaiseTextTest.java",
    "src/test/java/com/legend/sql/dialect/SchemaDdlTextTest.java",
    "src/test/java/com/legend/sql/dialect/SqlWriterTest.java",
    "src/test/java/com/legend/sql/dialect/StoreWritesTest.java",
    "src/test/java/com/legend/sql/dialect/StoredReadsTest.java",
    "src/test/java/com/legend/sql/dialect/TempTableAsTest.java",
    "src/test/java/com/legend/sql/dialect/TranslateTest.java",
    "src/test/java/com/legend/sql/dialect/UpstreamProtocolFieldsTest.java",
    "src/test/java/com/legend/testdatagen/GeneratorSpliceTest.java",
    "src/test/java/com/legend/testdatagen/TestDataPlannerTest.java",
    "src/test/java/com/legend/testing/LaneFloorTest.java",
    "src/test/java/com/legend/testing/EdgeDoors.java",
    # a host's planted edge reach (the GUARD stream's C.5 review, 2026-11-17): it names an edge type
    "src/test/java/planner/PlantedHostEdgeReach.java",
    # (JudgingRulesReachTest and its planted violators: deleted 2026-11-18, train 17, with the judging rules)
]

# a file whose class is not its name
_CLASS_OF = {
    "src/test/java/com/legend/integration/JoinedTextTest.java": "com.legend.integration.CellTextsTest",
}

def edge_test_classes(packages = None, root_besides = None):
    """The edge's test classes (each EDGE_TEST_SRCS file named *Test), as --select-class arguments: those in
    `packages` (com.legend.<p>, its subpackages included) and, with `root_besides`, the root target's (com.legend less
    the packages `root_besides` lists, as core_tests_root selects); every one when
    `packages` is None. The edge's test targets select them by class, so a product test never runs there twice and
    the product's test targets, which carry no edge library, never see one (F's census line A5, 2026-11-17)."""
    out = []
    names = [_CLASS_OF.get(src, src[len("src/test/java/"):-len(".java")].replace("/", ".")) for src in EDGE_TEST_SRCS]
    for name in names:
        if not name.endswith("Test"):
            continue
        parts = name[len("com.legend."):].split(".")
        top = parts[0] if len(parts) > 1 else None
        if packages != None and not (top in packages or (root_besides != None and top not in root_besides)):
            continue
        out.append("--select-class=" + name)
    return out

def product_tests_closure(name, extra = []):
    """THE PRODUCT'S TEST TARGETS' CLOSURE (F's census line A5, the orchestrator's word of 2026-11-17: "provable"
    means the product's tests build and pass with no edge target in their closure): every testonly java_test and
    java_binary of this package not tagged "edge_test", and `extra`, with all they reach -- a genquery
    //tools/deps:edge_separation_closure_test meets with the edge's targets. Call it last in the BUILD file, so every
    target is seen: a new product test target is covered without a list to keep."""
    targets = sorted([
        "//core:" + r["name"]
        for r in native.existing_rules().values()
        if (r["kind"] == "java_test" or (r["kind"] == "java_binary" and r.get("testonly"))) and
           "edge_test" not in r.get("tags", [])
    ] + extra)
    native.genquery(
        name = name,
        testonly = True,
        expression = "deps(set(%s))" % " ".join(targets),
        opts = ["--noimplicit_deps"],
        scope = targets,
        visibility = ["//tools/deps:__pkg__"],
    )
