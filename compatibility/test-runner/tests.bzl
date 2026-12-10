# Copyright 2026 Legend Contributors
# SPDX-License-Identifier: Apache-2.0

"""The tests of compatibility/test-runner (step 9, 2026-11-30): the four of its own classes' tests (S7) and the edge's
tests that run a test body through the test door (the audit of S6 to S10's finding 2: core's edge tests until then,
moved here so the core's tests compile without the test runner). Each is selected by class, as the core's edge tests
are, so a test of another library on the classpath (the core's, the test runner's) never runs here twice."""

# the tags a plain run leaves out, as the core's test targets do (core/BUILD.bazel, _CORE_TEST_EXCLUDED_TAGS): the stress
# suites are their own gate, below
COMPAT_EXCLUDED_TAGS = ["benchmark", "census", "differential", "guardrail", "stress", "arrow"]

COMPAT_TEST_SRCS = [
    "src/test/java/com/legend/AssertErrorNativeTest.java",
    "src/test/java/com/legend/AssertVerdictSpliceTest.java",
    "src/test/java/com/legend/DecimalKindsTest.java",
    "src/test/java/com/legend/RelationCountAssertsEdgeTest.java",
    "src/test/java/com/legend/compiler/spec/MultiplicityStrictnessEdgeTest.java",
    "src/test/java/com/legend/compat/EngineJavaPartTest.java",
    "src/test/java/com/legend/compat/EngineProjectAudienceTest.java",
    # the host judge implements every equality the type-checker can choose (P7, reworked in L3, 2026-12-02)
    "src/test/java/com/legend/compat/HostEqualityTest.java",
    # an edge's hearing opens on a plan the host judge planned alone (the one-seam program's build C, 2026-12-04)
    "src/test/java/com/legend/compat/HostJudgeAloneTest.java",
    # each door's admit types its code in its door's edition (build 4 of the one-edition program, 2026-12-04, its audit's
    # fix 1: the planner's check that a body was typed in its style's edition went with build 4)
    "src/test/java/com/legend/edge/DoorEditionsTest.java",
    "src/test/java/com/legend/edge/EngineSubstitutesTest.java",
    "src/test/java/com/legend/edge/EngineTestsStyleTest.java",
    "src/test/java/com/legend/compat/PrintedSidesTest.java",
    # the printed sides' JSON walk (part B's B8, 2026-11-30: the core's edge JsonWalkTest's cases over compat.PrintedSides,
    # split off 2026-12-01, the merge of step 9 into part B)
    "src/test/java/com/legend/compat/JsonWalkSidesTest.java",
    "src/test/java/com/legend/compat/UpstreamPrintsTest.java",
    # legend-engine's deprecated toDDL texts at the door's input (build 3 of the one-edition program, its audit's F7, 2026-12-04)
    "src/test/java/com/legend/compat/UpstreamDdlTextsTest.java",
    "src/test/java/com/legend/edge/FrameBoundaryTest.java",
    "src/test/java/com/legend/edge/UpstreamTiesTest.java",
    "src/test/java/com/legend/exec/ExecuteInDbDuckDbEdgeTest.java",
    "src/test/java/com/legend/exec/ExecutionTraceTest.java",
    "src/test/java/com/legend/exec/TaggedListEdgeTest.java",
    "src/test/java/com/legend/integration/CatalogTurnFailureTest.java",
    "src/test/java/com/legend/integration/DataDeliveryMatrixTest.java",
    # the harness's styles' facets and spelling hooks (step 9's S6, count 8, 2026-11-30: core's edge tests until then;
    # they ran HarnessText, compatibility's, until the setup-SQL build, 2026-12-05)
    "src/test/java/com/legend/integration/EdgeSpellingHookTest.java",
    # a plan handle where legend-engine's executionPlan types: the planner's own refusals (build 3's second audit, 2026-12-04)
    "src/test/java/com/legend/integration/PlanHandleAtACompatibilityDoorTest.java",
    "src/test/java/com/legend/PlanStyleFacetsTest.java",
    "src/test/java/com/legend/integration/DeclaredQuotedTableH2Test.java",
    "src/test/java/com/legend/integration/EdgeCasesGoldenTest.java",
    "src/test/java/com/legend/integration/EdgeLiveSourceTest.java",
    "src/test/java/com/legend/integration/EdgeRefereeLoadTest.java",
    "src/test/java/com/legend/integration/EmbeddedDataKindsServiceTest.java",
    "src/test/java/com/legend/integration/RelationToOneGuardEdgeTest.java",
    "src/test/java/com/legend/integration/ServiceTestProvisionKeyTest.java",
    "src/test/java/com/legend/integration/ServiceTestUnjudgedAssertionTest.java",
    # a service's test opens the database legend-engine's style declares (F09, the one-edition program's L4, 2026-12-03)
    "src/test/java/com/legend/integration/ServiceSessions.java",
    # the stress corpus on Deephaven (docs/DEEPHAVEN_TRADER_DEMOS_2026_10_24.md, task 15): core's until main's merge into
    # the Deephaven branch (2026-12-10), here beside the stress suites whose judge it uses
    "src/test/java/com/legend/integration/StressOnDeephaven.java",
    "src/test/java/com/legend/integration/StressServiceSuitesH2Test.java",
    "src/test/java/com/legend/integration/StressServiceSuitesTest.java",
    "src/test/java/com/legend/integration/StressSuites.java",
    "src/test/java/com/legend/integration/StressTool.java",
    "src/test/java/com/legend/lowering/ToOneLaneEdgeTest.java",
    "src/test/java/com/legend/planner/ProductStatementsEdgeTest.java",
    "src/test/java/com/legend/server/CreateClassServiceTest.java",
    "src/test/java/com/legend/server/PureV1ApiTest.java",
    "src/test/java/com/legend/testdatagen/GeneratedTestDataPrintingTest.java",
    "src/test/java/com/legend/testdatagen/GeneratedTestDataProgramTest.java",
    "src/test/java/com/legend/testexec/EqualityCompatEdgeTest.java",
    "src/test/java/com/legend/testexec/MixedRunRefusalTest.java",
    "src/test/java/com/legend/testexec/PlannedFailureWordsTest.java",
    "src/test/java/com/legend/testing/EdgeProgram.java",
    "src/test/java/com/legend/testplan/BodyRouterParityTest.java",
    "src/test/java/com/legend/testplan/DatabaseHalfDe5Test.java",
    # ElementConsumptionTest's plan-handle checks in legend-pure's edition (build 3's second audit, item 5, 2026-12-04)
    "src/test/java/com/legend/testplan/ElementConsumptionEditionTest.java",
    "src/test/java/com/legend/testplan/ExecEnvCatalogTest.java",
    "src/test/java/com/legend/testplan/FailureKindsTest.java",
    "src/test/java/com/legend/testplan/HostSideOrderTest.java",
    "src/test/java/com/legend/testplan/JudgeJsonTest.java",
    "src/test/java/com/legend/testplan/NumberKindsEdgeTest.java",
    "src/test/java/com/legend/testplan/RenderedTextEdgeTest.java",
    "src/test/java/com/legend/testplan/TestPlanJsonRoundTripTest.java",
]

def compat_test_classes(packages = None):
    """The classes of COMPAT_TEST_SRCS named *Test, as --select-class arguments: those in `packages`
    (com.legend.<p>) when given, every one otherwise."""
    out = []
    for src in COMPAT_TEST_SRCS:
        name = src[len("src/test/java/"):-len(".java")].replace("/", ".")
        if not name.endswith("Test"):
            continue
        parts = name[len("com.legend."):].split(".")
        top = parts[0] if len(parts) > 1 else None
        if packages != None and top not in packages:
            continue
        out.append("--select-class=" + name)
    return out

# COMPATIBILITY'S SYSTEM GUARDS (step 9's S6, count 8, 2026-11-30): the guards whose evidence spans the core, the test
# runner and compatibility -- who reads a piece of the core, who implements a hook, who calls a planner's entry, what a
# jar of any module holds. They were the core's edge guards (//core:guardrails_edge); here they read every module's jars,
# as they did there, so nothing is read less, and the core's own guards compile and run without the other two folders.
# With them: the planted classes that name compatibility's classes.
COMPAT_GUARD_SRCS = [
    # every test source here is a target's (2026-11-30, the audit of step 9's S11, M1)
    "src/test/java/com/legend/CompatTestsHaveATargetTest.java",
    "src/test/java/com/legend/CoreContractLedgerTest.java",
    "src/test/java/com/legend/EdgeOnlyDataTest.java",
    "src/test/java/com/legend/EdgeOnlyMembersTest.java",
    "src/test/java/com/legend/EdgeSeparationTest.java",
    "src/test/java/com/legend/GuardNamesExistTest.java",
    "src/test/java/com/legend/HookLambdasTest.java",
    "src/test/java/com/legend/HookRulingTest.java",
    "src/test/java/com/legend/HookRulingsAgreeTest.java",
    "src/test/java/com/legend/OpenClassMembersTest.java",
    "src/test/java/com/legend/OpenLineMarkedTest.java",
    "src/test/java/com/legend/PlanTypesAreDataTest.java",
    "src/test/java/com/legend/PlannerSurfaceTest.java",
    "src/test/java/com/legend/ProductFormsUseTheirArgumentsTest.java",
    "src/test/java/com/legend/ServiceLoaderSitesTest.java",
    "src/test/java/com/legend/SqlFnSortedTest.java",
    "src/test/java/com/legend/SystemArchitectureTest.java",
    # the core's source guards over the whole system: the rows that named the test runner's and compatibility's files,
    # moved here (step 9's S6, count 8, 2026-11-30); each subclasses its core guard and inherits its checks
    "src/test/java/com/legend/SystemCodeShapeGuardrailTest.java",
    "src/test/java/com/legend/SystemComparisonDoorReadsRatchetTest.java",
    "src/test/java/com/legend/SystemCompatSpellingGuardTest.java",
    # (listed 2026-11-30, the audit of step 9's S11, M1: written with count 8 and named by no target until then)
    "src/test/java/com/legend/SystemDanglingStateGuardTest.java",
    "src/test/java/com/legend/SystemDatabaseOwners.java",
    "src/test/java/com/legend/SystemDialectLeakRatchetTest.java",
    "src/test/java/com/legend/SystemDialectOwnerExclusivityTest.java",
    "src/test/java/com/legend/SystemDialectBoundaryTest.java",
    # the one-edition program's E-1 (2026-12-01): the edition's reads after the type-checker, over every module's jars
    "src/test/java/com/legend/SystemEditionReadsLedgerTest.java",
    # the one-edition program's L1 (2026-12-02): the finish line and the door's inputs' registry, over every module's
    # jars, and the harness's properties over its sources (:harness_sources)
    "src/test/java/com/legend/SystemOneEditionFinishLineTest.java",
    "src/test/java/com/legend/SystemDoorInputsRegistryTest.java",
    "src/test/java/com/legend/SystemErrorShapeGuardrailTest.java",
    "src/test/java/com/legend/SystemFixtureWriteCensusTest.java",
    "src/test/java/com/legend/SystemHarnessDisciplineTest.java",
    "src/test/java/com/legend/SystemJavaEvalLedgerTest.java",
    "src/test/java/com/legend/SystemLiteralJoinCensusTest.java",
    "src/test/java/com/legend/SystemOneEqualityGuardTest.java",
    "src/test/java/com/legend/SystemParkedWorkLedgerTest.java",
    "src/test/java/com/legend/SystemRawSqlLedgerTest.java",
    "src/test/java/com/legend/SystemSqlTextRatchetTest.java",
    "src/test/java/com/legend/SystemTerminalRowsFrozenTest.java",
    "src/test/java/com/legend/SystemTestLaneOrderGuardrailTest.java",
    "src/test/java/com/legend/SystemWriterCarriageGuardTest.java",
    # (SystemNativeCallStampGuardTest and core's NativeCallStampGuardTest: gone 2026-12-02 with their subject, the
    # one-edition program's L4, census C19 -- TypedNativeCall's outside-any-store stamp deleted, nothing to keep)
    # the core's guards whose subject is the test runner's or compatibility's code alone, moved whole (step 9's S6,
    # count 8, 2026-11-30): the host judge's callers, the referee's and appeals' reachers, and the one-equality ledger
    # (one exact number over the product's and the test checker's comparison code, the user's: split, it would be two)
    # the edge-style branches' report (step 9's S6, count 8, 2026-11-30): their callers are the harness's, so the census
    # sees them over the system's jars alone
    "src/test/java/com/legend/ModeBranchCensusTest.java",
    "src/test/java/com/legend/OneEqualityLedgerTest.java",
    "src/test/java/com/legend/RefereeAppealsCensusTest.java",
    "src/test/java/com/legend/VerdictChannelRegisterTest.java",
    "src/test/java/com/legend/UpstreamBranchesTest.java",
    "src/test/java/com/legend/planner/PlantedCompatReach.java",
    "src/test/java/com/legend/edge/PlantedCoreInternalsReach.java",
    # a test body's run makes no legend-engine answer (the one-edition program's L7, census C35, 2026-12-03)
    "src/test/java/com/legend/testexec/PlantedEngineAnswer.java",
    # the one-seam goal's guard (AGENTS.md, the user's "yes lets do it", 2026-12-03): hooks and their call sites from the
    # compiled classes, pinned shrink-only, and its bite's planted hook, implementation and caller
    "src/test/java/com/legend/OneSeamLedgerTest.java",
    "src/test/java/com/legend/testplan/PlantedSeamHook.java",
    "src/test/java/com/legend/compat/PlantedSeamHookImpl.java",
    "src/test/java/com/legend/testexec/PlantedSeamCaller.java",
    "src/test/java/com/legend/testexec/PlantedSeamWrapperCaller.java",
    # the planner's questions of a program, which the one-seam guard cannot see (piece 2(b), 2026-12-06): from the
    # compiled classes, pinned exactly, and its bite's planted question
    "src/test/java/com/legend/PlannerQuestionsLedgerTest.java",
    "src/test/java/com/legend/planner/PlantedPlannerQuestion.java",
    # who makes connection data, and every door that reads legend-engine's admits first (build 4 of the one-edition
    # program, 2026-12-04, conditions 1a and 1b of spike A2's audit): the two rules' planted violators
    "src/test/java/com/legend/testexec/PlantedConnectionDataMaker.java",
    "src/test/java/com/legend/testexec/PlantedUnadmittedDoor.java",
    # the one-seam scoreboard, the guard (the one-edition program's build 5, 2026-12-04; brought onto main and pinned at
    # what it measures there, 2026-12-06, docs/records/build-guard-pin-2026-12-06/BUILD.md): the calls into a hook from
    # outside its place, the ways into each point place, the flags, the function doors, the flag doors and the edge-only
    # types checked outside the edge, from the compiled classes, pinned exactly; its bytecode reader, and its bites' plants
    "src/test/java/com/legend/OneSeamScoreboardTest.java",
    "src/test/java/com/legend/TypeCheckSites.java",
    "src/test/java/com/legend/testplan/PlantedScoreboardSeam.java",
    "src/test/java/com/legend/testplan/PlantedScoreboardGate.java",
    "src/test/java/com/legend/compat/PlantedScoreboardEdge.java",
    "src/test/java/com/legend/testexec/PlantedScoreboardOutsider.java",
]

# The core's ArchitectureTest rules that hold of every class whatever its module: run again here, over every module's
# jars, as they ran in //core:guardrails_edge (step 9's S6, count 8, 2026-11-30). The core's run reads the core alone.
GENERIC_ARCHITECTURE_RULES = [
    "cachesAreFunneledToContentAddressedStore",
    "callsAreBuiltOnlyByTheBuilder",
    "coreModuleHasNoDependenciesOnEngine",
    "coreModuleHasNoUtilPackage",
    "javaSqlIsFunnelledToTheCharteredSeam",
    "jdbcSendsAtOneChokePoint",
    "lexerIsPrivateToTheParser",
    # what an edition swapped, read by no main class of any module (2026-12-03)
    "nothingDecidesByWhatAnEditionSwapped",
    # a comparison's provenance (TypedNativeCall.bodyOf) read by no main class of any module but through theQuerysOwn,
    # its two pre-mark rebuilds excepted (2026-12-10, heavy failures A1's follow-up)
    "aComparisonsProvenanceIsAskedOneQuestion",
    "noJdbcTypeInAPublicSignatureOutsideTheSeam",
    # no main class of any module extends or implements a dialect outside its package (the one-edition program's raw-SQL
    # build, 2026-12-04)
    "noDialectIsExtendedOutsideItsPackage",
    "noProductClassReachesTheEdge",
    "noThreadLocalState",
    "onlyCheckedSitesMakeATemporalLiteral",
    "onlyTheLoadPlannerMakesALoad",
    "onlyThePlansReadersMintPlannedSql",
    "onlyTheSeamMakesSessions",
    "opaqueCarrierIsLockedToTheOverlaySeam",
    "opaqueRecordIsLockedToTheOverlaySeam",
    "packageDependenciesAreAcyclic",
    "parseMachineryIsUsedOnlyWhereSanctioned",
    "rawSqlSourceIsConstructedOnlyAtTheCharteredSeam",
    "staticFieldsAreFinal",
    "textTheTabWritesDifferentlyIsWrittenPortably",
    "theMongoDbDriverSendsAtOneChokePoint",
    "theProductBorrowsNoConnection",
    # run again over the system's jars (the audit of step 9's S11, 2026-11-30, S1: the core's run reads the core's edge
    # alone since count 8, so a PURE_V1 reader in compat or the test runner went unseen)
    "thePureV1StyleIsSelectedByThePureV1RoutesAlone",
    "theRunnerIsTheOneCallerOfTheSessionsStatements",
    "typedNodesAreMintedOnlyByCompilerLayers",
    "upstreamJavaNeverEntersCore",
]

# THE CORE'S SOURCE GUARDS WITH NO ROW OF THE TEST RUNNER'S OR COMPATIBILITY'S (step 9's S6, count 8, 2026-11-30): run
# again here, unchanged, over the system's sources (:system_sources) -- each read the test runner's and compatibility's
# trees from the core's run until then (SourceFiles.withMoved), and the core's run reads the core alone now
SYSTEM_SOURCE_GUARDS = [
    "com.legend.CarrierPurityRatchetTest",
    "com.legend.DataMechanismCensusTest",
    "com.legend.EdgeOnlyNodesCensusTest",
    "com.legend.EdgePackageBoundaryTest",
    "com.legend.IdentityGuardrailTest",
    "com.legend.JdbcSurfaceCensusTest",
    "com.legend.LegacyReachbackCensusTest",
    "com.legend.ObservabilityGuardrailTest",
    # G1's report over the system's jars, compat's classes in it (the audit of step 9's S11, 2026-11-30, S5)
    "com.legend.OnePlanGuardTest",
    "com.legend.PlatformNamesGuardrailTest",
    "com.legend.RaiseTextGuardTest",
    "com.legend.SkipCensusTest",
    "com.legend.TenetRatchetTest",
    "com.legend.TypeHoleDeletedTest",
    "com.legend.architecture.ParserBoundaryArchTest",
    "com.legend.parser.DropInSurfaceTextRuleTest",
    "com.legend.parser.PlatformSurfaceGuardrailTest",
    "com.legend.sql.NoSaltedIterationOrderTest",
]

def compat_guard_classes():
    """The system guards' classes (each COMPAT_GUARD_SRCS file named *Test), as --select-class arguments, and the core's
    ArchitectureTest's generic rules (GENERIC_ARCHITECTURE_RULES), by method."""
    out = ["--select-method=com.legend.ArchitectureTest#" + m for m in GENERIC_ARCHITECTURE_RULES]
    for src in COMPAT_GUARD_SRCS:
        name = src[len("src/test/java/"):-len(".java")].replace("/", ".")
        if name.endswith("Test"):
            out.append("--select-class=" + name)
    return out + ["--select-class=" + c for c in SYSTEM_SOURCE_GUARDS]
