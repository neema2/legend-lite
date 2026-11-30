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
    "src/test/java/com/legend/edge/EngineProjectAudienceTest.java",
    "src/test/java/com/legend/edge/EngineSubstitutesTest.java",
    "src/test/java/com/legend/edge/EngineTestsStyleTest.java",
    "src/test/java/com/legend/edge/InCollectionSpliceRefusalTest.java",
    "src/test/java/com/legend/edge/PrintedSidesTest.java",
    "src/test/java/com/legend/edge/UpstreamPrintsTest.java",
    "src/test/java/com/legend/edge/UpstreamTiesTest.java",
    "src/test/java/com/legend/exec/ExecuteInDbDuckDbEdgeTest.java",
    "src/test/java/com/legend/exec/ExecutionTraceTest.java",
    "src/test/java/com/legend/exec/TaggedListEdgeTest.java",
    "src/test/java/com/legend/integration/CatalogTurnFailureTest.java",
    "src/test/java/com/legend/integration/DataDeliveryMatrixTest.java",
    "src/test/java/com/legend/integration/DeclaredQuotedTableH2Test.java",
    "src/test/java/com/legend/integration/EdgeCasesGoldenTest.java",
    "src/test/java/com/legend/integration/EdgeLiveSourceTest.java",
    "src/test/java/com/legend/integration/EdgeRefereeLoadTest.java",
    "src/test/java/com/legend/integration/EmbeddedDataKindsServiceTest.java",
    "src/test/java/com/legend/integration/RelationToOneGuardEdgeTest.java",
    "src/test/java/com/legend/integration/ServiceTestProvisionKeyTest.java",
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
