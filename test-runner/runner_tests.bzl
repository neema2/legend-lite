"""THE TEST RUNNER'S TESTS (step 9's S4, 2026-11-30, and S5, the same day; docs/records/step-9-PLAN-2026-11-28.md):
the test files that run a Pure test body (through the test door's helper, testing/Program, or the test runner itself),
compiled in //test-runner's runner_tests_lib against the test runner. They were core test files until S5 moved them to
test-runner/src/test, each at the same path under it; core's core_tests_lib, the product's tests, compiles without the
test runner, so a product test cannot reach it (Bazel's strict deps). The list is the compiler's: a file that does not
compile without the test runner is on it. A file whose tests test the product through the test door was moved to the
product's door first, or split by door (the user's rule, 2026-11-28: "if they test the product maybe we have to split
or change them"); its companion that runs test bodies is on this list. The guards that hold class literals of the test
runner were on it until S6 split the guards."""

TEST_RUNNER_TEST_SRCS = [
    "src/test/java/com/legend/AssertVerdictsTest.java",
    "src/test/java/com/legend/CatalogOnEveryDatabaseProgramTest.java",
    "src/test/java/com/legend/JudgesOnPlansH2Test.java",
    "src/test/java/com/legend/JudgesOnPlansTest.java",
    "src/test/java/com/legend/NativeRegistryGovernanceTest.java",
    "src/test/java/com/legend/PhaseEntriesRefusedInsideARunTest.java",
    "src/test/java/com/legend/RelationCountAssertsTest.java",
    # its own package, so its own JVM: the catalog preload it commits is the process's (2026-12-01, the corpus's)
    "src/test/java/com/legend/catalogpreload/CatalogPreloadTest.java",
    "src/test/java/com/legend/exec/AuditTier1PipelineProgramTest.java",
    "src/test/java/com/legend/exec/ExecuteFrameTest.java",
    "src/test/java/com/legend/exec/ExecuteInDbDuckDbTest.java",
    "src/test/java/com/legend/exec/ExecuteInDbProbeCountTest.java",
    "src/test/java/com/legend/exec/InBodyAssertRaiseTest.java",
    "src/test/java/com/legend/exec/LiteralChannelTest.java",
    "src/test/java/com/legend/exec/Phase1AuditProgramTest.java",
    "src/test/java/com/legend/exec/PlantedPlanText.java",
    "src/test/java/com/legend/exec/TaggedListProgramTest.java",
    "src/test/java/com/legend/executionplan/PlanJsonTest.java",
    "src/test/java/com/legend/integration/MetamodelMappingStoreAssertsTest.java",
    "src/test/java/com/legend/integration/MetamodelQueryFunctionsAssertsTest.java",
    "src/test/java/com/legend/integration/PlanHandleOnLitesTestDoorTest.java",
    "src/test/java/com/legend/integration/RelationCellsSortTest.java",
    "src/test/java/com/legend/ladder/FrameQuotedColumnTest.java",
    "src/test/java/com/legend/ladder/LadderRender.java",
    "src/test/java/com/legend/ladder/LeanSqlLadderTest.java",
    "src/test/java/com/legend/planner/SentStatementsAreThePlansTest.java",
    "src/test/java/com/legend/resolver/ResolveDeepEmptinessProbeProgramTest.java",
    "src/test/java/com/legend/test/PureTestRunnerTest.java",
    "src/test/java/com/legend/testexec/BranchConditionTest.java",
    "src/test/java/com/legend/testexec/CanonicalFormTest.java",
    "src/test/java/com/legend/testexec/EqualityJsonStrictTest.java",
    "src/test/java/com/legend/testexec/EqualityJsonUnorderedRootTest.java",
    "src/test/java/com/legend/testexec/EqualityWorldsConformanceTest.java",
    "src/test/java/com/legend/testexec/FailuresAtTheirTurnTest.java",
    "src/test/java/com/legend/testexec/InstanceIdentityTest.java",
    "src/test/java/com/legend/testexec/IsolatedRunTest.java",
    "src/test/java/com/legend/testexec/PureAssertsTest.java",
    "src/test/java/com/legend/testexec/RootLoopsRejectionTest.java",
    "src/test/java/com/legend/testexec/SideShapesHoldingTest.java",
    "src/test/java/com/legend/testexec/TestRunTest.java",
    "src/test/java/com/legend/testexec/V7DualChannelCensusTest.java",
    "src/test/java/com/legend/testplan/AssertBarTest.java",
    "src/test/java/com/legend/testplan/SpikeRound7AssertProbeTest.java",
    "src/test/java/com/legend/testplan/BodyClassTest.java",
    "src/test/java/com/legend/testplan/ConstantPlanParityTest.java",
    "src/test/java/com/legend/testplan/ConstantSideTest.java",
    "src/test/java/com/legend/testplan/EdgeJudgedPlansTest.java",
    "src/test/java/com/legend/testplan/ElementConsumptionTest.java",
    "src/test/java/com/legend/testplan/HostOnlyCompatibilityTest.java",
    "src/test/java/com/legend/testplan/HostSidesWritableTest.java",
    "src/test/java/com/legend/testplan/QuantifiedRowsTest.java",
    "src/test/java/com/legend/testplan/ForeignSqlTest.java",
    "src/test/java/com/legend/testplan/RefereeCopyTest.java",
    "src/test/java/com/legend/testplan/RenderedTextTest.java",
    "src/test/java/com/legend/testplan/TestDoorTest.java",
    "src/test/java/com/legend/testplan/TestPlannerIsolationTest.java",
    "src/test/java/com/legend/testplan/VerdictBatchSplitRungTest.java",
    "src/test/java/com/legend/testplan/VerdictIdsTest.java",
    "src/test/java/com/legend/testplan/VerdictRowOrderTest.java",
    "src/test/java/com/legend/testplan/WeekStartTest.java",
    "src/test/java/com/legend/testplan/WireDecidedCellTest.java",
    "src/test/java/planner/PlantedHostDoors.java",
]

def runner_test_classes(packages = None, root_besides = None):
    """The test runner's test classes (each TEST_RUNNER_TEST_SRCS file named *Test), as --select-class arguments: those
    in `packages` (com.legend.<p>, its subpackages included) and, with `root_besides`, the root target's (com.legend
    less the packages `root_besides` lists); every one when `packages` is None. As edge_tests.bzl's edge_test_classes:
    the runner's targets select them by class, so a product test never runs there."""
    out = []
    for src in TEST_RUNNER_TEST_SRCS:
        name = src[len("src/test/java/"):-len(".java")].replace("/", ".")
        if not name.endswith("Test"):
            continue
        parts = name[len("com.legend."):].split(".")
        top = parts[0] if len(parts) > 1 else None
        if packages != None and not (top in packages or (root_besides != None and top not in root_besides)):
            continue
        out.append("--select-class=" + name)
    return out

def runner_test_packages():
    """The packages (com.legend.<p>) that hold a test of the list; "root" for com.legend itself."""
    out = []
    for src in TEST_RUNNER_TEST_SRCS:
        parts = src[len("src/test/java/com/legend/"):].split("/")
        top = parts[0] if len(parts) > 1 else "root"
        if src.endswith("Test.java") and top not in out:
            out.append(top)
    return sorted(out)

def judged_packages():
    """The judge matrix's packages (the asserts-as-plan-nodes program, step 7, 2026-11-04): those of a fixed list whose
    runner tests run again under the database judge alone and under both; //core's core_tests_judges suite names their
    targets, //test-runner defines them."""
    return [p for p in ["exec", "integration", "lowering", "planner", "resolver", "testexec", "testplan"]
            if p in runner_test_packages()]
