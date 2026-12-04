# The second door, and the plan-execute peel (measure only)

## Job 1: the step's answers through `compat.EngineProjectAudience`: ZERO

**Where:** build B's head `857c1012e4bb641cbc01d70faca071b65d9ca980` (`claude/build-b-one-step-f4703r`), in a worktree,
with the census probe (`edge.EnginePlans`: a walk at the top of `answered()`, and a line at each of the four answer
points; `stepprobe2_apply.py.txt`). This time each line also carries the calling stack's test class and runner
(`probeOrigin()`: the frames whose class ends in `Test`, or is `ServiceTestRunner`, `ProjectRun`, `EdgeProgram`,
`HarnessDoor`, `PureTestRunner` or `StressSuites`). The probe was applied in the worktree only and reverted with
`git checkout -- core` (`git status` clean after). Never committed.

**What reaches the door, and how I know:** `EngineProjectAudience.INSTANCE` is installed in main code at one place,
`compat.ServiceTestRunner` line 294 (every service test's run), and directly by two test classes
(`EngineProjectAudienceTest`, `EngineJavaPartTest`). `compat.HarnessDoor.ENGINE`, the corpus's legend-engine door,
reuses only the door's body style and reader (`HarnessDoor.java:58-60`); it is not this door. The runners of service
tests are `StressSuites` (the stress corpus) and the tests `CreateClassServiceTest`, `EmbeddedDataKindsServiceTest`,
`ServiceTestProvisionKeyTest` and `DataDeliveryMatrixTest`. The targets that hold them:

| Target | result | the door's test cases run | step answers through the door |
|---|---|---|---|
| `//compatibility/test-runner:tests` | PASSED, 365 cases | 19 (DataDeliveryMatrix 3, ServiceTestProvisionKey 5, EngineJavaPart 6, EngineProjectAudience 3, CreateClassService 1, EmbeddedDataKindsService 1), all passed | **0** |
| `//compatibility/test-runner:tests_as_legend_engine` | PASSED, 365 | the same 19 | **0** |
| `//compatibility/test-runner:stress_suites` | PASSED (MIN_PASS held) | StressServiceSuitesTest, every stress service on DuckDB | **0** (no probe line at all) |
| `//compatibility/test-runner:stress_suites_h2` | PASSED | StressServiceSuitesH2Test | **0** (no probe line at all) |

The two `tests` targets print 650 probe lines each. Every one comes from a caller on the corpus harness's door, never
from `ServiceTestRunner` or the door's two test classes: `BodyRouterParityTest` (most), `EdgeProgram` (which reads
`HarnessDoor.current`), `GeneratedTestDataProgramTest`, `DatabaseHalfDe5Test`, `DeclaredQuotedTableH2Test`,
`InCollectionSpliceRefusalTest` and `ProductStatementsEdgeTest`. The full count per caller is in
`second-door-and-peel/step-answers-by-caller-<target>.txt`. None of the 226 stress corpus `.pure` files names
`toSQLString`, `planToString`, `setUpDataSQLs`, `executionPlan(` or a DDL generator.

**So the door installs the step and the step answers nothing there.** Switching plan text off at this door changes no
answer in these targets.

## Job 2: lite's OWN query door and an executed plan handle

A temporary test (`PeelProbeTest.java.txt`, run in `//core:core_tests_integration` with `--test_filter`, copied into
the worktree for each run and deleted after; never committed) sends each shape through `com.legend.Execution.run(model,
query, "test::TestRuntime", ...)`. That is lite's product road with no harness, as the core's own integration tests use
it (`StreamingIntegrationTest`'s template), on DuckDB with two rows. The query is `testSimpleSingleTable`'s
(`Person.all()->project([f|$f.name], ['col'])`) over a one-class model of my own (Employee), and the shape is
`loadAndTestExecution`'s: `execute(executionPlan(|q, mapping, runtime, extensions), [], extensions).values`.

| Shape | working base `964c710` (`claude/c07-wip-z7trsb`) | build B `857c101` |
|---|---|---|
| `execute(executionPlan(…), [], []).values` | **ANSWERED** with rows: `[{"col":"Atul Anand"},{"col":"Bob"}]` | **ANSWERED** with rows: the same |
| `execute(executionPlan(…), [], [])` (bare, final) | REFUSED: "legend-engine's plan-text functions (toSQLString, …, executionPlan and the DDL text generators) are not a user's to call: legend-engine refuses a query or a model that calls one when it compiles it ("Function does not exist"), and so does this door" (`StepAfterInlining.refusal`, from `ProductStatements.prepared`) | REFUSED, the same sentence (`StepAfterInlining.refusal:254`, `refuseAny`) |
| `executionPlan(…)` alone | REFUSED, the same | REFUSED, the same |

With the corpus's own extensions, `meta::relational::extension::relationalExtensions()`, the query does not type on
lite's door at either commit ("unknown function 'meta::relational::extension::relationalExtensions'"; the corpus gets it
from the loaded upstream library). Hence `[]` for the extensions, which the `Extension[*]` overloads take. The runtime
is written `test::TestRuntime.runtimeValue`: a bare `test::TestRuntime` types as a `PackageableRuntime` and is refused
("expected meta::core::runtime::Runtime"). A `let` program is not a query (the door takes one expression: "trailing
tokens after expression: SEMI_COLON"). All these refusals are in `peel-outcomes-<commit>.txt`.

**The reading is right.** The answered shape's path on build B:
1. `ProductStatements.prepare` inlines the statement with `ResultEnvelopeSplice.hook(recorder)` (line 250), BEFORE the
   step (`StepAfterInlining.afterInlining`, line 184).
2. `ResultEnvelopeSplice.valuesRead` (line ~634): a `TypedPropertyAccess` named `values` whose source is a call that
   `NativeFn.Handle.isExecute` admits, which includes the plan-execute `execute(plan, values, ext)`. It calls
   `frames.inlineExecute(ec, false)` and splices the frame's chain IN PLACE of the whole `.values` read.
3. `ProgramFrames.inlineExecute` (line 354) calls `FramePlanner.chain(ec, …)`, where the peel stands
   (`FramePlanner.java` 106-140; 116-140 at `964c710`):
   ```java
   if (PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ec.callee().qualifiedName())) {
       TypedSpec plan = Lets.bound(ec.args().get(0), letPrefix);
       if (!(plan instanceof TypedNativeCall pb
               && PlatformTypes.EXECUTION_PLAN.equals(pb.callee().qualifiedName()))) { throw ... "does not trace" }
       if (ec.args().size() > 1 && !(Lets.bound(ec.args().get(1), letPrefix) instanceof TypedCollection pv
               && pv.elements().isEmpty())) { throw ... "parametersValues binding pending" }
       ec = pb;   // the executionPlan(...) BUILD becomes the frame's source
   }
   ```
   Nothing in the condition reads who is asking. `relationRooted` (lines 75-84) does the same peel.
4. The statement that reaches the step holds only the chain. The `executionPlan` call is gone, so the step's refusal
   (`refuseAny`) has nothing to see. A bare final `execute(executionPlan(…))` has no `.values` read, so the call stays
   in the statement and the step refuses it by name.

So on lite's own door, S427's refusal of `executionPlan` holds for the bare call and the bare execute, and does not
hold for `execute(executionPlan(…)).values`, which is answered with rows at both commits.
