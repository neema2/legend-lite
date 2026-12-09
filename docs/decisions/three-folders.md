# One tree, three folders: the core, the test runner, compatibility

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 528-617 at `a3152dc6`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

## Read this first: ONE tree — the engine module is deleted (2026-08-11)

`core/` is the whole product. The legacy `engine/` module (`com.gs.legend`)
was deleted after everything real moved in:

- **Server shell** (HTTP, LSP, diagrams, query service, JSON lib,
  serializers) → `core com.legend.server`.
- **Behavioral test suite** (checker/integration tests, ~4,000 tests) →
  `core/src/test/.../com/legend/integration`.
- **Relational corpus scoreboard** → `com.legend.rcorpus` (gates 4/5:
  `//spec:corpus_duckdb`, `//spec:corpus_h2`).
- **Stress benchmarks** → ported onto `Compiler.compileModel`/`lowerResolved`.
- Hosted services and the mapping-testSuites runner were engine-lite
  inventions and were deleted, not ported —
  `docs/DEFERRED_TEST_EXECUTION.md` is the re-implementation charter.

Recover legacy sources via git history (last present at tag-commit
`4e3f0552`'s parent chain). Do not resurrect them.

**Three folders since step 9 (2026-11-30, `docs/records/step-9-PLAN-2026-11-28.md`):** `core/` is the product: the
compiler, the planner, exec, the dialects, the server, the compatibility edge's product half, and the product's own
tests. `test-runner/` is the test runner, built on the core: the test planner (`testplan`), the test plan
(`testexecutionplan`), the test's run (`testexec`), the Pure test runner (`test`), the test body's door
(`testdoor.TestExecution`, `testdoor.ExecuteOptions`) and their tests. `compatibility/` is the test machinery under the compatibility
rules: `compatibility/test-runner` (running a legend-engine project's own tests, its service test runner) and
`compatibility/test-harness` (the SQL-text replay referee, the appeals, the corpus's harness hooks; an assert on
legend-engine's SQL or plan text is recognised at the corpus's door, and its rows are sides of its assert, read at the
assert; the harness judges them in one call -- the user, 2026-12-04, "Okay", to piece 1's batch 3, row 5, and to C1 of
`docs/records/edition-homework/builds-2026-12-04/FOR-THE-USER.md`; the ruling of 2026-09-21, "a byte-equal text is the
verdict, no replay", is SUPERSEDED by the user's words of 2026-12-04, "Even if the texts are equal, I don't mind always
running the sql for row match no matter if equal or not", C4). A file is placed
by what it is: product code in `core/`, the machinery that runs a Pure test body in `test-runner/`, what exists to run
legend-engine's tests or judge against its text in `compatibility/`. Each module's main code has packages of its own:
the test runner's are `testplan`, `testexecutionplan`, `testexec`, `test`, `probe` and `testdoor`; compatibility's is
`com.legend.compat` (the compatibility edge's product half keeps `com.legend.edge`, in `core/`). What is measured, and no
more (step 9's audit, 2026-11-30):
- **No package is in two modules** (step 9's S11, 2026-11-30): no package the main code of the core, the test runner or
  compatibility declares is declared by another of the three (`SystemArchitectureTest.noPackageIsInBothTheCoreAndAnotherModule`,
  bitten by `theLockBites`), so no outer module reads the core's package-private members. Main code alone: a test of
  another module may stand in a core package (a planted class must stand in the package of the rule it bites). A
  test's setup text written for H2 is read by the test planner into the product's tree and written by each database's
  own dialect (`testplan.ForeignSql`; the harness's subclassed dialects, `compat.HarnessText`, deleted by the setup-SQL
  build, 2026-12-05), and the core opens nothing for it. And no TEST of those two modules reaches a part of the
  core's main code that is not public (`SystemArchitectureTest.noOuterTestReachesTheCoresPackagePrivateCode`, bitten by
  `theOuterTestsLockBites`; reflection and inlined constants are not seen). Their tests' sharing of the core's own test
  helpers (the guards' twins, shared fixtures) is test code sharing test code, outside the rule.
- **The core collects no answer for a caller** `[CONVENTION: no guard measures it]`: exec writes every answer to the
  writer its caller hands it, a read step of a program included (`ProgramRunner.OpenProgram.read` takes a
  `ResultSink`; exec still holds a read step's rows whole, `PlanRunner.Held`, and then streams them to that writer);
  collecting a whole answer is the test runner's (`testexec.Collector`, `testexec.Rows`; the core's own tests have
  `testing.Collector`, `testing.PlanRows`). The planner's one observer hook has a product user, the server's query log
  (`server.QueryLog`, `--query-log FILE`, written by a thread of its own, never on the planning thread).
- **The core's contract with the test runner only shrinks** (`CoreContractLedgerTest`, compatibility's system guards;
  the user, 2026-11-30): count 9, the core's members the test runner and compatibility call directly, and count 5's
  directly-called test-only units, each pinned exactly -- a new reach is refused, a shrink is pinned down in its
  change. The proposal for the real public API (one entry per feature the test runner uses) is the follow-up step.
- **The core's classes reach no test runner class**: `ArchitectureTest.theCoreReachesNoTestMachinery` judges the
  core's own jars (`//core:core_jars`) against the test runner's packages. The compatibility edge's product half
  (`//core:edge`) is not in those jars; it is held by its build: its dependencies name no library of `//test-runner`
  or `//compatibility`, and no other `//core` library does either (Bazel refuses an import a target's dependencies
  do not carry).
- **The product's test targets reach neither folder**: the closure of the product's test targets
  (`//core:product_test_targets_closure`, which leaves out the targets tagged `edge_test`) names no target of
  `//test-runner` or `//compatibility` (`tools/deps/CoreTestsReachNoTestMachineryTest`; it measures java_test and
  testonly java_binary targets: `//core:ladder_report`, a testonly java_run, still names the test runner's test library,
  a follow-up named by step 9's final audit, 2026-12-01). `//core:core_tests` is the
  product's tests alone; the edge's tests are `//core:edge_tests`, a suite of their own. The edge's tests that run a
  test body live in `compatibility/test-runner/src/test` (since 2026-11-30); `//core:core_edge_tests_lib` depends on no
  target of `//test-runner` or `//compatibility` (step 9's S6, 2026-11-30).
- **No shipped artifact carries the test runner or the harness**: `tools/deps/ShippedArtifactsHoldNoTestMachineryTest`,
  and every harness target is `testonly`.
- **The core's guards read the core alone; compatibility's guard target reads the whole system** (step 9's S6,
  2026-11-30). `//core:guardrails`, `//core:census` and the core's edge guard targets declare the core's sources and
  jars only (`//core:guard_reads` hands them to the other two targets), and no row of a core guard registers a
  test-runner or compatibility class or file. `//compatibility/test-runner:guardrails` reads every module's sources
  (`:system_sources`) and jars (`:system_product_jars`, `:system_edge_jars`) and runs: the rules whose subject is the
  test runner or compatibility (`SystemArchitectureTest`, and the guard classes that moved whole, among them
  `OneEqualityLedgerTest`, whose one number spans the product's and the test checker's comparison code); the core's
  generic architecture rules and its source guards with no such row, again, unchanged (`tests.bzl`,
  `GENERIC_ARCHITECTURE_RULES`, `SYSTEM_SOURCE_GUARDS`); and, for each core guard whose rows named one, a subclass
  that adds those rows and inherits every check (`System<Guard>`, rows read through one overridable method).
  `//test-runner:guardrails` runs three jar-reading guards over the test runner's jars
  (`-Dlegend.guard.subject=test-runner`). What still names the test machinery in the core's guards, by design: the
  wall that forbids reaching it (`theCoreReachesNoTestMachinery`) and the generic rules' package exemptions, the bans
  (the spellings, patterns and deleted mechanisms a scan must not find), `GuardSubject` (which leaves a test-runner
  class's row to its own run), `TestMachineryLedgerTest` (step 9's ledger of what must leave), and one planted class
  in the test runner's package name (`testexec.PlantedRunValue`), the wall's bite.

What is left of step 9 is in the plan's PROGRESS block.
