# Step 9 homework: what was run for the plan (2026-11-28)

The evidence behind revision 2 of `docs/records/step-9-PLAN-2026-11-28.md` (its section 0a.2). Everything here was
run in one research container (Linux, 4 cores, Bazel 9.2.0) on `claude/one-equality` at `ec4e388b3`. Nothing here is
product code. The two spikes are throwaway edits, kept as patches: they are never to land, no guard was run against
them, and they move no pin.

## The files

| File | What it is |
|---|---|
| `Probe.java.txt` | The probe's source: about 500 lines over ArchUnit 1.3.0 (the library `ArchitectureTest` uses). Section 1 below |
| `reverse.tsv` | Every class outside the test runner that depends on a class of it, with the classes it names (21 rows) |
| `contract-members.tsv` | Every member of the core that the test runner, its doors or the harness calls, by full signature, with the calling classes (991 rows) |
| `contract-classes.tsv` | The same by class (241 rows) |
| `contract-summary.txt` | The same by package |
| `product-unreached.tsv` | Every code unit of the product's and the edge's jars that no shipped surface reaches (3,388 rows): the jar's kind, the class, the unit, `TEST-REACHED` (the test runner or the harness reaches it: 989 rows) or `NEITHER`, the line |
| `product-unreached-summary.txt` | The same by package, then the classes none of whose code units a shipped surface reaches |
| `judge-split.txt` | The class graph of the test runner's own sources, split into the host judge's, the database judge's, the edge's hooks and the rest (plan section 0a.5) |
| `spike-a/a_build_cuts.py.txt` | Spike A's first edit: the seven test targets off the umbrella, `:lite_v1` without the generator |
| `spike-a/a_full.patch.txt` | Spike A's tracked edits as `git diff` on `ec4e388b3`: the build cuts, the generator's tie, the test split (its two new files are the next two rows) |
| `spike-a/test_runner_tests.bzl.txt` | The 64 core test files that do not compile without the test runner: slice S4's list |
| `spike-a/RecordedAsAFailedAssert.java.txt` | The eight-line marker interface that replaces the generator's tie to the test plan |
| `spike-a/c_s4_shape.py.txt`, `d_runner_per_package.py.txt` | The two later edits that put the test targets in slice S4's shape: the product's targets on `core_tests_lib` alone, the 64 files in targets of their own |
| `spike-b/b_one_walker.py.txt` | Spike B's edit: `PlanRunner.streamRun` sends a product `Sequence` to `ProgramRunner` |
| `spike-b/b_full.patch.txt` | Everything, both spikes and the scratch test, as `git diff` from the plan's first commit to the scratch branch's head (`claude/step9-plan-spike-xm1q5`) |
| `SpikeThirdSeamProbeTest.java.txt` | The scratch test of section 6 |
| `logs/` | The summary lines of each Bazel run named below, and the per-target test counts of the three full rounds |
| `logs/product-door-swap.txt` | Section 6: which product-feature tests the product's door answers |
| `logs/product-door-per-test.tsv`, `logs/tdsnull-corpus-tests.txt`, `logs/hw*.txt` | Section 7: the homework's runs |
| `homework-2026-11-29/` | Section 7: the three edits of the homework, as text |

## 0. Bazel in the container

```
export PATH=/root/.local/bin:$PATH
tools/cloud-distdir.sh //core:core //core:server //core:edge //core:edge_harness //core:core_tests   # about 8 minutes cold
```

`docs/CLOUD_SESSIONS.md` says why (GitHub archives are refused; the script fetches them another way). One Bazel
server per container: every run below was one command at a time, the long ones in the background.

## 1. The probe

**What it does.** It imports the built jars, each given a kind (`product`, `edge`, `authored` for the hosts'
boundary jars, `harness`), and answers three questions:
1. *Reverse dependencies:* which classes outside the packages `com.legend.testplan`, `testexec`,
   `testexecutionplan`, `test` and the two door classes depend on a class inside them.
2. *The contract:* every member outside those packages that a class inside them, or a harness class, accesses or
   calls.
3. *The deletion test:* starting from the shipped surfaces (every code unit of the server's package and of the hosts'
   boundary jars, the public ones of the edge's three entry classes `EdgeServer`, `EngineMount` and `StoreWords`,
   and every class named in a `META-INF/services` file), which code units are reached. A call to a
   method reaches its overrides only in classes that some reached code instantiates (rapid type analysis); without
   that rule one `switch` over a sealed type makes everything reachable. A code unit of a product or edge jar that
   is not reached is then marked `TEST-REACHED` if the same walk from the test runner's and the harness's classes
   reaches it.

**To repeat it.**

```
bazel build //core:core //core:server //core:edge //core:edge_server //core:edge_harness //core:edge_service_tests \
    //wasm:boundary //wasm:edge_boundary //native:entry //native:edge_entry //sdlc-server/grammar
A=$(find ~/.cache/bazel -name 'archunit-1.3.0.jar' | head -1); L=$(find ~/.cache/bazel -name 'slf4j-api-1.7.36.jar' | head -1)
mkdir -p /tmp/probe/out && cp docs/records/step-9-homework/Probe.java.txt /tmp/probe/Probe.java
javac -cp "$A" -d /tmp/probe/out /tmp/probe/Probe.java
java -Xmx6g -cp "/tmp/probe/out:$A:$L" Probe /tmp/probe/result \
    product=bazel-bin/base/libbase.jar product=bazel-bin/core/libplanner.jar ... \
    edge=bazel-bin/core/libedge.jar ... authored=bazel-bin/wasm/libboundary.jar ... harness=bazel-bin/core/libedge_harness.jar ...
```

The jars given (60): `product`, the 47 jars of `//core:product_jars` (base, json, arrow_ipc and core's libraries,
the test runner's five among them, which the probe tells apart by package); `edge`, `libedge.jar`,
`libedge_server.jar`, `libedge_store_words.jar`; `authored`, `native/libentry.jar`,
`sdlc-server/grammar/libgrammar.jar` and the six of `//wasm` (`libboundary`, `libedge_boundary`, `libtab`,
`libedge_tab`, `libjvm_main`, `libzone_main`); `harness`, `libedge_harness.jar` and `libedge_service_tests.jar`.
It read 3,760 classes and answered in about a minute.

**The answers** are in the plan's section 0a.2: 21 classes, 991 members of 241 classes, 989 of 3,388 unreached
units.

**What it cannot see.** Reflection; a name held in a string; a caller in a module whose jars were not given (the
query-store page, the DataCube and engine-client tools: so a `NEITHER` row is not a finding); a switch read at run
time. Its roots are a choice: a door method of `Compiler` or `TypedQuery` that only tests call counts as unreached.

## 2. Spike A: the build cuts (plan slice S1) and the test split (S4)

**The edits** (`spike-a/a_full.patch.txt`):
- `core/BUILD.bazel`: `_CORE_TARGETS` without `:testexec`, `:probe`, `:testplan`, `:test_execution`, `:test`,
  `:test_plan`, `:exec_program`; those seven in a new list, `_TEST_MACHINERY`; `product_jars` is both lists (so the
  guards' jar lists are unchanged); `:lite_v1` without `:testdatagen`; `:testdatagen` without `:test_plan`;
  `testing/Program.java` out of `test_cases` into a library of its own; `core_tests_lib` without the 64 files of
  `core/test_runner_tests.bzl`, which a new `core_runner_tests_lib` compiles against the test runner.
- `testdatagen/TestDataPlanner.java`: its two refusals implement `error.RecordedAsAFailedAssert` (new, eight lines)
  where they implemented `testexecutionplan.Failure.Kinded`; `testexecutionplan/Failures.java` reads the marker in
  one more line.

**The results.**

| Command | Result |
|---|---|
| `bazel build //core:core //core:server //core:edge //core:edge_server //core:plan_side //wasm:boundary //wasm:edge_boundary //native:entry //native:edge_entry //sdlc-server/grammar //core:test_backends` | Builds |
| `bazel build //spec:generators //spec:claims //parser-equivalence:pe_tests_lib //tools/census:render_census_lib //tools/engine-runner:runner //tools/legend:compiles_test_lib //pct:pct_batteries //core:edge_harness //core:edge_service_tests` (the outside consumers, unchanged) | Builds |
| `bazel build //spec:spec_tests_lib //pct:pct_tests_lib //core:core_edge_tests_lib` (unchanged) | Fails: each uses the test runner and must name it. `core_edge_tests_lib` was then given the names and builds; the other two were not edited |
| `bazel build //core:core_tests_lib //core:core_runner_tests_lib` | Builds: 557 and 64 files |
| `bazel query 'somepath(//core:core, set(//core:testplan //core:testexec //core:test_plan //core:test_execution //core:test //core:exec_program //core:probe))'` | Empty |
| `bazel query 'deps(set(<core's 27 package test targets>)) intersect set(<the same seven>)'`, in slice S4's shape | Empty |
| `bazel query 'somepath(//core:server, //core:testplan)'` | `server -> edge_server -> edge -> testplan`: slice S3's tie, not cut here |
| `bazel test //core:core_tests`, in slice S4's shape (spike B active) | 25 of the 27 package targets pass, 5,220 tests and the spike's one scratch test, none failed; `core_tests_test` and `core_tests_ladder` fail with "the selection found no tests" (every test of those folders is among the 64); `core_edge_tests` and `core_edge_tests_as_legend_engine` pass, 1,074 tests each (`logs/round3-slice-s4-shape.tsv`) |
| The 64 files in ONE target (the same round) | 297 tests pass, 31 fail: `exec/ProgramRunnerTest.aSystemTargetOpensTheSystemOpenersSession` is refused by the run wall ("a session's statements outside a plan's run"), the process's catalog is then marked failed for the JVM, and 28 metamodel tests of `integration` fail after it with "the system catalog's loads failed when it was made, and are not run again" |
| `bazel test //core:core_runner_tests`: the 64 files in one target per package (`logs/round4-runner-per-package.tsv`) | 11 of 12 targets pass; 327 of 328 tests. The one failure is the same test, now alone in its JVM's order: it needs an earlier test to have made the process's catalog inside a run. With both libraries on the `exec` package target (the round of section 3) it passes. Neither spike touches `RunScope` or `SystemDatabase`; whether the test fails alone on the unmodified tree was not run |

The first run of the product's tests without the test runner, before the generator's tie was cut and before spike B
(`bazel test //core:core_tests_lowering //core:core_tests_planner //core:core_tests_compiler //core:core_tests_sql
//core:core_tests_resolver`): 5 of 5 pass, 1,426 tests.

Not run on the spike: `//core:guardrails`, `//tools/deps:all` (they would fail by design: `tools/deps/core-layers.txt`
and the guards' lists were not edited), the corpus, PCT, any database lane.

**How the 64 were found.** With the seven targets off `core_tests_lib`'s dependencies, `bazel build
//core:core_tests_lib` fails; each file javac names goes on the list; repeat until it builds. While
`testing/Program.java` was still in `test_cases` the first pass named four files only: the test runner was still on
the classpath through that helper, and javac's strict-dependency check reports one error per missing target. With
the helper in its own library the next pass named 58 files (581 errors), and six more files followed in later
passes because they depend on a file already moved.

## 3. Spike B: one walker (plan slice S8, decision D6)

**The edit** (`spike-b/b_one_walker.py.txt`): in `exec/PlanRunner.streamRun`, the arm for `ExecutionPlan.Sequence` calls
a new package-private `ProgramRunner.sequenceAsProgram`, which wraps each step as a `ProgramRunner.Node` with no
origin, gives the walk a callback that throws (a product sequence holds none), a sink that forwards to the caller's
`ResultSink`, and no data stores. `-Dlegend.spike.twoWalkers=true` takes the old arm. `ProgramRunner.java` joins
`//core:exec`'s sources. `PlanRunner.sequence` and `steps` are left in place, unreached.

**The results.**

| Command | Result |
|---|---|
| `bazel test //core:core_tests --keep_going --jobs=3 --local_test_jobs=2 --cache_test_results=no`, both test libraries on each package target | 27 of 27 package targets pass, 5,548 tests, none failed. (The edge's two targets did not build in this round: the spike had not yet named the test runner in their library.) |
| The counter `SPIKE-B product sequences walked by ProgramRunner: n`, printed to each test log as the JVM ends | `core_tests_integration` 121, `core_tests_planner` 4, every other package 0: 125 |
| `bazel test //core:core_tests_judges` (the thirteen judged packages under `-Dlegend.test.judge=DATABASE` and `=BOTH`) | 26 of 26 pass: 4,248 tests under each judge, none failed, 125 sequences walked under each |
| `core_edge_tests`, `core_edge_tests_as_legend_engine`, once their library builds (the final round of section 2) | Pass: 1,074 tests each, 49 sequences walked in each |

`-Dlegend.spike.twoWalkers=true` was not needed as a control: nothing failed.

**The six differences between the two walks, read side by side** (`PlanRunner.sequence` and `steps`;
`ProgramRunner.shapeOf`, `bracketed`, `runStep`). The spike kept `ProgramRunner`'s rule for each; no test told them
apart.
1. A seed's or a target's load: `sequence` refuses it by name ("seeds are the test door's"); `ProgramRunner` runs it.
2. An effect: `sequence` counts it as a change and runs it inside the sequence's transaction (`PlanRunner.effect`);
   `ProgramRunner` gives it no transaction and runs it as a script (`PlanRunner.script`), marking the session
   written.
3. A program's own load at its step (`Load.Cadence.AT_STEP`): a change for `sequence`; not for `ProgramRunner.shapeOf`.
4. Result steps: `sequence` requires exactly one; `ProgramRunner` allows none or one.
5. The answer: `sequence` streams what it held in batches of the caller's capacity (`Streamed`); `ProgramRunner`
   streams what it held with `PlanRunner.streamHeld`.
6. The answering statement's mark: `StatementOrigin.STATEMENT` in `ProgramRunner`, none in `sequence`.

## 4. Core's test bodies under each judge

`core/BUILD.bazel` re-runs thirteen packages (`_JUDGED_PACKAGES` and the root) with `-Dlegend.test.judge=DATABASE`
and `=BOTH`. The flag is read in one place, `core/src/test/java/com/legend/testing/Program.java` (`laneJudge`): "the
lane's judge for a body whose test names none". So a lane re-judges the test bodies that go through the test door's
helper and name no judge of their own; every other test runs as before.

Run on the spike tree, with the 64 files on each lane (`bazel test //core:core_tests_judges`): 13 of 13 targets pass
under the database judge alone, 4,248 tests; 13 of 13 under both judges, 4,248 tests. The per-target counts
are in `logs/round2.tsv`.

This is evidence for the plan's decision D11 and no more than that: lite's own test bodies are already judged the
same by the database judge alone. A compatibility door has the host judge only.

## 5. The third seam: what the product's door answers without `Compiler.resolveQuery`

The probe showed that `Compiler.resolveQuery(statements, imports, ctx)` and its three statement-level rewrites
(`compiler/StatementInline`, `validation/ValidateDesugar`, `compiler/LiteralMapUnroll`) are reached only from the
test runner. `SpikeThirdSeamProbeTest.java.txt` asks the product's door (`testing/Lean.run`, the platform's
database) four queries over a model with a one-expression function and a two-statement one, and prints the
answers (`logs/third-seam-probe.txt`): 8, 8, 9, and the rows 4, 6, 8. The product's door answers a call to a
function of two statements without the rewrites. Not asked: a callee that writes or asserts, and `validate(...)`.

## 6. Which of the moved tests test the product (the user's rule of 2026-11-29; plan section 0c.2)

Seventeen of the 64 moved files test a product feature and reach the test runner only through the test door's
helper, `testing/Program`. In the eleven that name nothing else of the test runner, every `Program.last(` was
replaced by `com.legend.testing.Lean.run(` (the product door's helper: same arguments, same result type), the files
were taken off the moved list, and

```
bazel test //core:core_tests_compiler //core:core_tests_exec //core:core_tests_integration //core:core_tests_resolver \
    --test_filter='PctFunctionSuppressionTest|AuditTier1PipelineTest|ExecuteFrameTest|ExecuteInDbDuckDbTest|ExecuteInDbProbeCountTest|Phase1AuditTest|MetamodelMappingStoreTest|MetamodelStoreSubstitutionTest|MetamodelStoreTest|StagedRowsTest|ResolveDeepEmptinessProbeTest'
```

was run on the scratch branch (`claude/step9-plan-spike-xm1q5` at `aaef4de77`). `logs/product-door-swap.txt` is
its result, class by class, with the first words of each kind of failure: 32 of the 65 tests pass through the
product's door; 33 are refused by it by name, because their body holds a statement only a test may write (an
`executeInDb`'s SQL, an effect, a let-bound `execute(...)`, an assert). The six files that pass an option or read a
report only the test door's helper has were not tried.

## 7. The homework of 2026-11-29 (plan section 0d)

Four pieces the user asked for before any slice is built. The results and what they mean are in the plan's section
0d; this is how each was run. `homework-2026-11-29/` holds the three edits as text.

| What | Where | Command | Result |
|---|---|---|---|
| The order-dependent test fails alone on the unmodified tree | `ec4e388b3` | `bazel test //core:core_tests_exec --test_filter='ProgramRunnerTest#aSystemTargetOpensTheSystemOpenersSession'` | Fails: "a session's statements outside a plan's run" (`logs/hw1-baseline-alone.summary.txt`) |
| The same test, fixed, alone | `claude/step9-plan-homework-xm1q5` | The same command | Passes |
| The test-only branch whole | `claude/step9-plan-homework-xm1q5` at `2163620e7` | `bazel test //core:core_tests_exec //core:core_tests_root //core:core_tests_compiler //core:core_tests_integration //core:guardrails //core:guardrails_edge //core:census //core:census_edge` | 8 of 8 pass: 263, 172, 643, 1,966, 82, 228, 41 and 23 tests (`logs/hw3-round.summary.txt`) |
| The test files not tried before | The scratch branch at `688e71167` (`f_homework.py.txt`, and two helpers swapped by hand) | The package targets of the files | `logs/product-door-per-test.tsv`, test by test |
| The null-cell node's maker writing a String literal (`g_nullcell.py.txt`) | `claude/step9-plan-nullcell-xm1q5` at `1a4e4285b` | `bazel test //core:core_edge_tests //core:core_tests_compiler --test_filter='AssertVerdictSpliceTest\|TdsNullTypingPinTest'` | 14 and 2 tests pass |
| The same, one corpus test whose golden holds `^TDSNull()` | Before and after | `bazel run //spec:corpus_one -- duckdb host meta::relational::tests::mapping::selfJoin::testSelfJoinPropertyMapping` | Passes both times |
| The same, the whole DuckDB corpus gate | `claude/step9-plan-nullcell-xm1q5` | `bazel test //spec:corpus_duckdb` | Passes: the verdict check and the four roster comparisons; 2,613 bodies, 2,280 pass, 277 on the committed fail roster, 7 skipped, in 468 seconds (`logs/hw5-corpus-duckdb-nullcell.*`). `logs/tdsnull-corpus-tests.txt` lists the 74 corpus tests that hold a `^TDSNull()` golden |
| The edge's tests under a run hook with no appeals (`h_product_audience.py.txt`) | The scratch branch at `6a6968701` | `bazel test //core:core_edge_tests //core:core_edge_tests_as_legend_engine --jvmopt=-Dlegend.spike.productAudience=true` | Both pass, 1,074 of 1,074 each (`logs/hw6-audience.summary.txt`); the flag was checked in the test's launcher script |

Two traps met on the way:
- `//spec:corpus_one` would not build until `tools/cloud-distdir.sh //spec:corpus_one` had fetched the legend-pure
  source archive (GitHub archives are refused in this kind of container: `docs/CLOUD_SESSIONS.md`).
- The corpus takes the judge `host` alone; `both` is refused by name ("the host judge is the only judge in
  compatibility").

## 8. The first draft's source graphs

The plan's section 1 was measured before Bazel was set up, by scripts over the source text (comments stripped, fully
qualified names matched): which package names which (section 1.6's table), and the judge split (`judge-split.txt`).
Where the probe and a script disagree, the probe is right: it reads what the compiler resolved.
