#!/usr/bin/env python3
# Copyright 2026 Legend Contributors
# SPDX-License-Identifier: Apache-2.0
"""Step 9's S5, the hand half: core/BUILD.bazel after tools/step9/move.py. Run once, after the move, from the root."""
import re
import sys

P = "core/BUILD.bazel"
s = open(P, encoding="utf-8").read()


def cut(start, end, new=""):
    """Replace the text from `start` through the first `end` after it (both unique) with `new`."""
    global s
    assert s.count(start) == 1, ("start", start[:80], s.count(start))
    i = s.index(start)
    j = s.index(end, i) + len(end)
    s = s[:i] + new + s[j:]


def rep(old, new, count=1):
    global s
    assert s.count(old) == count, ("rep", old[:100], s.count(old))
    s = s.replace(old, new)


# --- the load of the runner's list: the list moved to test-runner/runner_tests.bzl
rep('load(":test_runner_tests.bzl", "TEST_RUNNER_TEST_SRCS", "runner_test_classes", "runner_test_packages")\n', "")

# --- the test plan's records
cut("# THE TEST PLAN'S RECORDS (docs/PLAN_AS_DATA_2026_11_07.md 2.1",
    'legend_java_library(name = "test_plan", srcs = glob(["src/main/java/com/legend/testexecutionplan/*.java"]), deps = ["//base", "//json", ":error", ":execution_plan", ":sql", ":values"])\n',
    "# (THE TEST PLAN'S RECORDS, :test_plan: //test-runner:test_plan since step 9's S5, 2026-11-30)\n")

# --- the test's run
cut("# THE TEST'S RUN (docs/PLAN_AS_DATA_2026_11_07.md 2.9 and section 11's slice 5, 2026-11-09): a test plan run on its",
    '            ":test_plan", ":values"],\n)\n',
    "# (THE TEST'S RUN, :testexec: //test-runner:testexec since step 9's S5, 2026-11-30)\n")

# --- the test body's door, the test-planning library
cut("# THE TEST BODY'S DOOR and its options: a body planned by testplan's entry (TestPlanner), run by testexec's",
    '        ":testdatagen", ":validation", ":values",\n    ],\n)\n',
    "# (THE TEST BODY'S DOOR, :test_execution, and THE TEST-PLANNING LIBRARY, :testplan: //test-runner's since step 9's S5,\n"
    "# 2026-11-30)\n")

# --- legend-engine's service tests and the Pure test runner
cut("# the service tests' three files in the edge's harness root (2026-11-26, the edition program's step 9, slice 1)\n",
    '":test_execution", ":execution_plan", ":testexec", ":model", ":planner", ":protocol", ":result", ":sql", ":test_plan", ":values"],\n)\n',
    "# (legend-engine's service tests, :edge_service_tests: //compatibility/test-runner:service_tests since step 9's S5,\n"
    "# 2026-11-30; the Pure test runner, :test: //test-runner:test)\n")
# (the cut above ends at :test's deps, the block after :edge_service_tests': both go)

# --- the core's libraries and the test runner's
rep("""# THE CORE'S LIBRARIES (step 9's S1, 2026-11-30, docs/records/step-9-PLAN-2026-11-28.md): the product, and no test
# runner. The test runner's libraries are _TEST_RUNNER_TARGETS below, a consumer that runs Pure test bodies names
# :test_runner; until step 9's S5 moves them to test-runner/, they live in this package.""",
    """# THE CORE'S LIBRARIES (step 9's S1, 2026-11-30, docs/records/step-9-PLAN-2026-11-28.md): the product, and no test
# runner. The test runner's libraries are //test-runner's since step 9's S5 (2026-11-30); a consumer that runs Pure test
# bodies names //test-runner:test_runner.""")
cut("# THE TEST RUNNER'S LIBRARIES (step 9's S1, 2026-11-30): what plans, runs and judges a Pure test body (the test plan,",
    '_TEST_RUNNER_TARGETS = [":test_plan", ":testplan", ":testexec", ":test_execution", ":test", ":probe"]\n',
    """# THE TEST RUNNER'S LIBRARIES (step 9's S1, 2026-11-30; //test-runner's since S5): what plans, runs and judges a Pure
# test body, and the one piece of the core only it uses today (the decision probe, :probe). The product's guards still
# judge them as they did (product_jars) until step 9's S6 gives the test runner its own guard target.
_TEST_RUNNER_TARGETS = ["//test-runner:test_plan", "//test-runner:testplan", "//test-runner:testexec",
                        "//test-runner:test_execution", "//test-runner:test", ":probe"]
""")
cut("# THE TEST RUNNER'S UMBRELLA (step 9's S1, 2026-11-30): it compiles nothing and exports _TEST_RUNNER_TARGETS, for the",
    '    visibility = ["//pct:__pkg__", "//spec:__pkg__"],\n)\n',
    "# (THE TEST RUNNER'S UMBRELLA, :test_runner: //test-runner:test_runner since step 9's S5, 2026-11-30)\n")

# --- the edge's test harness
cut("# THE EDGE'S TEST HARNESS (2026-11-26, the edition program's step 9, slice 1; the brief",
    '            ":test_execution", ":test_plan", ":testexec", ":testplan", ":values"],\n)\n',
    "# (THE EDGE'S TEST HARNESS, :edge_harness: //compatibility/test-harness:test_harness since step 9's S5, 2026-11-30;\n"
    "# its door and audience for a legend-engine project's own tests //compatibility/test-runner:test_runner)\n")

# --- core's tests: the runner's list no longer under core/src/test
rep("        ] + EDGE_TEST_SRCS + TEST_RUNNER_TEST_SRCS,\n", "        ] + EDGE_TEST_SRCS,\n")
cut("# THE TEST RUNNER'S TESTS (step 9's S4, 2026-11-30): the core test files that run a Pure test body, by the explicit\n",
    '        "@maven_test//:org_junit_jupiter_junit_jupiter_params",\n    ],\n)\n',
    "# (THE TEST RUNNER'S TESTS, :core_runner_tests_lib: //test-runner:runner_tests_lib since step 9's S5, 2026-11-30)\n")

# --- the edge's tests' library: the harness and the runner from where they went
rep('''        ":edge_harness",
        # legend-engine's service tests (D1.4, 2026-11-15: ServiceTestRunner moved to the edge)
        ":edge_service_tests",''',
    '''        "//compatibility/test-harness:test_harness",
        # legend-engine projects' own tests (step 9's S5, 2026-11-30: compatibility/test-runner) and legend-engine's
        # service tests (D1.4, 2026-11-15: ServiceTestRunner moved to the edge)
        "//compatibility/test-runner:test_runner",
        "//compatibility/test-runner:service_tests",''')
rep('''        # the test runner (step 9's S1, 2026-11-30: off the core's umbrella)
        ":test_runner",''', '''        # the test runner (step 9's S1, 2026-11-30: off the core's umbrella; test-runner/ since S5)
        "//test-runner:test_runner",''')
rep('''        ":test_program",
        ":core_runner_tests_lib",''', '''        "//test-runner:test_program",
        "//test-runner:runner_tests_lib",''')

# --- the runner's test targets moved to //test-runner
cut("# THE TEST RUNNER'S TESTS (step 9's S4, 2026-11-30): test-runner/runner_tests.bzl's classes, one target per package as the\n",
    '    visibility = ["//gates:__pkg__"],\n)\n',
    "# (THE TEST RUNNER'S TESTS' TARGETS, core_runner_tests_<package> and their suite: //test-runner:runner_tests_<package>\n"
    "# and //test-runner:runner_tests since step 9's S5, 2026-11-30)\n")
cut('[junit_test(\n    name = "core_runner_tests_integration_" + lane,\n',
    ') for lane, (data, flags, tags, compatible) in _CORE_LANES.items()]\n',
    "# (the test runner's lanes: //test-runner:runner_tests_integration_<lane> since step 9's S5, 2026-11-30)\n")
rep('            [":core_runner_tests_integration_" + lane for lane in ["sqlite", "h2"]] +\n',
    '            ["//test-runner:runner_tests_integration_" + lane for lane in ["sqlite", "h2"]] +\n')

# --- the judge matrix: the runner's classes run in //test-runner's targets
cut("_JUDGED_PACKAGES = [p for p in [",
    ') for judge in ["DATABASE", "BOTH"]]\n',
    "# (the judged targets: //test-runner:runner_tests_<package>_judge_<judge> since step 9's S5, 2026-11-30, its\n"
    "# _JUDGED_PACKAGES with them)\n")
rep('''    tests = [":core_tests_" + p + "_judge_" + judge.lower() for p in _JUDGED_PACKAGES + ["root"]
             for judge in ["DATABASE", "BOTH"]],''',
    '''    tests = ["//test-runner:runner_tests_" + p + "_judge_" + judge.lower() for p in judged_packages() + ["root"]
             for judge in ["DATABASE", "BOTH"]],''')
rep('load(":edge_tests.bzl", "EDGE_TEST_SRCS", "edge_test_classes", "product_tests_closure")\n',
    'load(":edge_tests.bzl", "EDGE_TEST_SRCS", "edge_test_classes", "product_tests_closure")\n'
    'load("//test-runner:runner_tests.bzl", "judged_packages")\n')

# --- the helper's library
cut("# THE TEST DOOR'S HELPER (step 9's S4, 2026-11-30): testing/Program, which runs a Pure test body through the test door,\n",
    '        "@maven_test//:org_junit_jupiter_junit_jupiter_api",\n    ],\n)\n',
    "# (THE TEST DOOR'S HELPER, :test_program: //test-runner:test_program since step 9's S5, 2026-11-30)\n")

# --- the guards: the harness's one file, the runner's tests' library
rep('        "src/edge_harness/java/com/legend/compat/HarnessText.java",\n',
    '        "//compatibility/test-harness:src/main/java/com/legend/compat/HarnessText.java",\n', count=2)
rep('        "-Dcore.duckdb_dialect=$(rlocationpath src/edge_harness/java/com/legend/compat/HarnessText.java)",\n',
    '        "-Dcore.duckdb_dialect=$(rlocationpath //compatibility/test-harness:src/main/java/com/legend/compat/HarnessText.java)",\n',
    count=2)
rep('''        # the guards that hold a class literal of the test runner are on its test list until step 9's S6 splits them
        ":core_runner_tests_lib",''', '''        # the guards that hold a class literal of the test runner are on its test list until step 9's S6 splits them
        "//test-runner:runner_tests_lib",''')
rep('    runtime_deps = [":core_tests_lib", ":core_runner_tests_lib"],\n',
    '    runtime_deps = [":core_tests_lib", "//test-runner:runner_tests_lib"],\n')
rep('''        # the ladder runs Pure test bodies: its renderer is on the test runner's test list (step 9's S4, 2026-11-30)
        ":core_runner_tests_lib",''', '''        # the ladder runs Pure test bodies: its renderer is the test runner's test (step 9's S4 and S5, 2026-11-30)
        "//test-runner:runner_tests_lib",''')
rep('''        # the test runner (step 9's S1, 2026-11-30: off the core's umbrella, so a library that runs a test body names it)
        ":test_runner",''', '''        # the test runner (step 9's S1, 2026-11-30: off the core's umbrella, so a library that runs a test body names it)
        "//test-runner:test_runner",''')

# --- the edge's jars
rep('''        ":edge",
        ":edge_harness",
        ":edge_server",
        ":edge_service_tests",
        ":edge_store_words",''', '''        ":edge",
        # (the harness and legend-engine projects' own tests, compatibility/ since step 9's S5, 2026-11-30)
        "//compatibility/test-harness:test_harness",
        "//compatibility/test-runner:service_tests",
        "//compatibility/test-runner:test_runner",
        ":edge_server",
        ":edge_store_words",''')

# --- the declared sources: the test runner's and compatibility's trees beside the core's
rep('''    srcs = _CORE_READS + ["//python:census_src"],''',
    '''    # + the test runner's and compatibility's trees (step 9's S5, 2026-11-30: moved out of core/src; the guards read
    # them where their files went, SourceFiles.withMoved)
    srcs = _CORE_READS + _MOVED_READS + ["//python:census_src"],''')
rep('''_CENSUS_READS = _CORE_READS + [''', '''# the trees that left core/src with step 9's S5 (2026-11-30): every guard that read them under core/ reads them there
_MOVED_READS = ["//compatibility/test-harness:srcs", "//compatibility/test-runner:srcs", "//test-runner:srcs"]

_CENSUS_READS = _CORE_READS + _MOVED_READS + [''')

# --- the layers' named exceptions: the targets that left
for name in ["test_runner", "edge_harness", "edge_service_tests", "core_runner_tests_lib", "test_program"]:
    m = re.search(r'\n(    #[^\n]*\n)*    "' + name + r'": "[^\n]*",\n', s)
    assert m, name
for line in [
    '''    "test_runner": "the test runner's umbrella (step 9's S1, 2026-11-30): it exports the test runner's layers",\n''',
    '''    "core_runner_tests_lib": "the test runner's tests' library (test-runner/runner_tests.bzl), not product code",\n''',
    '''    "test_program": "the test door's helper testing/Program.java, shared by core's, the runner's and the edge's tests, not product code",\n''',
    '''    "edge_harness": "the edge's test harness (the appeals' run side, the recorder, the plan's codec), testonly, not product code",\n''',
    '''    "edge_service_tests": "legend-engine's service tests' runner at the edge, testonly since 2026-11-26, not product code",\n''',
]:
    rep(line, "")
rep('''    # 2026-11-30 (step 9's S4): the test runner's tests, and the test door's helper both libraries share\n''', "")
rep('''    # 2026-11-26 (the edition program's step 9, slice 1): the edge's test machinery, testonly -- :edge_harness new, and
    # :edge_service_tests no layer any more (its line left tools/deps/core-layers.txt: an entry moved, not added)\n''',
    '''    # (:test_runner, :edge_harness, :edge_service_tests, :core_runner_tests_lib, :test_program: gone with step 9's S5,
    # 2026-11-30 -- test-runner/ and compatibility/)\n''')

# --- the contract: the core's targets the test runner and compatibility build on, each visible to them (the plan's S5:
# "that list in core/BUILD.bazel is the build's view of the contract")
VISIBLE = ["builtin", "cache", "compiler", "compiler_element_type", "core", "core_tests_lib", "database", "diagnostics",
           "door", "drivers", "edge", "error", "exec", "execution_plan", "lineage", "lowering", "model", "normalizer",
           "parser", "plan", "planner", "platform", "probe", "protocol", "resolver", "result", "setup", "sql",
           "sql_dialect", "test_backends", "test_cases", "testdatagen", "validation", "values"]


def call_extent(at):
    """The [start, end) of the rule call holding index `at`: back to its '(' at depth 0, forward to its ')'."""
    depth = 0
    i = at
    while i > 0:
        i -= 1
        c = s[i]
        if c == ")":
            depth += 1
        elif c == "(":
            if depth == 0:
                break
            depth -= 1
    start = i
    depth = 0
    j = start
    while j < len(s):
        c = s[j]
        if c == "#":
            j = s.index("\n", j)
            continue
        if c == '"':
            j = s.index('"', j + 1) + 1
            continue
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return start, j + 1
        j += 1
    raise AssertionError("no end")


for name in VISIBLE:
    key = 'name = "' + name + '",'
    assert s.count(key) == 1, (name, s.count(key))
    at = s.index(key)
    start, end = call_extent(at)
    call = s[start:end]
    m = re.search(r"(?m)(^    |, )visibility = \[", call)
    if m:
        k = start + m.end()
        s = s[:k] + '":test_machinery", ' + s[k:]
    elif call.count("\n") == 0:
        k = at + len(key)
        s = s[:k] + ' visibility = [":test_machinery"],' + s[k:]
    else:
        k = at + len(key)
        s = s[:k] + '\n    visibility = [":test_machinery"],' + s[k:]

rep('package(default_visibility = ["//visibility:private"])\n', '''package(default_visibility = ["//visibility:private"])

# THE TEST RUNNER AND COMPATIBILITY (step 9's S5, 2026-11-30): the packages that build on the core and that the core never
# names -- the test runner (test-runner/), a legend-engine project's own tests and the tests' harness under the
# compatibility rules (compatibility/). Each core target they build on carries this group in its visibility.
package_group(
    name = "test_machinery",
    packages = ["//compatibility/test-harness", "//compatibility/test-runner", "//test-runner"],
)
''')

open(P, "w", encoding="utf-8").write(s)
print("core/BUILD.bazel rewritten")
