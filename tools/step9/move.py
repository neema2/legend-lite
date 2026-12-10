#!/usr/bin/env python3
# Copyright 2026 Legend Contributors
# SPDX-License-Identifier: Apache-2.0
"""THE MOVE (step 9's S5; docs/records/step-9-PLAN-2026-11-28.md, slice S5): the test runner out of the core's folder.

Run from the repository's root, on a clean tree, on whatever head is current the day it lands (never carried on a
long-lived branch): it renames files -- no line inside a moved Java file changes, so a branch re-based across it keeps
its edits -- and re-points every path row that names a moved file, in the guards, the build files and the lists. What
it does not do is this commit's own, written beside it: the new packages' BUILD files, core/BUILD.bazel's targets, the
guards whose rows name a FOLDER that splits in two, and the layers' files.

Where each thing goes:
  test-runner/src/main/java/com/legend/   the test runner: the packages testplan, testexec, testexecutionplan, test,
                                          and the doors TestExecution and ExecuteOptions
  test-runner/src/test/java/              the core's tests of the test runner (core/test_runner_tests.bzl's list,
                                          which moves to test-runner/runner_tests.bzl) and the test door's helper
                                          testing/Program.java
  compatibility/test-runner/src/main/     running a legend-engine project's own tests: product, by the user's ruling D12
                                          ("Yes running engine user tests is product") -- the test-body door, the third
                                          audience, the compatibility host forms, the printed sides and the replay gates
                                          the door reads, and legend-engine's service test runner
  compatibility/test-harness/src/main/    the tests' harness (testonly): the SQL-text assert's arm, the appeals and
                                          their referee, the recorder, the plan's codec, the corpus's dialect hooks
"""
import os
import re
import subprocess
import sys

MAIN = "core/src/main/java/com/legend/"
HARNESS = "core/src/edge_harness/java/com/legend/edge/"
RUNNER_PACKAGES = ["testplan", "testexec", "testexecutionplan", "test"]
DOORS = ["TestExecution.java", "ExecuteOptions.java"]
# running a legend-engine project's own tests: product (D12); every other harness file is the tests' harness
COMPAT_RUNNER = ["CompiledPureHostForms", "EngineProjectAudience", "EngineSubstitutes", "PrintedSides", "ReplayGates",
                 "UpstreamPrints", "UpstreamTestBodies", "EqualToJson", "ServiceTestRunner", "TdsObjectsWriter"]
# (the referee's database, testbackend's EngineH2Referee and RefereeBackend, stays with the tests' backends until S7: the
# backends' list names it -- TestBackends.referee(), of(session) -- so its move is a change of the backends', not a rename)


def git(*args):
    subprocess.run(["git", *args], check=True)


def mv(src, dst):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    git("mv", src, dst)


def runner_test_list():
    text = open("core/test_runner_tests.bzl", encoding="utf-8").read()
    return re.findall(r'"(src/test/java/[^"]+\.java)"', text)


def moves():
    """(old path, new path) for every file that moves."""
    out = []
    for pkg in RUNNER_PACKAGES:
        for name in sorted(os.listdir(MAIN + pkg)):
            out.append((MAIN + pkg + "/" + name, "test-runner/src/main/java/com/legend/" + pkg + "/" + name))
    for door in DOORS:
        out.append((MAIN + door, "test-runner/src/main/java/com/legend/" + door))
    for src in runner_test_list() + ["src/test/java/com/legend/testing/Program.java"]:
        out.append(("core/" + src, "test-runner/" + src))
    out.append(("core/test_runner_tests.bzl", "test-runner/runner_tests.bzl"))
    for name in sorted(os.listdir(HARNESS)):
        root = "compatibility/test-runner" if name[:-len(".java")] in COMPAT_RUNNER else "compatibility/test-harness"
        out.append((HARNESS + name, root + "/src/main/java/com/legend/edge/" + name))
    for dirpath, _, files in os.walk("core/src/edge_harness/resources"):
        for name in files:
            old = os.path.join(dirpath, name)
            out.append((old, old.replace("core/src/edge_harness/resources", "compatibility/test-harness/src/main/resources")))
    return out


# the trees whose text names a moved file by path (documentation is history and is not rewritten)
REWRITTEN = ("core", "spec", "pct", "tools", "gates", "testing", "wasm", "native", "parser-equivalence", ".github")
TEXT = (".java", ".bazel", ".bzl", ".txt", ".tsv", ".yml", ".yaml", ".json", ".py", ".sh")


def rewrite(pairs):
    files = subprocess.run(["git", "ls-files", *REWRITTEN], check=True, capture_output=True, text=True).stdout.split()
    # a moved Java file keeps every line (a branch re-based across the move keeps its edits: git follows a rename whose
    # content is unchanged); none reads a source by path (checked 2026-11-30), so its comments keep the old paths as
    # history. A moved build list (runner_tests.bzl) is re-pointed.
    files += [p for _, p in pairs if p.endswith(TEXT) and not p.endswith(".java")]
    by_old = {old: new for old, new in pairs}
    moved_java = {new for _, new in pairs if new.endswith(".java")}
    package = re.compile(r"core/src/main/java/com/legend/(" + "|".join(RUNNER_PACKAGES) + r")(?=[/\"])")
    changed = 0
    for path in sorted(set(files)):
        if not path.endswith(TEXT) or not os.path.exists(path) or path == "tools/step9/move.py" or path in moved_java:
            continue
        text = open(path, encoding="utf-8").read()
        new = text
        for old, dst in by_old.items():
            if old in new:
                new = new.replace(old, dst)
        new = package.sub(lambda m: "test-runner/src/main/java/com/legend/" + m.group(1), new)
        for door in DOORS:
            new = new.replace(MAIN + door, "test-runner/src/main/java/com/legend/" + door)
        if new != text:
            open(path, "w", encoding="utf-8").write(new)
            changed += 1
    return changed


def main():
    if subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True).stdout.strip():
        sys.exit("the tree is not clean: run the move on a clean head")
    pairs = moves()
    for old, new in pairs:
        mv(old, new)
    print("moved", len(pairs), "files; re-pointed paths in", rewrite(pairs), "files")


if __name__ == "__main__":
    main()
