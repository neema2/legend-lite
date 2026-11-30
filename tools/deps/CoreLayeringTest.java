// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.tools.deps;

import com.legend.testing.Runfile;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE LAYERS OF CORE (execution plan rule 0.12). Every product library in {@code //core} depends on exactly the
 * targets {@code core-layers.txt} lists for it: Bazel's own answer (a genquery of each library's direct {@code deps},
 * which {@code core/layers.bzl} makes for every library of the package) is compared with the committed file, line by
 * line, both ways: a library with no line fails, and so does a line with no library. Java's strict dependencies already stop code
 * from importing a target it does not list; this test stops the LIST from growing unnoticed, so a stage cannot quietly
 * start depending on a later stage (the store resolver on lowering, say) or on the whole compiler.
 *
 * <p>Each rewrite wave ends with its stage carved out as its own target and its line moved toward the plan's target
 * map; a removed edge is recorded by deleting it here, a new one only with the plan item that allows it.
 */
class CoreLayeringTest {

    @Test
    void everyCoreLibraryDependsOnExactlyItsListedLayers() throws IOException {
        Map<String, String> expected = new LinkedHashMap<>();
        for (String line : Files.readAllLines(Runfile.property("core.layers"))) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            String[] parts = line.split("\t", -1);
            expected.put(parts[0], parts.length > 1 ? normalise(List.of(parts[1].split(" "))) : "");
        }
        assertTrue(expected.size() >= 20, "core-layers.txt lists " + expected.size() + " targets — the guard is not looking");
        // each layer_<target> genquery output, by its runfiles path
        Map<String, Path> layerFiles = new LinkedHashMap<>();
        for (String rlocationpath : System.getenv("CORE_LAYER_FILES").split(" ")) {
            if (rlocationpath.isBlank()) continue;
            if (!rlocationpath.contains("/layer_")) {
                throw new IllegalStateException("CORE_LAYER_FILES holds " + rlocationpath + ", no layer query");
            }
            layerFiles.put(rlocationpath.substring(rlocationpath.lastIndexOf("/layer_") + "/layer_".length()),
                    Runfile.of(rlocationpath));
        }
        // every core library (core/layers.bzl queries each one) has its policy line: a new library is a decision
        List<String> drift = new ArrayList<>();
        for (String library : layerFiles.keySet()) {
            if (!expected.containsKey(library)) {
                drift.add("//core:" + library + " is a core library with no line in tools/deps/core-layers.txt"
                        + " (add its allowed layers, or name it in core/BUILD.bazel's not_layers with why)");
            }
        }
        for (Map.Entry<String, String> e : expected.entrySet()) {
            String target = e.getKey();
            Path layer = layerFiles.get(target);
            if (layer == null) {
                drift.add("core-layers.txt lists " + target + ", which is no core library (core/layers.bzl made no"
                        + " layer_" + target + "): delete its line, or take it out of core/BUILD.bazel's not_layers");
                continue;
            }
            String actual = normalise(Files.readAllLines(layer));
            if (!actual.equals(e.getValue())) {
                TreeSet<String> added = new TreeSet<>(List.of(actual.split(" ")));
                added.removeAll(List.of(e.getValue().split(" ")));
                TreeSet<String> removed = new TreeSet<>(List.of(e.getValue().split(" ")));
                removed.removeAll(List.of(actual.split(" ")));
                added.remove("");
                removed.remove("");
                drift.add("//core:" + target
                        + (added.isEmpty() ? "" : " NOW DEPENDS ON " + added
                                + " (allowed only if the plan's target map allows it; add it to core-layers.txt with the plan item)")
                        + (removed.isEmpty() ? "" : " NO LONGER DEPENDS ON " + removed
                                + " (delete it from core-layers.txt in the same push)"));
            }
        }
        assertEquals(List.of(), drift, "the layers of //core changed");
    }

    /** The test runner's libraries in {@code //core} (step 9's S1, 2026-11-30; core/BUILD.bazel's _TEST_RUNNER_TARGETS):
     *  what plans, runs and judges a Pure test body. They leave the package in step 9's S5. ({@code exec_program} left
     *  the list with S8, 2026-11-30: folded into exec as its one walker.) */
    private static final List<String> TEST_RUNNER = List.of(
            "test_plan", "testplan", "testexec", "test_execution", "test", "probe");

    /** Count 6 of step 9's ledger (docs/records/step-9-PLAN-2026-11-28.md, section 3): the core libraries outside the
     *  test runner whose listed layers name one of its libraries. 1 since S1 (2026-11-30: testdatagen's tie to test_plan
     *  cut, lite_v1's unused testdatagen dropped): {@code edge}, through test_plan and testplan. 0 since S3
     *  (2026-11-30): the shipped edge's test-facing classes went to the harness. It goes up only on the user's own
     *  word, quoted beside it. Counted from core-layers.txt, which the test above holds to what Bazel resolves. */
    private static final int CORE_LIBRARIES_NAMING_THE_TEST_RUNNER = 0;

    @Test
    void noCoreLibraryOutsideTheTestRunnerNamesIt_butTheCounted() throws IOException {
        List<String> naming = new ArrayList<>();
        for (String line : Files.readAllLines(Runfile.property("core.layers"))) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            String[] parts = line.split("\t", -1);
            if (TEST_RUNNER.contains(parts[0]) || parts.length < 2) {
                continue;
            }
            TreeSet<String> named = new TreeSet<>(List.of(parts[1].split(" ")));
            named.retainAll(TEST_RUNNER);
            if (!named.isEmpty()) {
                naming.add(parts[0] + " " + named);
            }
        }
        assertEquals(CORE_LIBRARIES_NAMING_THE_TEST_RUNNER, naming.size(), "the core libraries outside the test runner"
                + " that name one of its libraries: " + naming + ". Fewer: lower the pin in this change. More: the core"
                + " came to depend on the test runner, which needs the user's own word (step 9's ledger, count 6)");
    }

    @Test
    void theCoresUmbrellaCarriesNoTestRunner() throws IOException {
        TreeSet<String> exported = new TreeSet<>(List.of(
                normalise(Files.readAllLines(Runfile.property("core.umbrella_exports"))).split(" ")));
        assertTrue(exported.size() >= 20, "//core:core exports " + exported + " -- the guard is not looking");
        exported.retainAll(TEST_RUNNER);
        assertEquals(new TreeSet<String>(), exported, "//core:core exports the test runner's " + exported + " (step 9's"
                + " S1, 2026-11-30: a consumer that runs Pure test bodies names //core:test_runner; the core's umbrella"
                + " carries none of it)");
    }

    /** Bazel labels to the file's short names, sorted, one space apart. */
    private static String normalise(List<String> labels) {
        TreeSet<String> out = new TreeSet<>();
        for (String l : labels) {
            String s = l.strip();
            if (s.isEmpty()) {
                continue;
            }
            s = s.replaceFirst("^//core:", "")
                    .replaceFirst("^//base(:base)?$", "base")
                    .replaceFirst("^//json(:json)?$", "json")
                    // track A, 2026-10-29: the Arrow IPC framer, the third module below core
                    .replaceFirst("^//arrow_ipc(:arrow_ipc)?$", "arrow_ipc");
            out.add(s);
        }
        return String.join(" ", out);
    }
}
