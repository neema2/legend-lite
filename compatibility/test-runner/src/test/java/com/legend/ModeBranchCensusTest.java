// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.domain.JavaCall;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.importer.ClassFileImporter;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * G6, REPORT-ONLY (S0 of the presentation program, 2026-11-18; carried into the compatibility program as slice 0.2,
 * docs/records/compat-program-plan-2026-11-19.md on claude/compat-program): the core holds no modes (CP-1, ruled
 * 2026-11-19) -- compatibility enters through the translator and leaves through the formatters -- so no product code
 * may branch on which edge style a plan is in. This census counts today's branches on "which edge style" by their
 * call sites in the product's and the edge's jars, and writes them to {@code mode_branch_census.txt} in the test's
 * outputs: the {@code Boolean.getBoolean} switches (PureText.recording's went with stage B's B1, 2026-11-20;
 * {@code PureText.isEdgeStyle} and {@code PlanStyle.answers}, until step 9's S7 {@code judgesEngineText}, with the
 * one-edition program's L8, 2026-12-02, census C09: the SQL-text arm is installed by the harness's door, never asked of a
 * style) (the engine scan order's among them). It fails only when it
 * cannot see a planted branch; it reports until the program's guard phase makes the count a shrink-only ratchet that
 * ends at 0. It does not count {@code PlanStyle.twoForm} or {@code facet} calls, {@code LoweringForms} or the
 * {@code Feature} flags: the program's strand ratchet counts those (the review of PR #123, 2026-11-19).
 */
@Tag("guardrail")
class ModeBranchCensusTest {

    /** Today's branches, by the method each call site calls (owner and name). */
    static final List<String> BRANCHES = List.of(
            // (com.legend.edge.PureText.isEdgeStyle and com.legend.model.ConnectionData.answers, until step 9's S7
            // PlanStyle.judgesEngineText: deleted 2026-12-02, the one-edition program's L8, census C09)
            // (com.legend.edge.PureText.recording: deleted 2026-11-20 with stage B's B1)
            "java.lang.Boolean.getBoolean");

    /** Each branch's call sites ({@code Class.method(line)}) in {@code classes}, the planted class's left out. */
    static Map<String, List<String>> sites(JavaClasses classes) {
        Map<String, List<String>> out = new TreeMap<>();
        for (String b : BRANCHES) {
            out.put(b, new ArrayList<>());
        }
        for (JavaClass c : classes) {
            for (JavaCodeUnit u : c.getCodeUnits()) {
                for (JavaCall<?> call : u.getCallsFromSelf()) {
                    List<String> at = out.get(call.getTargetOwner().getName() + "." + call.getName());
                    if (at != null) {
                        at.add(u.getOwner().getName() + "." + u.getName() + "(" + call.getLineNumber() + ")");
                    }
                }
            }
        }
        return out;
    }

    private static JavaClasses productAndEdge() {
        List<java.util.jar.JarFile> jars = new ArrayList<>();
        try {
            for (String property : List.of("legend.product.jars", "legend.edge.jars")) {
                for (Path jar : com.legend.testing.Runfile.listed(property)) {
                    jars.add(new java.util.jar.JarFile(jar.toFile()));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars);
    }

    @Test
    void todaysBranchesAreCounted() throws IOException {
        JavaClasses read = productAndEdge();
        Map<String, List<String>> sites = sites(read);
        StringBuilder report = new StringBuilder("# G6 (report-only, S0): today's branches on which edge style, by call"
                + " site\n");
        int total = 0;
        for (Map.Entry<String, List<String>> e : sites.entrySet()) {
            report.append(e.getKey()).append('\t').append(e.getValue().size()).append('\n');
            for (String site : e.getValue()) {
                report.append("  ").append(site).append('\n');
            }
            total += e.getValue().size();
        }
        report.append("total\t").append(total).append('\n');
        System.out.println("[G6] " + total + " call sites of today's mode branches (report-only)");
        String dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
        if (dir != null) {
            Files.writeString(Path.of(dir, "mode_branch_census.txt"), report, StandardCharsets.UTF_8);
        }
        // (until 2026-12-02 the census's sight was checked by today's isEdgeStyle callers, deleted with L8's C09: it is
        // checked by the edge's style class, which it must read)
        assertTrue(read.contain(com.legend.edge.PureText.class),
                "the census reads the edge's jar: a census that does not reads the wrong jars");
    }

    /** A planted branch: the census must see it. */
    static final class PlantedBranch {
        /** A name no run sets (held in a constant, so the harness's property scan reads no new property here). */
        private static final String NAMED = "a planted branch";

        static boolean branches() {
            return Boolean.getBoolean(NAMED);
        }
    }

    @Test
    void aPlantedBranchIsSeen() {
        Map<String, List<String>> sites = sites(new ClassFileImporter().importClasses(PlantedBranch.class));
        assertTrue(sites.get("java.lang.Boolean.getBoolean").stream().anyMatch(s -> s.contains("PlantedBranch")),
                sites.toString());
    }
}
