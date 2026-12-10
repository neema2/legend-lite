// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.spec.edition.Edition;
import com.legend.normalizer.EmbeddedKeyUnderViewTest;
import com.legend.testing.EdgeDoors;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AN EXTENDING SET THAT NAMES ITS OWN MAIN TABLE IS ADMITTED BY THE CODE'S EDITION (#198, 2026-12-10; the user's words,
 * "Let's do the table fix"): lite's and legend-pure's editions refuse it in legend-pure's words, "Cannot specify main
 * table explicitly for extended mapping [child]" (RelationalInstanceSetImplementationProcessor.java:140), on the model's
 * compile check and on a query through their doors; legend-engine's reads the child's own table
 * (HelperRelationalBuilder.java:2049-2052) and answers, as legend-engine answers all three spellings (run through
 * //tools/engine-runner). The rule is {@code compiler.spec.edition.ExtendedMainTables}; the precedent is
 * {@link PlanHandleEditionTest}. The models are {@link EmbeddedKeyUnderViewTest}'s.
 */
class ExtendedMainTableEditionTest {

    private static final String REFUSED = "Cannot specify main table explicitly for extended mapping [child]";

    private static final String[][] SPELLINGS = {
            {EmbeddedKeyUnderViewTest.PLAIN, "v::r"},
            {EmbeddedKeyUnderViewTest.SUBST, "v::r2"},
            {EmbeddedKeyUnderViewTest.SUBST_INCL, "v::r2"}};

    /** A grandchild that names no table and reads its parent's own (#198's landing audit, M1): refused in lite's and
     *  legend-pure's editions naming the set that names the table, answered in legend-engine's. */
    @Test
    void aSetInheritingTheOwnTableOfAnExtendingSetFollowsEachEdition() throws Exception {
        String refused = "Cannot specify main table explicitly for extended mapping [child]";
        for (Lean.Door door : List.of(Lean.Door.LITE, EdgeDoors.PURE)) {
            var e = assertThrows(RuntimeException.class,
                    () -> EmbeddedKeyUnderViewTest.answer(EmbeddedKeyUnderViewTest.CHAIN, "v::R", "v::r", door));
            assertTrue(String.valueOf(e.getMessage()).contains(refused), String.valueOf(e.getMessage()));
        }
        assertEquals(List.of("1|Acme"),
                EmbeddedKeyUnderViewTest.answer(EmbeddedKeyUnderViewTest.CHAIN, "v::R", "v::r", EdgeDoors.ENGINE));
    }

    @Test
    void theCompileCheckRefusesItInLitesAndPuresEditionsAndAdmitsItInEngines() {
        List<Executable> checks = new ArrayList<>();
        for (String[] s : SPELLINGS) {
            for (Edition e : List.of(Edition.LITE, Edition.PURE)) {
                checks.add(() -> {
                    List<String> errors = Compiler.compileFailures(s[0], e).stream()
                            .map(x -> String.valueOf(x.getMessage())).toList();
                    assertTrue(errors.stream().anyMatch(m -> m.contains(REFUSED)), e + ": " + errors);
                });
            }
            checks.add(() -> assertEquals(List.of(), Compiler.compileFailures(s[0], Edition.ENGINE)));
        }
        assertAll(checks.stream());
    }

    @Test
    void aQueryIsRefusedThroughLitesAndPuresDoorsAndAnswersThroughEngines() {
        List<Executable> checks = new ArrayList<>();
        for (String[] s : SPELLINGS) {
            for (Lean.Door door : List.of(Lean.Door.LITE, EdgeDoors.PURE)) {
                checks.add(() -> {
                    var e = assertThrows(RuntimeException.class,
                            () -> EmbeddedKeyUnderViewTest.answer(s[0], "v::Q", s[1], door));
                    assertTrue(String.valueOf(e.getMessage()).contains(REFUSED), String.valueOf(e.getMessage()));
                });
            }
            checks.add(() -> assertEquals(List.of("1|Acme"),
                    EmbeddedKeyUnderViewTest.answer(s[0], "v::Q", s[1], EdgeDoors.ENGINE)));
        }
        assertAll(checks.stream());
    }
    /** A second row of T the view filters out (#198's landing audit, N1): the parent, over T, reads both rows; the
     *  child, over V, reads one. So legend-engine's edition answering the child with one row shows it reads the
     *  child's own table, where the unfiltered view could not tell (both tables held the one row). */
    private static final String SECOND_ROW = "INSERT INTO T VALUES (2, 'Other', 20)";

    private static String filtered(String model) {
        String out = model.replace("View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME )",
                "Filter ONE (T.ID = 1)\n                             View V ( ~filter ONE ID: T.ID PRIMARY KEY, FNAME: T.FNAME )");
        assertTrue(!out.equals(model), "the view's filter was not written in");
        return out;
    }

    @Test
    void legendEnginesEditionReadsTheChildsOwnTableNotItsParents() throws Exception {
        String plain = filtered(EmbeddedKeyUnderViewTest.PLAIN);
        String chain = filtered(EmbeddedKeyUnderViewTest.CHAIN);
        assertAll(
                // the parent, over T: both rows
                () -> assertEquals(List.of("1|Acme", "2|Other"), EmbeddedKeyUnderViewTest.answer(plain, "v::P", "v::r",
                        EdgeDoors.ENGINE, List.of(SECOND_ROW)).stream().sorted().toList()),
                // the child, over its own V: one row
                () -> assertEquals(List.of("1|Acme"), EmbeddedKeyUnderViewTest.answer(plain, "v::Q", "v::r",
                        EdgeDoors.ENGINE, List.of(SECOND_ROW))),
                // the grandchild reads the child's V
                () -> assertEquals(List.of("1|Acme"), EmbeddedKeyUnderViewTest.answer(chain, "v::R", "v::r",
                        EdgeDoors.ENGINE, List.of(SECOND_ROW))));
    }
}
