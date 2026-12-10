// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.builtin.Pure;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.edition.EditionRules;
import com.legend.model.FunctionId;
import com.legend.testexec.HostEquality;
import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE HOST JUDGE IMPLEMENTS EVERY EQUALITY THE TYPE-CHECKER CAN CHOOSE, AND NO OTHER (P7 of the one-edition program,
 * reworked in its L3, 2026-12-02): a body's plan names the function its code compares by, and the host judge judges by
 * its own implementation of that function ({@link HostEquality}). Its ids are spelled there (the test run depends on no
 * planning library), so they are pinned here against the type-checker's choice for every edition, read from the
 * editions' rows as the core finds them -- a compatibility test, the one place that sees every edition's rows.
 */
class HostEqualityTest {

    private static final FunctionId LITES = FunctionId.of(Pure.EQUAL__ANY_MANY__ANY_MANY);

    /** The function an {@code ==} written in code of {@code edition} compares by, as the type-checker chooses it
     *  ({@code SpecCompiler.equalityFunction}). */
    private static FunctionId chosen(Edition edition) {
        FunctionId editions = EditionRules.comparisonFunction(edition, LITES);
        return editions == null ? LITES : editions;
    }

    @Test
    void everyEditionsEqualityHasTheHostJudgesImplementation_andTheHostImplementsNoOther() {
        Set<String> chosen = new TreeSet<>();
        for (Edition edition : Edition.values()) {
            String id = chosen(edition).qualified();
            chosen.add(id);
            assertEquals(id, HostEquality.of(id).function(), edition.name());
        }
        Set<String> implemented = new TreeSet<>();
        for (HostEquality each : HostEquality.values()) {
            implemented.add(each.function());
        }
        assertEquals(chosen, implemented, "the host judge implements exactly the equalities the type-checker chooses");
    }

    @Test
    void lite_comparesExactNumbersByValue_theDoorsByTheirWrittenType() {
        assertTrue(HostEquality.of(chosen(Edition.LITE).qualified()).exactNumbersByValue(), "1 == 1D in lite");
        for (Edition door : EnumSet.complementOf(EnumSet.of(Edition.LITE))) {
            assertFalse(HostEquality.of(chosen(door).qualified()).exactNumbersByValue(), door + ": 1 == 1D is false");
        }
    }

    @Test
    void aFunctionTheHostDoesNotImplementIsRefusedByName() {
        String eq = FunctionId.of(Pure.EQ__ANY_1__ANY_1).qualified();
        var refused = assertThrows(IllegalArgumentException.class, () -> HostEquality.of(eq));
        assertTrue(refused.getMessage().contains(eq), refused.getMessage());
    }
}
