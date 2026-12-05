// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A LOST PRECISION FACT FAILS LOUD (the orchestrator's close of form A's first risk, 2026-12-05): the type-checker
 * writes a fact on every {@code DateTime} or {@code Date} node once a body is inlined -- its digits, or
 * {@link ExprType#UNKNOWN_DIGITS} -- so a node rebuilt without it is told apart from an unknown precision, and the
 * planner and the lowering, which read it through {@link ExprType#writtenDigits()}, refuse it by name: never trimmed,
 * never answered at another precision.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class DatePrecisionFactLostTest {

    /** A rebuilt node: the type and multiplicity alone, as {@code new ExprType(type, multiplicity)} writes them. */
    @Test
    void aDateTimeNodeRebuiltWithoutItsFactIsRefusedByName() {
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new ExprType(Type.Primitive.DATE_TIME, Multiplicity.Bounded.ONE).writtenDigits());
        assertTrue(e.getMessage().contains("without the precision fact") && e.getMessage().contains("never trimmed"),
                e.getMessage());
        assertThrows(IllegalStateException.class,
                () -> new ExprType(Type.Primitive.DATE, Multiplicity.Bounded.ONE).writtenDigits());
    }

    @Test
    void unknownAndStatedAreWrittenFacts_andOtherTypesCarryNone() {
        ExprType t = new ExprType(Type.Primitive.DATE_TIME, Multiplicity.Bounded.ONE);
        assertEquals(OptionalInt.empty(), t.withStatedDigits(ExprType.UNKNOWN_DIGITS).writtenDigits());
        assertEquals(OptionalInt.of(3), t.withStatedDigits(3).writtenDigits());
        assertEquals(OptionalInt.empty(), ExprType.one(Type.Primitive.STRICT_DATE).writtenDigits());
        assertEquals(t, t.withStatedDigits(3), "two types are the same type whatever their digits");
    }

    /** The typed tree BEFORE the inlining funnel carries no fact: read there, its DateTime root is the lost case. The
     *  same query, planned, answers at its written digits on lite's door and legend-pure's. */
    @Test
    void theTreeBeforeTheFunnelHasNoFact_thePlannedQueryAnswersAtItsDigits() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        String query = "|%2015-04-15T13:11:11.250";
        try (Connection c = backend.open()) {
            com.legend.TypedQuery typed = com.legend.Compiler.query(com.legend.Compiler.compileModel(
                    LaneFloor.model(model, c)), query);
            assertThrows(IllegalStateException.class, () -> typed.resultType().writtenDigits());
            String lite = Lean.run(model, query, StorelessRuntime.RUNTIME, c).text();
            assertTrue(lite.contains("13:11:11.250"), lite);
        }
        String pure = Lean.runAt(model, query, StorelessRuntime.RUNTIME, backend,
                com.legend.testing.EdgeDoors.PURE).text();
        assertTrue(pure.contains("13:11:11.250"), pure);
    }
}
