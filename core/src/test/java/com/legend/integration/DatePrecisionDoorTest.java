// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A FRACTIONAL date() WHERE NO ROOT STATES ITS DIGITS (the datetime-precision spike's second audit, S-a, 2026-12-05): a
 * {@code date(...)} whose second is a written Float, inside a lambda ({@code map}), is answered with its written digits
 * on the product road and at legend-pure's door, never refused and never cut. The root's digits are unknown there (a
 * computed list), so the reader presents the value as read.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class DatePrecisionDoorTest {

    private static final String QUERY = "|[1, 2]->map(x|date(2015, 4, 15, 13, 11, 11.338))";

    @Test
    void aFractionalDateUnderMapKeepsItsDigits_productAndLegendPuresDoor() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        try (Connection c = backend.open()) {
            String product = Lean.run(model, QUERY, StorelessRuntime.RUNTIME, c).text();
            assertTrue(product.contains("13:11:11.338"), backend.name() + " product: " + product);
        }
        String pure = Lean.runAt(model, QUERY, StorelessRuntime.RUNTIME, backend,
                com.legend.testing.EdgeDoors.PURE).text();
        assertTrue(pure.contains("13:11:11.338"), backend.name() + " legend-pure's door: " + pure);
    }

    /** adjust by a unit finer than the date holds (RULINGS.md item 13, 2026-12-05): lite and legend-engine's door compute
     *  it in the database; legend-pure's door refuses it where the code is typed ({@code AdjustUnitsEditionTest}). */
    @Test
    void adjustByAFinerUnit_liteAndLegendEngineCompute_legendPureRefuses() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        String query = "|%2015-04-15T13:11:11->adjust(1, DurationUnit.MILLISECONDS)";
        try (Connection c = backend.open()) {
            String lite = Lean.run(model, query, StorelessRuntime.RUNTIME, c).text();
            assertTrue(lite.contains("13:11:11.001"), backend.name() + " lite: " + lite);
        }
        String engine = Lean.runAt(model, query, StorelessRuntime.RUNTIME, backend,
                com.legend.testing.EdgeDoors.ENGINE).text();
        assertTrue(engine.contains("13:11:11.001"), backend.name() + " legend-engine's door: " + engine);
        RuntimeException pure = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> Lean.runAt(model, query, StorelessRuntime.RUNTIME, backend, com.legend.testing.EdgeDoors.PURE));
        assertTrue(String.valueOf(pure.getMessage()).contains("legend-pure refuses a unit finer"),
                backend.name() + " legend-pure's door: " + pure);
    }

    /** adjust of a DateTime is a DateTime (Overloads.refineAdjust; legend-pure declares Date[1], its run-time class a
     *  DateTime: the round-3 audit's S3, recorded in register S118), so its comparison with a day is the strict
     *  equality's: lite's edition refuses it where it is typed, naming the fix; legend-pure's door answers false, as its
     *  door rewrites a cross-type ==; legend-engine's door answers as legend-engine does. */
    @Test
    void adjustOfADateTimeAgainstADay_eachDoor() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        String query = "|%2015-01-01T00:00:00->adjust(1, DurationUnit.DAYS) == %2015-01-02";
        com.legend.error.ModelException lite = org.junit.jupiter.api.Assertions.assertThrows(
                com.legend.error.ModelException.class, () -> {
                    try (Connection c = backend.open()) {
                        Lean.run(model, query, StorelessRuntime.RUNTIME, c);
                    }
                });
        assertTrue(lite.getMessage().contains("== compares DateTime with StrictDate")
                && lite.getMessage().contains("write both sides in one type"), lite.getMessage());
        String pure = Lean.runAt(model, query, StorelessRuntime.RUNTIME, backend,
                com.legend.testing.EdgeDoors.PURE).text();
        assertTrue(pure.contains("false"), backend.name() + " legend-pure's door: " + pure);
        String engine = Lean.runAt(model, query, StorelessRuntime.RUNTIME, backend,
                com.legend.testing.EdgeDoors.ENGINE).text();
        assertTrue(engine.contains("false"), backend.name() + " legend-engine's door: " + engine);
    }

    /** adjust by a unit finer than the date holds, its amount not written (the user's ruling of 2026-12-06, RULINGS.md
     *  item 18, option B): legend-pure's edition checks the amount when it runs -- the date where it is 0, legend-pure's
     *  refusal otherwise -- in one CASE on the amount; lite and legend-engine's door compute it. */
    @Test
    void adjustByAFinerUnitByAnAmountNotWritten_legendPureChecksItWhenItRuns() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("""
                ###Pure
                function x::adj(n: Integer[1]): DateTime[1]
                {
                  %2015-04-15T13:11:11->adjust($n, meta::pure::functions::date::DurationUnit.MILLISECONDS)
                }
                """);
        for (String raised : List.of("|x::adj(1)", "|%2015-04-15T13:11:11->adjust(1 + 1, DurationUnit.MILLISECONDS)")) {
            RuntimeException pure = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                    () -> Lean.runAt(model, raised, StorelessRuntime.RUNTIME, backend, com.legend.testing.EdgeDoors.PURE));
            assertTrue(String.valueOf(pure.getMessage()).contains("legend-pure refuses a unit finer than the date holds"),
                    backend.name() + " legend-pure's door, " + raised + ": " + pure);
            String engine = Lean.runAt(model, raised, StorelessRuntime.RUNTIME, backend,
                    com.legend.testing.EdgeDoors.ENGINE).text();
            assertTrue(engine.contains("13:11:11.00"), backend.name() + " legend-engine's door, " + raised + ": " + engine);
            try (Connection c = backend.open()) {
                String lite = Lean.run(model, raised, StorelessRuntime.RUNTIME, c).text();
                assertTrue(lite.contains("13:11:11.00"), backend.name() + " lite, " + raised + ": " + lite);
            }
        }
        for (String zero : List.of("|x::adj(0)", "|%2015-04-15T13:11:11->adjust(1 - 1, DurationUnit.MILLISECONDS)")) {
            String pure = Lean.runAt(model, zero, StorelessRuntime.RUNTIME, backend,
                    com.legend.testing.EdgeDoors.PURE).text();
            assertTrue(pure.contains("2015-04-15T13:11:11"), backend.name() + " legend-pure's door, " + zero + ": " + pure);
        }
    }

    /** A zero amount through legend-pure's edition's run-time check keeps the date's own digits: the check's raise
     *  states none, so the selection's digits are its answer's (the round-4 audit's F2): x::adj(0)'s plan states the
     *  literal's two digits. */
    @Test
    void theCheckOfAZeroAmountKeepsTheDatesDigits() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("""
                ###Pure
                function x::adj(n: Integer[1]): DateTime[1]
                {
                  %2015-04-15T13:11:11.20->adjust($n, meta::pure::functions::date::DurationUnit.MILLISECONDS)
                }
                """);
        try (Connection c = backend.open()) {
            String plan = com.legend.executionplan.PlanJson.write(com.legend.testing.EdgeDoors.PURE.typed(
                    com.legend.Compiler.query(com.legend.Compiler.compileModel(LaneFloor.model(model, c)), "|x::adj(0)"))
                    .executionPlan(StorelessRuntime.RUNTIME));
            assertTrue(plan.replace(" ", "").contains("\"subsecond\":2"), plan);
        }
    }
}
