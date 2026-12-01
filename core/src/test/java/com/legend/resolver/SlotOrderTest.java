// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.resolver;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedJoinSlot;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE ORDER OF A PIPELINE'S STEP JOINS ({@link SlotOrder#byFirstRead}), pinned when its placement became a
 * topological order over dependencies read once (2026-11-29; until then every round of the placement re-read every
 * pending step's condition once per sibling alias). The rule it holds: a step comes after the sibling steps its own
 * condition reads on its left row and after the steps {@code mustFollow} names; among the steps free to come next,
 * the one the query reads first; a step the order does not name after every one it names, in chain order.
 */
class SlotOrderTest {

    private static final ExprType INT = ExprType.one(Type.Primitive.INTEGER);

    private static ExprType row(List<String> columns) {
        List<Type.Column> cols = new ArrayList<>();
        for (String c : columns) {
            cols.add(new Type.Column(c, Type.Primitive.INTEGER, Multiplicity.Bounded.ONE));
        }
        return ExprType.one(Type.relation(new Type.RelationType(cols)));
    }

    /** {@code $s.<alias>}: a read of a sibling step's sub-row on the left row. */
    private static TypedSpec reads(String alias) {
        return new TypedPropertyAccess(new TypedVariable("s", INT), alias, INT);
    }

    /** A pipeline of join slots over a one-column base, bottom-up: each a name and its condition's body. */
    private static TypedSpec pipeline(List<Map.Entry<String, TypedSpec>> steps) {
        List<String> columns = new ArrayList<>(List.of("id"));
        TypedSpec out = new TypedVariable("base", row(columns));
        for (Map.Entry<String, TypedSpec> step : steps) {
            columns.add(step.getKey());
            out = new TypedJoinSlot(out, step.getKey(), new TypedVariable("target", row(List.of("id"))),
                    new TypedLambda(List.of("s", "t"), List.of(step.getValue()), INT), row(columns));
        }
        return out;
    }

    private static List<String> aliases(TypedSpec pipeline) {
        List<String> topDown = new ArrayList<>();
        TypedSpec at = pipeline;
        while (at instanceof TypedJoinSlot js) {
            topDown.add(0, js.alias());
            at = js.source();
        }
        return topDown;
    }

    private static TypedSpec nothing() {
        return new TypedCInteger(1L, INT);
    }

    @Test
    void theStepReadFirstComesFirst_afterTheStepsItsConditionReads() {
        // b's condition reads a's sub-row; the query reads c, then b, then a
        TypedSpec p = pipeline(List.of(Map.entry("a", nothing()), Map.entry("b", reads("a")),
                Map.entry("c", nothing())));
        TypedSpec out = SlotOrder.byFirstRead(p, List.of("c", "b", "a"), Map.of());
        assertEquals(List.of("c", "a", "b"), aliases(out));
        // each step's row is the row beneath it plus its own column
        assertEquals(List.of("id", "c", "a", "b"), Type.requireRelationSchema(out.info().type()).columns().stream()
                .map(Type.Column::name).toList());
    }

    @Test
    void anOrderThatMovesNothingAnswersThePipelineItself() {
        TypedSpec p = pipeline(List.of(Map.entry("a", nothing()), Map.entry("b", reads("a")),
                Map.entry("c", nothing())));
        assertSame(p, SlotOrder.byFirstRead(p, List.of("a", "b", "c"), Map.of()));
        assertSame(p, SlotOrder.byFirstRead(p, List.of(), Map.of()));
    }

    @Test
    void aStepTheOrderDoesNotNameComesAfterEveryOneItNames_inChainOrder() {
        TypedSpec p = pipeline(List.of(Map.entry("x", nothing()), Map.entry("y", nothing()),
                Map.entry("a", nothing()), Map.entry("b", nothing())));
        assertEquals(List.of("b", "a", "x", "y"), aliases(SlotOrder.byFirstRead(p, List.of("b", "a"), Map.of())));
    }

    @Test
    void mustFollowHoldsAStepBack() {
        // read first, c must still follow b, which reads a
        TypedSpec p = pipeline(List.of(Map.entry("a", nothing()), Map.entry("b", reads("a")),
                Map.entry("c", nothing())));
        assertSame(p, SlotOrder.byFirstRead(p, List.of("c", "a", "b"), Map.of("c", Set.of("b"))));
        // a name that is no step of the run holds nothing back
        assertEquals(List.of("c", "a", "b"),
                aliases(SlotOrder.byFirstRead(p, List.of("c", "a", "b"), Map.of("c", Set.of("elsewhere")))));
    }

    @Test
    void aReadUnderALambdaThatRebindsTheLeftRowIsNoDependency() {
        // b's condition holds {s | $s.a}: that $s is the inner lambda's own
        TypedSpec shadowed = new TypedLambda(List.of("s"), List.of(reads("a")), INT);
        TypedSpec p = pipeline(List.of(Map.entry("a", nothing()), Map.entry("b", shadowed)));
        assertEquals(List.of("b", "a"), aliases(SlotOrder.byFirstRead(p, List.of("b", "a"), Map.of())));
    }

    @Test
    void aStepThatReadsItsOwnAliasDependsOnNothing() {
        TypedSpec p = pipeline(List.of(Map.entry("a", nothing()), Map.entry("b", reads("b"))));
        assertEquals(List.of("b", "a"), aliases(SlotOrder.byFirstRead(p, List.of("b", "a"), Map.of())));
    }

    @Test
    void stepsThatReadEachOtherAreRefused() {
        TypedSpec p = pipeline(List.of(Map.entry("a", reads("b")), Map.entry("b", reads("a"))));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> SlotOrder.byFirstRead(p, List.of("b", "a"), Map.of()));
        assertTrue(e.getMessage().contains("cycle"), e.getMessage());
    }
}
