// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedVariable;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * WHICH SIDES ARE WRITTEN AS PRODUCT STATEMENTS (piece 2A's second audit, fix 2, 2026-12-06): an allowlist of the types
 * whose values are rows' cells (a primitive, a Decimal of a precision, an enumeration's value, a relation). A side of
 * any other type may hold instances, which the product answers as rows, not as the instance; it stays on the judge's
 * road, as on main (e4d20fde's bug: a keyed object in a map's value, read back through the product, compared by every
 * field). Each side here is decided by its type alone, before any other reason is asked.
 */
class HostSidesWritableTest {

    private static boolean writable(Type type) {
        HostSides.Ask a = new HostSides.Ask(new TypedVariable("side", ExprType.one(type)), false,
                HostSides.Fold.TOKENS, null, null, List.of(), null);
        return HostSides.writable("assertEquals", a, null, List.of());
    }

    @Test
    void aSideOfAMapStaysOnTheJudgesRoad() {
        assertFalse(writable(new Type.GenericType("meta::pure::functions::collection::Map",
                List.of(Type.Primitive.STRING, new Type.ClassType("x::Q")), List.of())));
    }

    @Test
    void aSideOfAParameterisedClassOrATypeVariableStaysOnTheJudgesRoad() {
        assertFalse(writable(new Type.GenericType("x::G", List.of(Type.Primitive.INTEGER), List.of())));
        assertFalse(writable(new Type.TypeVar("T")));
        assertFalse(writable(new Type.ClassType("x::Q")));
    }
}
