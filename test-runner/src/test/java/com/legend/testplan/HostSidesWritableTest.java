// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedVariable;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * WHICH SIDES ARE WRITTEN AS PRODUCT STATEMENTS (piece 2A's second audit, fix 2, 2026-12-06; goal 1's spike,
 * 2026-12-07): an allowlist of the types whose values are rows' cells (a primitive, a Decimal of a precision, an
 * enumeration's value, a relation) or a model class's instances (the product answers each with its class and its
 * identity; the host judge compares a keyed class's by their keys, a keyless one's by its identity). A side of any
 * other type stays on the judge's road, named: a carrier's (e4d20fde's bug: a keyed object in a map's value, read back
 * through the product, compared by every field), {@code Any}, a type variable.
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
        assertEquals("a carrier", HostSides.valueKind(new Type.GenericType("meta::pure::functions::collection::Map",
                List.of(Type.Primitive.STRING, new Type.ClassType("x::Q")), List.of())));
    }

    @Test
    void aSideOfATypeVariableOrAnyStaysOnTheJudgesRoad() {
        assertFalse(writable(new Type.TypeVar("T")));
        assertEquals("a type variable", HostSides.valueKind(new Type.TypeVar("T")));
        assertEquals("Any", HostSides.valueKind(new Type.ClassType("meta::pure::metamodel::type::Any")));
    }

    @Test
    void aModelClassesInstancesAreNotKeptByTheirType_aParameterisedClassIs() {
        assertNull(HostSides.valueKind(new Type.ClassType("x::Q")));
        assertEquals("a parameterised type",
                HostSides.valueKind(new Type.GenericType("x::G", List.of(Type.Primitive.INTEGER), List.of())));
    }
}
