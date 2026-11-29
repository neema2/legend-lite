// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * A body's lets looked up by name ({@code Lets.index}, 2026-11-29) answer what the scan of a prefix answers
 * ({@code Lets.bound}): for every prefix of a body and every name, the same node. The body below holds each case the
 * scan's rule has: a name bound twice (the later let shadows the earlier from its own place on), a let whose value is
 * a variable (the chase goes on BELOW that let, never through it: {@code a} inside the first {@code b} is the first
 * {@code a}), a let that names itself ({@code let a = $a}: the earlier {@code a}), a statement that is no let, and
 * a name nothing binds.
 */
class LetsIndexTest {

    private static final ExprType INT = ExprType.one(Type.Primitive.INTEGER);

    private static TypedVariable v(String name) {
        return new TypedVariable(name, INT);
    }

    private static TypedLet let(String name, TypedSpec value) {
        return new TypedLet(name, value, INT);
    }

    @Test
    void theIndexAnswersWhatTheScanAnswers_forEveryPrefixAndName() {
        List<TypedSpec> body = List.of(
                let("a", new TypedCInteger(1L, INT)),
                let("b", v("a")),
                let("a", new TypedCInteger(2L, INT)),
                v("b"),
                let("c", v("b")),
                let("a", v("a")),
                let("b", v("c")),
                let("d", v("unbound")),
                v("d"));
        Lets.Index index = Lets.index(body);
        for (int prefix = 0; prefix <= body.size(); prefix++) {
            for (String name : List.of("a", "b", "c", "d", "unbound")) {
                TypedSpec asked = v(name);
                TypedSpec scanned = Lets.bound(asked, body.subList(0, prefix));
                TypedSpec looked = index.bound(asked, prefix);
                assertSame(scanned, looked, name + " before statement " + prefix);
            }
        }
    }

    @Test
    void aTermThatIsNoVariableIsItself() {
        List<TypedSpec> body = List.of(let("a", new TypedCInteger(1L, INT)));
        TypedSpec literal = new TypedCInteger(7L, INT);
        assertSame(literal, Lets.index(body).bound(literal, 1));
    }
}
