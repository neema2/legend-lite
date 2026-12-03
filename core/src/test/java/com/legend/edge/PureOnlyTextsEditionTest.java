// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE TEXTS ONLY LEGEND-PURE WRITES ARE ADMITTED BY THE CODE'S EDITION (L4 of the one-edition program, 2026-12-02,
 * census C08; item 22 (7) of the plan of record, the user's "okay": "lite keeps refusing the legend-pure-only texts, at
 * the type-checker"). Lite's edition refuses each by name where the code is typed -- a function's body too, whether or
 * not a query calls it -- with the sentence the lowering refused it with until then; legend-pure's and legend-engine's
 * admit each, and the core's lowering writes it ({@code lowering.PureTexts}). Until L4 the refusal was the product
 * style's, at lowering ({@code lowering.PureOnlyTextsRefusalTest}, deleted with the facet).
 */
class PureOnlyTextsEditionTest {

    /** Each function's body asks for one text only legend-pure writes, with the words lite refuses it by. */
    private static final Map<String, String> REFUSED = Map.of(
            "function x::r(): String[1] { format('%r', ['a']) }",
            "format's %r is legend-pure's text, the compatibility edge's: the product's format writes %s, %d, %f and %t{}",
            "function x::padded(): String[1] { format('%05d', [-3]) }",
            "format's %05d is legend-pure's text, the compatibility edge's: the product's format writes %s, %d, %f and"
                    + " %t{}",
            "function x::representation(): String[1] { toRepresentation('a') }",
            "toRepresentation is legend-pure's text, the compatibility edge's: the product writes a value's text by"
                    + " toString and format's %s, %d, %f and %t{}",
            "function x::instance(): String[1] { ^x::P(name='a')->toString() }",
            "toString of an instance is legend-pure's text, the compatibility edge's: the product writes an object by"
                    + " graph fetch",
            "function x::formatted(): String[1] { format('%s', [^x::P(name='a')]) }",
            "toString of an instance is legend-pure's text, the compatibility edge's: the product writes an object by"
                    + " graph fetch",
            "function x::joined(): String[1] { [^x::P(name='a'), ^x::P(name='b')]->makeString(',') }",
            "toString of an instance is legend-pure's text, the compatibility edge's: the product writes an object by"
                    + " graph fetch");

    private static final String CLASS = "Class x::P { name: String[1]; }\n";

    @Test
    @DisplayName("lite's edition refuses each text only legend-pure writes by name, in a body no query calls")
    void litesEditionRefusesEachByName() {
        REFUSED.forEach((function, words) -> {
            List<String> errors = Compiler.compileErrors(CLASS + function + "\n");
            assertEquals(1, errors.size(), function + ": " + errors);
            assertTrue(errors.get(0).contains(words), function + ": " + errors);
        });
    }

    @Test
    @DisplayName("legend-pure's and legend-engine's editions admit each")
    void theOtherEditionsAdmitEach() {
        StringBuilder model = new StringBuilder(CLASS);
        REFUSED.keySet().forEach(f -> model.append(f).append('\n'));
        for (Edition e : List.of(Edition.PURE, Edition.ENGINE)) {
            assertEquals(List.of(), Compiler.compileErrors(model.toString(), t -> String.valueOf(t.getMessage()), e),
                    e.name());
        }
    }

    @Test
    @DisplayName("lite's own directives, a percent sign and a date pattern are no text of legend-pure's")
    void litesOwnDirectivesAreAdmitted() {
        assertEquals(List.of(), Compiler.compileErrors(CLASS
                + "function x::own(): String[1] { format('%s %d %f %%r %%05d %t{yyyy}', ['a', 1, 1.5, %2020-01-01]) }\n"
                + "function x::name(): String[1] { ^x::P(name='a').name->toString() }\n"));
    }
}
