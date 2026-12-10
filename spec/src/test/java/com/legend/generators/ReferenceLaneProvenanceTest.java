// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.generators;

import com.legend.Compiler;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The reference lane's own mode, per push (heavy failures A1, 2026-12-10): {@link OurResolutions} types each body in
 * legend-pure's edition, a function compiled on its own, and joins calls by their positions. From 2026-11-27 a body's
 * comparison lost its position there, and only the heavy lane, itself on the known-red list, could see it: ~5,000 calls
 * read as ABSENT for two weeks. A comparison in a body keeps its position and names its function
 * ({@link TypedNativeCall#bodyOf}); {@code !=} included (its {@code equal} shares the operator's position with
 * {@code not}).
 */
class ReferenceLaneProvenanceTest {

    private static final String MODEL = """
            function x::isOne(a: Integer[1]): Boolean[1] { $a == 1 }
            function x::same(a: Number[1], b: Number[1]): Boolean[1] { $a == $b }
            function x::differ(a: Integer[1], b: Integer[1]): Boolean[1] { $a != $b }
            """;

    @Test
    @DisplayName("in legend-pure's edition, a function compiled on its own: its comparison keeps its position and names it")
    void aBodyCompiledInPuresEditionNamesItsFunction() {
        // parsed as the lane parses legend-pure's and legend-engine's files: the platform grammar
        var ctx = Compiler.buildModel(Compiler.parseSources(List.of(new Compiler.ModelSource("provenance.pure", MODEL)),
                (n, e) -> {
                    throw new AssertionError(n + ": " + e);
                }, com.legend.parser.GrammarLevel.LEGEND_PLATFORM).model());
        var specs = new SpecCompiler(ctx, com.legend.compiler.spec.edition.Edition.PURE);
        for (String fn : List.of("x::isOne", "x::same", "x::differ")) {
            List<TypedNativeCall> found = new ArrayList<>();
            specs.compile(ctx.findFunction(fn).get(0)).body().forEach(s -> collect(s, found));
            assertEquals(1, found.size(), fn + ": " + found);
            assertNotNull(found.get(0).pos(), fn + ": the comparison keeps its position");
            // over Number the comparison is kept for its call, its provenance recorded where the call answers it
            // (UserCallInliner.atTheCall): compiled on its own it is not marked yet; the others are marked as typed
            assertEquals(fn.equals("x::same") ? null : fn, found.get(0).bodyOf(), fn);
        }
    }

    private static void collect(TypedSpec n, List<TypedNativeCall> out) {
        if (n instanceof TypedNativeCall c && c.writtenName().endsWith("::equal")) {
            out.add(c);
        }
        n.children().forEach(k -> collect(k, out));
    }
}
