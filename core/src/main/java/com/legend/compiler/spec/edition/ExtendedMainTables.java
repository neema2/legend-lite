// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.builtin.Pure;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.CompileKind;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;

import java.util.List;

/**
 * AN EXTENDING SET THAT NAMES ITS OWN MAIN TABLE, ADMITTED BY THE CODE'S EDITION (#198, 2026-12-10; the user's words,
 * "Let's do the table fix"): {@code ownMainTableOfExtendingSet(set, setId)}, the body the normalizer writes, reading
 * no edition, for a set that {@code extends} another and writes its own {@code ~mainTable}. legend-pure refuses such a
 * set ("Cannot specify main table explicitly for extended mapping [id]",
 * RelationalInstanceSetImplementationProcessor.java:140); legend-engine reads the set's own table, inheriting its
 * parent's only where it names none (HelperRelationalBuilder.processRootRelationalClassMapping, :2049-2052). Lite's
 * edition and legend-pure's refuse it by name where it is typed, a function's body too; legend-engine's types it as its
 * relation, so the marker leaves no node of its own. A row of the edition beside {@link PureOnlyTexts} and
 * {@link PlanHandles}, an exhaustive switch over the three: nothing after the type-checker asks who is running the code.
 */
public final class ExtendedMainTables {

    private ExtendedMainTables() {
    }

    /** {@code call} admitted in {@code edition}: null for any other call; the set's relation in legend-engine's
     *  edition; refused in lite's and legend-pure's. */
    public static @Nullable TypedSpec admit(Edition edition, TypedNativeCall call) {
        if (!Pure.AT_LEGEND_LITE_OWN_MAIN_TABLE_OF_EXTENDING_SET.contains(call.callee().id())) {
            return null;
        }
        List<TypedSpec> args = call.args();
        return switch (edition) {
            case LITE, PURE -> throw new ModelException(LegendCompileException.Phase.TYPE,
                    CompileKind.EXTENDED_SET_MAIN_TABLE, List.of(setId(args.get(1))));
            case ENGINE -> args.get(0);
        };
    }

    /** The set's id, which the normalizer writes as a literal; any other argument (a call written by hand) refused. */
    private static String setId(TypedSpec id) {
        if (id instanceof TypedCString s) {
            return s.value();
        }
        throw new com.legend.error.TypeInferenceException(
                "ownMainTableOfExtendingSet takes the set's id as a String literal");
    }
}
