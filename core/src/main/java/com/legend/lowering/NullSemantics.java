// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

/**
 * The engine's NULL-COMPENSATION emissions for negated predicates
 * (dbExtension.pure processNotEqual/processNotIn): pure equality is
 * TOTAL over collections (eq over empty is false, so {@code x != v}
 * MATCHES null x) while SQL three-valued {@code <>} silently drops null
 * rows — the corpus's null-consistency family pins the difference
 * (task #62). Split from {@link Scalars} (file-size seam).
 */
final class NullSemantics {

    private NullSemantics() {
    }

    /** The functions Pure answers FALSE for where a side is empty ({@code $x->isNotEmpty() && ...}, legend-pure's
     *  {@code inequality/*.pure}, legend-engine's {@code stringExtension.pure} and {@code between.pure}): lite's
     *  orderings and legend-pure's door's beside them, {@code startsWith}, {@code endsWith}, a String's
     *  {@code contains}, {@code between}, and the {@code ###Relational} dynaFunctions' orderings. {@code Lowerer.written}
     *  answers for their empty sides where they are written, in the equality's form ({@code Equalities
     *  .falseWhereEmpty}), a mapping's own conditions included (2026-12-05; until then the overload body's guard,
     *  {@code x IS NOT NULL AND x > 30}, was written in every position: optionalOperandGuards, deleted). */
    static final java.util.Set<com.legend.model.FunctionId> FALSE_WHERE_EMPTY = java.util.Collections.unmodifiableSet(
            new java.util.LinkedHashSet<>(com.legend.model.FunctionId.all(com.legend.builtin.Comparisons.LESS_THAN,
                    com.legend.builtin.Comparisons.LESS_THAN_EQUAL, com.legend.builtin.Comparisons.GREATER_THAN,
                    com.legend.builtin.Comparisons.GREATER_THAN_EQUAL, com.legend.builtin.Pure.AT_STRING_STARTS_WITH,
                    com.legend.builtin.Pure.AT_STRING_ENDS_WITH, com.legend.builtin.Pure.AT_STRING_CONTAINS,
                    com.legend.builtin.Pure.AT_BOOLEAN_BETWEEN, com.legend.builtin.Pure.AT_LEGEND_LITE_LESS_THAN,
                    com.legend.builtin.Pure.AT_LEGEND_LITE_LESS_THAN_EQUAL, com.legend.builtin.Pure.AT_LEGEND_LITE_GREATER_THAN,
                    com.legend.builtin.Pure.AT_LEGEND_LITE_GREATER_THAN_EQUAL)));

    static boolean isOptional(
            com.legend.compiler.element.type.Multiplicity m) {
        return m instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.lower() == 0 && Integer.valueOf(1).equals(b.upper());
    }

}
