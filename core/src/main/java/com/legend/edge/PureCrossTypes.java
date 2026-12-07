// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.edition.CrossTypesAsPure;
import com.legend.compiler.spec.typed.TypedCrossTypeComparison;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * LEGEND-PURE'S COMPARISONS ACROSS TYPES, the {@code Edition.PURE} edition's answer to the comparison row of {@code
 * EditionRules.crossTypes} (B3 step 5, the one equality; the user's ruling of 2026-11-24, "Love it": strict typing is
 * lite's alone; the door's setting since the edition program's step 2b, 2026-11-26, moved here from the edge's {@code
 * PureComparisons} by the one-edition program's E-2, 2026-12-01). The answer itself is a fact of the comparison
 * functions, {@code compiler.spec.edition.CrossTypesAsPure} (moved there by the placement-pass build's option (b),
 * 2026-12-07, so the placement pass reads it by the function and no edition): this rule answers so wherever
 * legend-pure's code is typed.
 *
 * <p>In a body the query reaches it is legend-pure's answer too (the edition program's step 6; the user, 2026-11-27,
 * "yes we should measure and hopefully fix": until then the database's comparison, so {@code same(a: Number, b: Number)
 * {$a == $b}} answered true for {@code same(1, 1.0)} where both legend-pure runtimes answer false, run 2026-11-26,
 * {@code upstream-step6/answers.md} group D): a comparison of two declared types where the body is typed, and one whose
 * sides' types its caller gives once the functions the query reaches stand in it ({@link #atTheCall}). A written
 * literal is NOT read as the other side's type here: {@code amongWholes(1.0)} over {@code $a->in([0, 1])} is false in
 * legend-pure.
 */
final class PureCrossTypes implements CrossTypeRule {

    /** legend-pure's setting. */
    static final PureCrossTypes RULE = new PureCrossTypes();

    private PureCrossTypes() {
    }

    @Override
    public TypedSpec inQuery(TypedCrossTypeComparison crossing) {
        return CrossTypesAsPure.inQuery(crossing);
    }

    @Override
    public boolean readsBodies() {
        return true;
    }

    @Override
    public TypedSpec inBody(TypedCrossTypeComparison crossing) {
        return CrossTypesAsPure.inBody(crossing);
    }

    /** Kept for its call: the types its sides have there decide it ({@link #atTheCall}). */
    @Override
    public TypedSpec atRunTime(com.legend.compiler.spec.typed.TypedRunTimeComparison comparison) {
        return comparison;
    }

    @Override
    public TypedSpec atTheCall(com.legend.compiler.spec.typed.TypedRunTimeComparison marked,
            com.legend.compiler.element.ModelContext ctx) {
        if (!(marked.comparison() instanceof com.legend.compiler.spec.typed.TypedNativeCall call)) {
            return marked.comparison();
        }
        return com.legend.compiler.spec.EqualityClasses.heldCrossing(call.callee(), call.args(), ctx)
                .map(c -> CrossTypesAsPure.inBody(new TypedCrossTypeComparison(call, c.kind(), c.operator(), c.left(),
                        c.right(), call.pos()))).orElse(call);
    }
}
