// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.LiteCrossTypeRule;
import com.legend.model.FunctionId;

/**
 * WHAT EACH EDITION MEANS: where the type-checker reads the {@link Edition} (the one-edition program's E-2, 2026-12-01;
 * docs/records/edition-homework/one-edition-census-2026-12-01.md). The type-checker holds its code's edition and asks
 * here, where it types an edition-dependent construct; each answer is an ordinary typed call, or a rule over the
 * typed tree, that means the same in every edition, so nothing after the type-checker needs to know the edition (one
 * interim reader remains, the planner's check of the style's edition: {@link Edition}).
 *
 * <p>One row per construct, never one class per edition (the edition design, section 5): each row is an exhaustive
 * {@code switch} over the three editions with no {@code default}, so an edition added is a compile error in every row
 * until it is answered. (The comparison row still answers through the setting classes it had before E-2, lite's and
 * legend-pure's, moved as they were.) A row changes, or a new one is written, on the user's ruling, with its register
 * row ({@code docs/SEMANTICS_REGISTER.md}). The rows not here yet are the census's (E-3 to E-8): until each moves, its
 * difference is still decided after the type-checker, by the door's plan style.
 */
public final class EditionRules {

    private EditionRules() {
    }

    /**
     * A COMPARISON ACROSS TYPES (the one equality; the user's ruling of 2026-11-24, "Love it": strict typing is lite's
     * alone), as the type-checker answers it where it types one ({@link CrossTypeRule}): lite's own, a compile error
     * ({@link LiteCrossTypeRule}); legend-pure's, the types' own answer ({@link PureCrossTypes}); legend-engine's, the
     * comparison as written, which its database answers, in the query and in every body it reaches
     * ({@link CrossTypeRule#AS_WRITTEN}: legend-engine sends a comparison to the database as written, so
     * {@code 1 == 1.0} is the database's {@code 1 = 1.0}, true, and an enumeration column against a String compares the
     * column's stored value, the lowering's {@code EqEnum}; until E-2 the edge's EngineComparisons, a setting that
     * answered exactly as this one).
     */
    public static CrossTypeRule crossTypes(Edition edition) {
        return switch (edition) {
            case LITE -> LiteCrossTypeRule.INSTANCE;
            case PURE -> PureCrossTypes.RULE;
            case ENGINE -> CrossTypeRule.AS_WRITTEN;
        };
    }

    /**
     * THE FUNCTION A COMPARISON IS (step 6B's slice 7, 2026-11-28: a compatibility door's comparison is a function of
     * its own, {@code builtin.Comparisons}), for a call of one of lite's comparison families ({@code lites}): null for
     * lite's own, the call kept; legend-pure's by each side's written form ({@code ...AsWritten}); legend-engine's the
     * same, its equality's empty side answered by where the call runs ({@code ...AsWrittenInPlace}).
     */
    public static @Nullable FunctionId comparisonFunction(Edition edition, FunctionId lites) {
        return switch (edition) {
            case LITE -> null;
            case PURE -> com.legend.builtin.Comparisons.asWritten(lites);
            case ENGINE -> com.legend.builtin.Comparisons.asWrittenInPlace(lites);
        };
    }
}
