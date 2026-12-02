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
     * SPIKE (2026-12-01): THE FUNCTION A CALL IS IN ITS EDITION, for a function whose meaning differs by edition and is
     * no comparison: null for the call's own; in legend-engine's, its own function where it has one -- each meaning
     * "the database's function inside a store query, Pure's outside one" (the user, 2026-12-01: "the 'engine' edition is
     * ONE edition that means engine answers from database and pure answers outside"), the inside or outside read where
     * the call is lowered, from the planner's mark.
     */
    public static @Nullable FunctionId calledFunction(Edition edition, FunctionId called) {
        return switch (edition) {
            case LITE, PURE -> null;
            case ENGINE -> ENGINES.get(called);
        };
    }

    private static final java.util.Map<FunctionId, FunctionId> PURES_OWN = pursOwn();

    private static java.util.Map<FunctionId, FunctionId> pursOwn() {
        java.util.Map<FunctionId, FunctionId> m = new java.util.HashMap<>();
        ENGINES.forEach((pure, engine) -> m.put(engine, pure));
        return java.util.Map.copyOf(m);
    }

    /**
     * SPIKE 3 (2026-12-01): A CAST THAT CAN NEVER SUCCEED (two concrete primitives of different kind families, neither
     * a conversion the product's contract makes: text to or from a number or a date), as its edition means it: in
     * lite's and legend-pure's, the cast, which raises; in legend-engine's, its own function (a no-op inside a store
     * query, the raise outside one). A fact of the two types, decided where they are known: here.
     */
    public static boolean castIsItsOwnFunction(Edition edition, com.legend.compiler.element.type.Type source,
            com.legend.compiler.element.type.Type target) {
        return switch (edition) {
            case LITE, PURE -> false;
            case ENGINE -> neverSucceeds(source, target);
        };
    }

    private static boolean neverSucceeds(com.legend.compiler.element.type.Type source,
            com.legend.compiler.element.type.Type target) {
        var sf = familyOf(source);
        var tf = familyOf(target);
        if (sf == null || tf == null || sf == tf) {
            return false;
        }
        var text = com.legend.compiler.element.type.Type.Primitive.Family.TEXT;
        var numeric = com.legend.compiler.element.type.Type.Primitive.Family.NUMERIC;
        var temporal = com.legend.compiler.element.type.Type.Primitive.Family.TEMPORAL;
        return !(sf == text && (tf == numeric || tf == temporal) || tf == text && (sf == numeric || sf == temporal));
    }

    private static com.legend.compiler.element.type.Type.Primitive.@Nullable Family familyOf(
            com.legend.compiler.element.type.Type t) {
        if (t instanceof com.legend.compiler.element.type.Type.PrecisionDecimal) {
            return com.legend.compiler.element.type.Type.Primitive.Family.NUMERIC;
        }
        return t instanceof com.legend.compiler.element.type.Type.Primitive p ? p.family() : null;
    }

    /** P1: the function the cast-as-the-database stands for outside a store query: Pure's cast, a node of its own. */
    public static final FunctionId CAST = FunctionId.of(com.legend.builtin.Pure.CAST__ANY_m__T_1);

    /** P1: Pure's own function for one that means "as the database" (the function it stands for, where legend-engine's
     *  own Java runs it, outside any store query); null for any other function. */
    public static @Nullable FunctionId puresOwn(FunctionId asTheDatabase) {
        if (com.legend.builtin.Pure.AT_LEGEND_LITE_CAST_AS_THE_DATABASE.contains(asTheDatabase)) {
            return CAST;
        }
        return PURES_OWN.get(asTheDatabase);
    }

    /** legend-engine's own functions, by the function each stands for. */
    private static final java.util.Map<FunctionId, FunctionId> ENGINES = java.util.Map.of(
            FunctionId.of(com.legend.builtin.Pure.SUBSTRING__STRING_1__INTEGER_1),
            FunctionId.of(com.legend.builtin.Pure.SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1),
            FunctionId.of(com.legend.builtin.Pure.SUBSTRING__STRING_1__INTEGER_1__INTEGER_1),
            FunctionId.of(com.legend.builtin.Pure.SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1),
            // SPIKE 4: a function legend-engine writes as the database's own on some databases only
            FunctionId.of(com.legend.builtin.Pure.TRIM__STRING_1),
            FunctionId.of(com.legend.builtin.Pure.TRIM_AS_THE_DATABASE__STRING_1),
            // SPIKE 2: a check legend-engine writes none for inside a store query
            FunctionId.of(com.legend.builtin.Pure.DIVIDE__NUMBER_1__NUMBER_1),
            FunctionId.of(com.legend.builtin.Pure.DIVIDE_AS_THE_DATABASE__NUMBER_1__NUMBER_1),
            FunctionId.of(com.legend.builtin.Pure.DIVIDE__DECIMAL_1__DECIMAL_1__INTEGER_1),
            FunctionId.of(com.legend.builtin.Pure.DIVIDE_AS_THE_DATABASE__DECIMAL_1__DECIMAL_1__INTEGER_1));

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
