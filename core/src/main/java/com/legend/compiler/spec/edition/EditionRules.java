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
 * typed tree, that means the same in every edition, so nothing after the type-checker needs to know the edition (the
 * planner's interim check of the style's edition went with build 4 of the one-edition program, 2026-12-04:
 * {@link Edition}).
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

    /** P3: the editions this build installs beyond lite's: the rows the compatibility edge contributes, found as a
     *  service. Lite's edition is the core's own defaults and is never a provider's. */
    private static final java.util.Map<Edition, EditionRows> INSTALLED = installed();

    private static java.util.Map<Edition, EditionRows> installed() {
        java.util.Map<Edition, EditionRows> m = new java.util.EnumMap<>(Edition.class);
        for (EditionRows rows : java.util.ServiceLoader.load(EditionRows.class)) {
            if (rows.edition() == Edition.LITE) {
                throw new IllegalStateException("lite's edition is the core's own: no rows replace it");
            }
            if (m.put(rows.edition(), rows) != null) {
                throw new IllegalStateException("two providers of the " + rows.edition() + " edition's rows");
            }
        }
        return java.util.Collections.unmodifiableMap(m);
    }

    /** {@code edition}'s rows, refused by name where this build does not install that edition. */
    private static EditionRows rows(Edition edition) {
        EditionRows rows = INSTALLED.get(edition);
        if (rows == null) {
            throw new com.legend.error.NotImplementedException("the " + edition.name().toLowerCase(java.util.Locale.ROOT)
                    + " edition is not installed in this build: its rows come with the compatibility edge");
        }
        return rows;
    }

    /** The rows of every edition this build installs beyond lite's (the planner's settling steps read them). */
    public static java.util.Collection<EditionRows> installedRows() {
        return INSTALLED.values();
    }

    /**
     * A COMPARISON ACROSS TYPES (the one equality; the user's ruling of 2026-11-24, "Love it": strict typing is lite's
     * alone), as the type-checker answers it where it types one ({@link CrossTypeRule}): lite's own, a compile error
     * ({@link LiteCrossTypeRule}); another edition's, its rows'.
     */
    public static CrossTypeRule crossTypes(Edition edition) {
        return switch (edition) {
            case LITE -> LiteCrossTypeRule.INSTANCE;
            case PURE, ENGINE -> rows(edition).crossTypes();
        };
    }

    /** PURE'S OWN RULE FOR A COMPARISON ACROSS TYPES: what such a comparison is outside any store query, where
     *  legend-engine's own Java runs the code with Pure's meaning ({@code OutsideAStoreQuery}, read by the placement
     *  pass after store resolution), as {@link #puresOwn} is Pure's own function there. Asked by no edition: outside a
     *  store query a comparison means Pure's, whoever's code it is (the placement-pass build, 2026-12-07: the pass
     *  asked {@code crossTypes(Edition.PURE)} until then, a method that takes an edition). */
    public static CrossTypeRule puresCrossTypes() {
        // through the one row reader of the cross-type rule (the audit of the placement-pass build, 2026-12-07: a second
        // reader of the rows' rule was a call into the hook of its own)
        return crossTypes(Edition.PURE);
    }

    /** THE FUNCTION A CALL IS IN ITS EDITION, for a function whose meaning differs by edition and is no comparison: null
     *  for the call's own; another edition's, its rows'. */
    public static @Nullable FunctionId calledFunction(Edition edition, FunctionId called) {
        return switch (edition) {
            case LITE -> null;
            case PURE, ENGINE -> rows(edition).calledFunctions().get(called);
        };
    }

    /** L4: THE FUNCTION A CALL IS IN ITS EDITION where a fact of its typed arguments holds ({@link EditionRows.Fact}):
     *  null for the call's own -- lite's, and any call whose row's fact does not hold. A fact of the program's types,
     *  decided where the call is typed, never a value. */
    public static EditionRows.@Nullable WhenTyped typedFunction(Edition edition, FunctionId called,
            java.util.List<com.legend.compiler.spec.typed.TypedSpec> args,
            com.legend.compiler.element.type.Type result) {
        return switch (edition) {
            case LITE -> null;
            case PURE, ENGINE -> firstThatHolds(rows(edition).typedFunctions().get(called), args, result);
        };
    }

    private static EditionRows.@Nullable WhenTyped firstThatHolds(
            java.util.@Nullable List<EditionRows.WhenTyped> rows,
            java.util.List<com.legend.compiler.spec.typed.TypedSpec> args,
            com.legend.compiler.element.type.Type result) {
        if (rows == null) {
            return null;
        }
        for (EditionRows.WhenTyped row : rows) {
            if (holds(row.fact(), args, result)) {
                return row;
            }
        }
        return null;
    }

    /** Whether {@code fact} holds of a call with these typed arguments and this result type. */
    private static boolean holds(EditionRows.Fact fact, java.util.List<com.legend.compiler.spec.typed.TypedSpec> args,
            com.legend.compiler.element.type.Type result) {
        com.legend.compiler.spec.typed.@Nullable TypedSpec first = args.isEmpty() ? null : args.get(0);
        return switch (fact) {
            case ALWAYS -> true;
            case FIRST_OPERAND_A_FLOAT -> first != null
                    && first.info().type() == com.legend.compiler.element.type.Type.Primitive.FLOAT;
            case FIRST_OPERAND_A_DATE_TIME -> first != null
                    && first.info().type() == com.legend.compiler.element.type.Type.Primitive.DATE_TIME;
            case FIRST_OPERAND_ALWAYS_EMPTY -> first != null
                    && first.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                    && b.upper() != null && b.upper() == 0;
            case FIRST_OPERAND_ZERO_OR_ONE -> first != null
                    && first.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                    && b.lower() == 0 && b.upper() != null && b.upper() == 1;
            case FIRST_OPERAND_A_ROWS_CELLS -> first instanceof com.legend.compiler.spec.typed.TypedCollection cells
                    && cells.rowCells();
            case A_TIE_CAN_STAND -> canHoldATie(result);
        };
    }

    /** A list of this type can hold two equal values of different types: a Number, an abstract Date, Any, or a type
     *  variable (a generic body's list, which its call may fill with any of them). */
    private static boolean canHoldATie(com.legend.compiler.element.type.Type t) {
        return t == com.legend.compiler.element.type.Type.Primitive.NUMBER
                || t instanceof com.legend.compiler.element.type.Type.TypeVar
                || t == com.legend.compiler.element.type.Type.Primitive.DATE
                || t instanceof com.legend.compiler.element.type.Type.ClassType ct
                        && com.legend.compiler.element.type.PlatformTypes.isAny(ct);
    }

    /** A CAST THAT CAN NEVER SUCCEED (two concrete primitives of different kind families, neither a conversion the
     *  product's contract makes), as its edition means it: lite's, the cast, which raises; another edition's, the
     *  core's cast-as-the-database where its rows say so. A fact of the two types, decided where they are known. */
    public static boolean castIsItsOwnFunction(Edition edition, com.legend.compiler.element.type.Type source,
            com.legend.compiler.element.type.Type target) {
        return switch (edition) {
            case LITE -> false;
            case PURE, ENGINE -> rows(edition).impossibleCastIsTheDatabases()
                    && com.legend.compiler.element.type.Type.castNeverSucceeds(source, target);
        };
    }

    /** The format a test-data generator written in {@code edition}'s code writes a timestamp in (C13, the one-edition
     *  program's L7, 2026-12-03): lite's the product's text of a date-time, the other editions' as their rows say. */
    public static java.util.List<com.legend.sql.DateFmt> generatedTimestampText(Edition edition) {
        return switch (edition) {
            case LITE -> com.legend.sql.DateFmt.ISO_NANO_Z;
            case PURE, ENGINE -> rows(edition).generatedTimestampText();
        };
    }

    /** The words an execution's activity comment is written in, in {@code edition}'s code (C05, the one-edition
     *  program's L7, 2026-12-03): lite's none (the comment is the execution's id), the other editions' as their rows
     *  say. */
    public static EditionRows.@Nullable TraceWords traceWords(Edition edition) {
        return switch (edition) {
            case LITE -> null;
            case PURE, ENGINE -> rows(edition).traceWords();
        };
    }

    /** THE FUNCTION A COMPARISON IS (step 6B's slice 7, 2026-11-28), for a call of one of lite's comparison families
     *  ({@code lites}): null for lite's own, the call kept; another edition's, its rows'. */
    public static @Nullable FunctionId comparisonFunction(Edition edition, FunctionId lites) {
        return switch (edition) {
            case LITE -> null;
            case PURE, ENGINE -> rows(edition).comparisonFunction(lites);
        };
    }

    /** The function the cast-as-the-database stands for outside a store query: Pure's cast, a node of its own. */
    public static final FunctionId CAST = FunctionId.of(com.legend.builtin.Pure.CAST__ANY_m__T_1);

    /** Pure's own function for one of the core's "as the database" functions (the function it stands for where the
     *  code runs outside any store query); null for any other function. Read off every installed edition's rows. */
    public static @Nullable FunctionId puresOwn(FunctionId asTheDatabase) {
        if (com.legend.builtin.Pure.AT_LEGEND_LITE_CAST_AS_THE_DATABASE.contains(asTheDatabase)) {
            return CAST;
        }
        for (EditionRows rows : INSTALLED.values()) {
            // L4: a typed row's function, as its rows say it is outside a store query
            FunctionId outside = rows.outsideFunctions().get(asTheDatabase);
            if (outside != null) {
                return outside;
            }
        }
        for (EditionRows rows : INSTALLED.values()) {
            for (var e : rows.calledFunctions().entrySet()) {
                if (e.getValue().equals(asTheDatabase)) {
                    return e.getKey();
                }
            }
        }
        return null;
    }
}
