// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.builtin;

import com.legend.model.FunctionId;
import com.legend.model.NativeFunctionDefinition;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * THE COMPARISON FAMILIES (step 6B, slice 7; the plan is
 * {@code docs/records/edition-homework/step-6b/slice-7-PLAN-2026-11-28.md}, sections 10 to 12). A comparison is one of ten
 * families: an equality, an identity, four orderings, two memberships, a position, a de-duplication (and two more
 * that write no comparison themselves, memberships over a table's rows: {@link #TDS_CONTAINS}, {@link #IN_RELATION}). Each family
 * holds lite's own overloads and, beside them, the compatibility doors' functions ({@code Pure.Lite
 * .EQUAL_AS_WRITTEN} and its siblings), which compare a number by its written type and a date by its written
 * precision.
 *
 * <p>A pass that reads a comparison's STRUCTURE (a join's condition, a rewrite to EXISTS, a membership's list, a fold
 * of two written values) asks a family here, never one function's id list or name, and so treats every function of
 * the family alike. The lowering has one rule a function.
 */
public final class Comparisons {

    private Comparisons() {
    }

    public static final List<FunctionId> EQUAL = FunctionId.all(Pure.AT_BOOLEAN_EQUAL,
            Pure.AT_LEGEND_LITE_EQUAL_AS_WRITTEN, Pure.AT_LEGEND_LITE_EQUAL_AS_WRITTEN_IN_PLACE);
    public static final List<FunctionId> EQ = FunctionId.all(Pure.AT_BOOLEAN_EQ, Pure.AT_LEGEND_LITE_EQ_AS_WRITTEN);
    public static final List<FunctionId> LESS_THAN =
            FunctionId.all(Pure.AT_BOOLEAN_LESS_THAN, Pure.AT_LEGEND_LITE_LESS_THAN_AS_WRITTEN);
    public static final List<FunctionId> LESS_THAN_EQUAL =
            FunctionId.all(Pure.AT_BOOLEAN_LESS_THAN_EQUAL, Pure.AT_LEGEND_LITE_LESS_THAN_EQUAL_AS_WRITTEN);
    public static final List<FunctionId> GREATER_THAN =
            FunctionId.all(Pure.AT_BOOLEAN_GREATER_THAN, Pure.AT_LEGEND_LITE_GREATER_THAN_AS_WRITTEN);
    public static final List<FunctionId> GREATER_THAN_EQUAL =
            FunctionId.all(Pure.AT_BOOLEAN_GREATER_THAN_EQUAL, Pure.AT_LEGEND_LITE_GREATER_THAN_EQUAL_AS_WRITTEN);
    public static final List<FunctionId> CONTAINS = FunctionId.all(Pure.AT_COLLECTION_CONTAINS,
            Pure.AT_LEGEND_LITE_CONTAINS_AS_WRITTEN, Pure.AT_LEGEND_LITE_CONTAINS_AS_WRITTEN_IN_PLACE);
    public static final List<FunctionId> IN = FunctionId.all(Pure.AT_COLLECTION_IN, Pure.AT_LEGEND_LITE_IN_AS_WRITTEN,
            Pure.AT_LEGEND_LITE_IN_AS_WRITTEN_IN_PLACE);
    /** {@code tdsContains}: a membership over a table's rows. No comparison of two values is written by its rule
     *  (the store resolver writes it out as an EXISTS), so it is a family for the equality that EXISTS takes
     *  ({@link #equalityOf}) and for the passes that recognise the call. */
    public static final List<FunctionId> TDS_CONTAINS = FunctionId.all(Pure.AT_TDS_TDS_CONTAINS,
            Pure.AT_LEGEND_LITE_TDS_CONTAINS_AS_WRITTEN, Pure.AT_LEGEND_LITE_TDS_CONTAINS_AS_WRITTEN_IN_PLACE);
    /** {@code in} over a relation's rows ({@code relation::in}): as {@link #TDS_CONTAINS}, a membership whose own
     *  lowering writes no equality (the database's IN over a sub-query) and which the store resolver may write out
     *  as an EXISTS with one. */
    public static final List<FunctionId> IN_RELATION = FunctionId.all(Pure.AT_RELATION_IN,
            Pure.AT_LEGEND_LITE_IN_RELATION_AS_WRITTEN, Pure.AT_LEGEND_LITE_IN_RELATION_AS_WRITTEN_IN_PLACE);
    public static final List<FunctionId> INDEX_OF =
            FunctionId.all(Pure.AT_COLLECTION_INDEX_OF, Pure.AT_LEGEND_LITE_INDEX_OF_AS_WRITTEN);
    public static final List<FunctionId> REMOVE_DUPLICATES =
            FunctionId.all(Pure.AT_COLLECTION_REMOVE_DUPLICATES, Pure.AT_LEGEND_LITE_REMOVE_DUPLICATES_AS_WRITTEN);

    /** A door's function -> lite's overload it stands beside. */
    private static final Map<FunctionId, FunctionId> LITES;
    /** Lite's overload -> the {@code ...AsWritten} function beside it. */
    private static final Map<FunctionId, FunctionId> AS_WRITTEN;
    /** A door's function's qualified name -> lite's, each read off its declaration. */
    private static final Map<String, String> LITES_NAME;
    /** Lite's overload -> legend-engine's own function beside it ({@code ...AsWrittenInPlace}): its equality, and
     *  the two memberships that equality defines. */
    private static final Map<FunctionId, FunctionId> IN_PLACE;
    private static final FunctionId EQUAL_IN_PLACE = FunctionId.of(Pure.EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY);

    static {
        Pairs p = new Pairs();
        p.beside(Pure.EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY, Pure.EQUAL__ANY_MANY__ANY_MANY);
        p.beside(Pure.EQ_AS_WRITTEN__ANY_1__ANY_1, Pure.EQ__ANY_1__ANY_1);
        p.beside(Pure.CONTAINS_AS_WRITTEN__ANY_MANY__ANY_1, Pure.CONTAINS__ANY_MANY__ANY_1);
        p.beside(Pure.CONTAINS_AS_WRITTEN__Z_MANY__Z_1__FUNCTION_1, Pure.CONTAINS__Z_MANY__Z_1__FUNCTION_1);
        p.beside(Pure.IN_AS_WRITTEN__ANY_1__ANY_MANY, Pure.IN__ANY_1__ANY_MANY);
        p.beside(Pure.IN_AS_WRITTEN__ANY_0_1__ANY_MANY, Pure.IN__ANY_0_1__ANY_MANY);
        p.beside(Pure.INDEX_OF_AS_WRITTEN__T_MANY__T_1, Pure.INDEX_OF__T_MANY__T_1);
        p.beside(Pure.REMOVE_DUPLICATES_AS_WRITTEN__T_MANY, Pure.REMOVE_DUPLICATES__T_MANY);
        p.beside(Pure.REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_0_1__FUNCTION_0_1,
                Pure.REMOVE_DUPLICATES__T_MANY__FUNCTION_0_1__FUNCTION_0_1);
        p.beside(Pure.REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_1, Pure.REMOVE_DUPLICATES__T_MANY__FUNCTION_1);
        p.besideInPlace(Pure.EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY, Pure.EQUAL__ANY_MANY__ANY_MANY);
        p.besideInPlace(Pure.CONTAINS_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_1, Pure.CONTAINS__ANY_MANY__ANY_1);
        p.besideInPlace(Pure.CONTAINS_AS_WRITTEN_IN_PLACE__Z_MANY__Z_1__FUNCTION_1,
                Pure.CONTAINS__Z_MANY__Z_1__FUNCTION_1);
        p.besideInPlace(Pure.IN_AS_WRITTEN_IN_PLACE__ANY_1__ANY_MANY, Pure.IN__ANY_1__ANY_MANY);
        p.besideInPlace(Pure.IN_AS_WRITTEN_IN_PLACE__ANY_0_1__ANY_MANY, Pure.IN__ANY_0_1__ANY_MANY);
        p.beside(Pure.TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__TDS_1, Pure.TDS_CONTAINS__T_1__FUNCTION_MANY__TDS_1);
        p.beside(Pure.TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1,
                Pure.TDS_CONTAINS__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1);
        p.besideInPlace(Pure.TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__TDS_1,
                Pure.TDS_CONTAINS__T_1__FUNCTION_MANY__TDS_1);
        p.besideInPlace(Pure.TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1,
                Pure.TDS_CONTAINS__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1);
        p.beside(Pure.IN_RELATION_AS_WRITTEN__U_0_1__RELATION_1, Pure.IN__U_0_1__RELATION_1);
        p.besideInPlace(Pure.IN_RELATION_AS_WRITTEN_IN_PLACE__U_0_1__RELATION_1, Pure.IN__U_0_1__RELATION_1);
        p.ordering(Pure.LESS_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.LESS_THAN__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_LESS_THAN);
        p.ordering(Pure.LESS_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.LESS_THAN_EQUAL__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_LESS_THAN_EQUAL);
        p.ordering(Pure.GREATER_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.GREATER_THAN__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_GREATER_THAN);
        p.ordering(Pure.GREATER_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.GREATER_THAN_EQUAL__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_GREATER_THAN_EQUAL);
        LITES = java.util.Collections.unmodifiableMap(p.lites);
        AS_WRITTEN = java.util.Collections.unmodifiableMap(p.asWritten);
        LITES_NAME = java.util.Collections.unmodifiableMap(p.names);
        IN_PLACE = java.util.Collections.unmodifiableMap(p.inPlace);
    }

    /** The pairs as they are read off the declarations, before they are the registry's constants. */
    private static final class Pairs {
        final Map<FunctionId, FunctionId> lites = new LinkedHashMap<>();
        final Map<FunctionId, FunctionId> asWritten = new LinkedHashMap<>();
        final Map<String, String> names = new LinkedHashMap<>();
        final Map<FunctionId, FunctionId> inPlace = new LinkedHashMap<>();

        void beside(NativeFunctionDefinition doors, NativeFunctionDefinition own) {
            lites.put(FunctionId.of(doors), FunctionId.of(own));
            asWritten.put(FunctionId.of(own), FunctionId.of(doors));
            names.put(doors.qualifiedName(), own.qualifiedName());
        }

        void besideInPlace(NativeFunctionDefinition engines, NativeFunctionDefinition own) {
            lites.put(FunctionId.of(engines), FunctionId.of(own));
            inPlace.put(FunctionId.of(own), FunctionId.of(engines));
            names.put(engines.qualifiedName(), own.qualifiedName());
        }

        /** An ordering has ONE door's function, typed {@code Any}, beside every overload of lite's ({@code family});
         *  read as one of lite's it is {@code first}, the family's first overload. */
        void ordering(NativeFunctionDefinition doors, NativeFunctionDefinition first,
                List<FunctionId> family) {
            if (!family.get(0).equals(FunctionId.of(first))) {
                throw new IllegalStateException(first.qualifiedName() + " is not the first overload of its family");
            }
            lites.put(FunctionId.of(doors), FunctionId.of(first));
            family.forEach(each -> asWritten.put(each, FunctionId.of(doors)));
            names.put(doors.qualifiedName(), first.qualifiedName());
        }
    }

    /** Whether {@code id} is one of lite's own overloads of the families here: a comparison a door reads its own
     *  way. */
    public static boolean readByADoor(FunctionId id) {
        return AS_WRITTEN.containsKey(id);
    }

    /** Every door's function: what the lowering registers the doors' one rule against. */
    public static java.util.Set<FunctionId> doors() {
        return java.util.Collections.unmodifiableSet(LITES.keySet());
    }

    /** Whether {@code id} is legend-engine's equality: its empty side is answered by where the call runs. */
    public static boolean emptySideByPlace(FunctionId id) {
        return EQUAL_IN_PLACE.equals(id);
    }

    /** Lite's overload the function {@code id} stands beside in its family: {@code id} itself, for one of lite's
     *  own. What the type-checker's table of comparisons, and a door's function's rule, are read by. */
    public static FunctionId lites(FunctionId id) {
        FunctionId own = LITES.get(id);
        return own == null ? id : own;
    }

    /** The {@code ...AsWritten} function beside lite's overload {@code lites}: legend-pure's meaning of it. */
    public static FunctionId asWritten(FunctionId lites) {
        FunctionId doors = AS_WRITTEN.get(lites);
        if (doors == null) {
            throw new IllegalStateException("not a comparison a door reads its own way: " + lites);
        }
        return doors;
    }

    /** Legend-engine's meaning of lite's overload {@code lites}: {@link #asWritten}, and for the equality and the
     *  two memberships it defines legend-engine's own (an empty side answered by where the call runs). */
    public static FunctionId asWrittenInPlace(FunctionId lites) {
        FunctionId engines = IN_PLACE.get(lites);
        return engines == null ? asWritten(lites) : engines;
    }

    /** P6 (the one-edition program's proof, 2026-12-02): legend-pure's {@code ...AsWritten} function for one of
     *  legend-engine's in-place comparisons, the one it is outside any store query, where legend-engine's own Java
     *  compares as Pure does; null for any other function. */
    public static @com.legend.base.Nullable FunctionId outsideAStoreQuery(FunctionId id) {
        FunctionId own = LITES.get(id);
        if (own == null || !id.equals(IN_PLACE.get(own))) {
            return null;
        }
        return asWritten(own);
    }

    /** THE EQUALITY A MEMBERSHIP IS DEFINED BY: {@code contains(list, x)} is "some element equals x", and the
     *  equality in that sentence is the membership's own -- lite's for lite's {@code contains}, {@code in},
     *  {@code tdsContains} and {@code relation::in}, {@code equalAsWritten} for the ones that compare as written,
     *  {@code equalAsWrittenInPlace} for legend-engine's. A function that is no membership is refused. What the store resolver asks where it writes a membership
     *  out as an EXISTS over a table ({@code resolver.Substitution}): it is told no door, it reads the function. A
     *  function that is no membership is refused, never guessed. */
    public static FunctionId equalityOf(FunctionId membership) {
        if (Pure.AT_STRING_CONTAINS.contains(membership)) {
            // a String's own contains has no door's function beside it: its two sides are Strings, which every
            // door's equality and lite's compare alike
            return FunctionId.of(Pure.EQUAL__ANY_MANY__ANY_MANY);
        }
        if (!CONTAINS.contains(membership) && !IN.contains(membership) && !TDS_CONTAINS.contains(membership)
                && !IN_RELATION.contains(membership)) {
            throw new IllegalStateException("no equality is known for " + membership
                    + ": it is no membership, and a comparison derived from it cannot be given its meaning");
        }
        if (!LITES.containsKey(membership)) {
            return FunctionId.of(Pure.EQUAL__ANY_MANY__ANY_MANY);
        }
        return IN_PLACE.containsValue(membership) ? EQUAL_IN_PLACE
                : FunctionId.of(Pure.EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY);
    }

    /** The qualified name a pass that recognises a comparison by its NAME compares against: the name of lite's
     *  function of the family {@code qualifiedName} is in; {@code qualifiedName} itself, for one of lite's own and
     *  for a function of no family. */
    public static String name(String qualifiedName) {
        String own = LITES_NAME.get(qualifiedName);
        return own == null ? qualifiedName : own;
    }
}
