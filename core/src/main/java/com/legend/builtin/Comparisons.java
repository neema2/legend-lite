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
 * {@code docs/records/edition-homework/step-6b/slice-7-PLAN-2026-11-28.md}, section 10). A comparison is one of ten
 * families: an equality, an identity, four orderings, two memberships, a position, a de-duplication. Each family
 * holds lite's own overloads and, beside them, the compatibility doors' functions ({@code Pure.Lite
 * .EQUAL_AS_WRITTEN} and its siblings), which compare a number by its written type and a date by its written
 * precision.
 *
 * <p>A pass that reads a comparison's STRUCTURE (a join's condition, a rewrite to EXISTS, a membership's list, a fold
 * of two written values) asks a family here, never one function's id list or name, and so treats every function of
 * the family alike. A step that is lite's alone (a refusal only lite makes, lite's plan of two whole sides) asks
 * {@link #aDoors} and stands aside for a door's function. The lowering has one rule a function.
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
    public static final List<FunctionId> IN = FunctionId.all(Pure.AT_COLLECTION_IN,
            Pure.AT_LEGEND_LITE_IN_AS_WRITTEN, Pure.AT_LEGEND_LITE_IN_AS_WRITTEN_IN_PLACE);
    public static final List<FunctionId> INDEX_OF =
            FunctionId.all(Pure.AT_COLLECTION_INDEX_OF, Pure.AT_LEGEND_LITE_INDEX_OF_AS_WRITTEN);
    public static final List<FunctionId> REMOVE_DUPLICATES =
            FunctionId.all(Pure.AT_COLLECTION_REMOVE_DUPLICATES, Pure.AT_LEGEND_LITE_REMOVE_DUPLICATES_AS_WRITTEN);

    /** A door's function -> lite's overload it stands beside. */
    private static final Map<FunctionId, FunctionId> LITES = new LinkedHashMap<>();
    /** Lite's overload -> the {@code ...AsWritten} function beside it. */
    private static final Map<FunctionId, FunctionId> AS_WRITTEN = new LinkedHashMap<>();
    /** A door's function's qualified name -> lite's, each read off its declaration. */
    private static final Map<String, String> LITES_NAME = new LinkedHashMap<>();
    /** Legend-engine's equality, which is no {@code ...AsWritten} of lite's but stands beside the same overload. */
    private static final FunctionId EQUAL_IN_PLACE = FunctionId.of(Pure.EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY);
    /** Lite's overload -> legend-engine's function beside it, where legend-engine has one of its own: its equality
     *  and the two memberships that are defined by it. */
    private static final Map<FunctionId, FunctionId> IN_PLACE = new LinkedHashMap<>();
    /** A door's membership -> the equality it is defined by ({@link #equalityOf}). */
    private static final Map<FunctionId, NativeFunctionDefinition> EQUALITY_OF = new LinkedHashMap<>();

    static {
        beside(Pure.EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY, Pure.EQUAL__ANY_MANY__ANY_MANY);
        beside(Pure.EQ_AS_WRITTEN__ANY_1__ANY_1, Pure.EQ__ANY_1__ANY_1);
        beside(Pure.CONTAINS_AS_WRITTEN__ANY_MANY__ANY_1, Pure.CONTAINS__ANY_MANY__ANY_1);
        beside(Pure.CONTAINS_AS_WRITTEN__Z_MANY__Z_1__FUNCTION_1, Pure.CONTAINS__Z_MANY__Z_1__FUNCTION_1);
        beside(Pure.IN_AS_WRITTEN__ANY_1__ANY_MANY, Pure.IN__ANY_1__ANY_MANY);
        beside(Pure.IN_AS_WRITTEN__ANY_0_1__ANY_MANY, Pure.IN__ANY_0_1__ANY_MANY);
        beside(Pure.INDEX_OF_AS_WRITTEN__T_MANY__T_1, Pure.INDEX_OF__T_MANY__T_1);
        beside(Pure.REMOVE_DUPLICATES_AS_WRITTEN__T_MANY, Pure.REMOVE_DUPLICATES__T_MANY);
        beside(Pure.REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_0_1__FUNCTION_0_1,
                Pure.REMOVE_DUPLICATES__T_MANY__FUNCTION_0_1__FUNCTION_0_1);
        beside(Pure.REMOVE_DUPLICATES_AS_WRITTEN__T_MANY__FUNCTION_1, Pure.REMOVE_DUPLICATES__T_MANY__FUNCTION_1);
        inPlace(Pure.EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY, Pure.EQUAL__ANY_MANY__ANY_MANY);
        inPlace(Pure.CONTAINS_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_1, Pure.CONTAINS__ANY_MANY__ANY_1);
        inPlace(Pure.CONTAINS_AS_WRITTEN_IN_PLACE__Z_MANY__Z_1__FUNCTION_1, Pure.CONTAINS__Z_MANY__Z_1__FUNCTION_1);
        inPlace(Pure.IN_AS_WRITTEN_IN_PLACE__ANY_1__ANY_MANY, Pure.IN__ANY_1__ANY_MANY);
        inPlace(Pure.IN_AS_WRITTEN_IN_PLACE__ANY_0_1__ANY_MANY, Pure.IN__ANY_0_1__ANY_MANY);
        for (NativeFunctionDefinition membership : List.of(Pure.CONTAINS_AS_WRITTEN__ANY_MANY__ANY_1,
                Pure.CONTAINS_AS_WRITTEN__Z_MANY__Z_1__FUNCTION_1, Pure.IN_AS_WRITTEN__ANY_1__ANY_MANY,
                Pure.IN_AS_WRITTEN__ANY_0_1__ANY_MANY)) {
            EQUALITY_OF.put(FunctionId.of(membership), Pure.EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY);
        }
        for (NativeFunctionDefinition membership : List.of(Pure.CONTAINS_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_1,
                Pure.CONTAINS_AS_WRITTEN_IN_PLACE__Z_MANY__Z_1__FUNCTION_1, Pure.IN_AS_WRITTEN_IN_PLACE__ANY_1__ANY_MANY,
                Pure.IN_AS_WRITTEN_IN_PLACE__ANY_0_1__ANY_MANY)) {
            EQUALITY_OF.put(FunctionId.of(membership), Pure.EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY);
        }
        ordering(Pure.LESS_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.LESS_THAN__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_LESS_THAN);
        ordering(Pure.LESS_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.LESS_THAN_EQUAL__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_LESS_THAN_EQUAL);
        ordering(Pure.GREATER_THAN_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.GREATER_THAN__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_GREATER_THAN);
        ordering(Pure.GREATER_THAN_EQUAL_AS_WRITTEN__ANY_0_1__ANY_0_1, Pure.GREATER_THAN_EQUAL__DATE_0_1__DATE_0_1,
                Pure.AT_BOOLEAN_GREATER_THAN_EQUAL);
    }

    private static void beside(NativeFunctionDefinition doors, NativeFunctionDefinition lites) {
        LITES.put(FunctionId.of(doors), FunctionId.of(lites));
        AS_WRITTEN.put(FunctionId.of(lites), FunctionId.of(doors));
        LITES_NAME.put(doors.qualifiedName(), lites.qualifiedName());
    }

    /** Legend-engine's own function {@code doors} beside lite's overload {@code lites}. */
    private static void inPlace(NativeFunctionDefinition doors, NativeFunctionDefinition lites) {
        LITES.put(FunctionId.of(doors), FunctionId.of(lites));
        IN_PLACE.put(FunctionId.of(lites), FunctionId.of(doors));
        LITES_NAME.put(doors.qualifiedName(), lites.qualifiedName());
    }

    /** An ordering has ONE door's function, typed {@code Any}, beside every overload of lite's ({@code family});
     *  read as one of lite's it is {@code first}, the family's first overload. */
    private static void ordering(NativeFunctionDefinition doors, NativeFunctionDefinition first,
            List<FunctionId> family) {
        if (!family.get(0).equals(FunctionId.of(first))) {
            throw new IllegalStateException(first.qualifiedName() + " is not the first overload of its family");
        }
        LITES.put(FunctionId.of(doors), FunctionId.of(first));
        family.forEach(own -> AS_WRITTEN.put(own, FunctionId.of(doors)));
        LITES_NAME.put(doors.qualifiedName(), first.qualifiedName());
    }

    /** Whether {@code id} is one of lite's own overloads of the ten families: a comparison a door reads its own
     *  way. */
    public static boolean readByADoor(FunctionId id) {
        return AS_WRITTEN.containsKey(id);
    }

    /** Every door's function: what the lowering registers the doors' one rule against. */
    public static java.util.Set<FunctionId> doors() {
        return java.util.Collections.unmodifiableSet(LITES.keySet());
    }

    /** Whether {@code id} is a door's function (either door's). */
    public static boolean aDoors(FunctionId id) {
        return LITES.containsKey(id);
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

    /** Legend-engine's meaning of lite's overload {@code lites}: {@link #asWritten}; for the equality the one whose
     *  empty side is answered by where the call runs, and for the two memberships, which are defined by that
     *  equality, their own. */
    public static FunctionId asWrittenInPlace(FunctionId lites) {
        FunctionId doors = IN_PLACE.get(lites);
        return doors == null ? asWritten(lites) : doors;
    }

    /** THE EQUALITY A MEMBERSHIP IS DEFINED BY (slice 7 research, 2026-11-28): {@code contains(list, x)} is "some
     *  element equals x", and the equality in that sentence is the membership's own -- lite's for lite's {@code
     *  contains} and {@code in} and for a function of no family, {@code equalAsWritten} for the functions that
     *  compare as written, {@code equalAsWrittenInPlace} for legend-engine's. What the store resolver asks where it
     *  writes a membership over a mapped to-many property out as an EXISTS: it is told no door, it reads the
     *  function. A door's function whose equality is not known here is refused, never guessed. */
    public static NativeFunctionDefinition equalityOf(FunctionId membership) {
        if (!LITES.containsKey(membership)) {
            return Pure.EQUAL__ANY_MANY__ANY_MANY;
        }
        NativeFunctionDefinition equality = EQUALITY_OF.get(membership);
        if (equality == null) {
            throw new IllegalStateException("no equality is known for the door's function " + membership
                    + ": a comparison derived from it cannot be given its meaning");
        }
        return equality;
    }

    /** The qualified name a pass that recognises a comparison by its NAME compares against: the name of lite's
     *  function of the family {@code qualifiedName} is in; {@code qualifiedName} itself, for one of lite's own and
     *  for a function of no family. */
    public static String name(String qualifiedName) {
        String own = LITES_NAME.get(qualifiedName);
        return own == null ? qualifiedName : own;
    }
}
