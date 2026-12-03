// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.builtin;

import com.legend.model.FunctionId;

import java.util.List;
import java.util.Map;

/**
 * THE PLATFORM FUNCTION AN EDITION'S FUNCTION WAS WRITTEN AS (L4 of the one-edition program, 2026-12-02): a fact of the
 * catalogue, for a reader of the typed tree that recognises a call by the platform function the program wrote (the
 * print door's printed rows and values, a test's asserts over joined cells, the planner's reads of a {@code toOne}).
 * The type-checker writes an edition's own function for some calls: the word the edition writes for an empty cell its
 * last argument ({@code cellTextWritingEmpty}, {@code makeStringWritingEmpty}: legend-engine's and legend-pure's
 * {@code TDSNull}), and legend-engine's database text of a Float and a DateTime, its {@code toOne} with no check and
 * its {@code max} and {@code min} of two numbers, and legend-pure's {@code parseJSON} (both editions'), each with the
 * arguments as written. Such a reader sees the call as
 * written -- its platform function and its own arguments -- and reads nothing of who is asking. Like
 * {@link Comparisons#lites}, which names lite's comparison a door's stands for.
 */
public final class WrittenAs {

    private WrittenAs() {
    }

    /** Each edition's function that carries a word as its last argument, to the platform function at its place. */
    private static final Map<FunctionId, Platform> WRITTEN = written();

    /** The platform function and the number of trailing word arguments the edition's function adds. */
    private record Platform(com.legend.model.NativeFunctionDefinition platform, int words) {
    }

    private static Map<FunctionId, Platform> written() {
        Map<FunctionId, Platform> m = new java.util.LinkedHashMap<>();
        m.put(FunctionId.of(Pure.CELL_TEXT_WRITING_EMPTY__STRING_0_1__STRING_1),
                new Platform(Pure.CELL_TEXT__STRING_0_1, 1));
        m.put(FunctionId.of(Pure.MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1),
                new Platform(Pure.MAKE_STRING__ANY_MANY, 1));
        m.put(FunctionId.of(Pure.MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1),
                new Platform(Pure.MAKE_STRING__ANY_MANY__STRING_1, 1));
        m.put(FunctionId.of(Pure.MAKE_STRING_WRITING_EMPTY__ANY_MANY__STRING_1__STRING_1__STRING_1__STRING_1),
                new Platform(Pure.MAKE_STRING__ANY_MANY__STRING_1__STRING_1__STRING_1, 1));
        // legend-engine's functions the type-checker writes in place of one platform function, its arguments as written
        m.put(FunctionId.of(Pure.FLOAT_TEXT_AS_THE_DATABASE__FLOAT_1), new Platform(Pure.TO_STRING__ANY_1, 0));
        m.put(FunctionId.of(Pure.DATE_TIME_TEXT_AS_THE_DATABASE__DATE_TIME_1), new Platform(Pure.TO_STRING__ANY_1, 0));
        m.put(FunctionId.of(Pure.TO_ONE_OF_EMPTY_AS_THE_DATABASE__T_MANY), new Platform(Pure.TO_ONE__T_MANY, 0));
        m.put(FunctionId.of(Pure.TO_ONE_AS_THE_DATABASE__T_MANY), new Platform(Pure.TO_ONE__T_MANY, 0));
        m.put(FunctionId.of(Pure.TO_ONE_AS_THE_DATABASE__T_MANY__STRING_1), new Platform(Pure.TO_ONE__T_MANY__STRING_1, 0));
        m.put(FunctionId.of(Pure.MAX_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1),
                new Platform(Pure.MAX__NUMBER_1__NUMBER_1, 0));
        m.put(FunctionId.of(Pure.MIN_OF_TWO_AS_THE_DATABASE__NUMBER_1__NUMBER_1),
                new Platform(Pure.MIN__NUMBER_1__NUMBER_1, 0));
        // legend-pure's parseJSON, which its edition and legend-engine's write for every parseJSON (L4, census C12b)
        m.put(FunctionId.of(Pure.PARSE_JSON_LENIENTLY__STRING_1), new Platform(Pure.PARSE_JSON__STRING_1, 0));
        return java.util.Collections.unmodifiableMap(m);
    }

    /** Whether {@code called} is an edition's function written in place of {@code platform}, or {@code platform}
     *  itself. */
    public static boolean is(FunctionId called, com.legend.model.NativeFunctionDefinition platform) {
        return id(called).equals(FunctionId.of(platform));
    }

    /** The id of the platform function {@code called} was written as; {@code called} itself for any other function. */
    public static FunctionId id(FunctionId called) {
        Platform w = WRITTEN.get(called);
        return w == null ? called : FunctionId.of(w.platform());
    }

    /** The qualified name of the platform function {@code called} was written as; {@code qualifiedName}, the call's
     *  own, for any other function. */
    public static String qualifiedName(FunctionId called, String qualifiedName) {
        Platform w = WRITTEN.get(called);
        return w == null ? qualifiedName : w.platform().qualifiedName();
    }

    /** The call's arguments as its code wrote them: an edition's word arguments dropped. */
    public static <T> List<T> args(FunctionId called, List<T> args) {
        Platform w = WRITTEN.get(called);
        return w == null ? args : args.subList(0, args.size() - w.words());
    }
}
