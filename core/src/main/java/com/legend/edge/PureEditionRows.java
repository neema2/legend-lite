// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.builtin.Pure;
import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.edition.EditionRows;
import com.legend.model.FunctionId;

import java.util.Map;

/**
 * P3 (the one-edition program's proof, 2026-12-02): LEGEND-PURE'S EDITION, AS ROWS the compatibility edge contributes
 * and the core finds as a service. Each row names one of the core's functions or rules.
 */
public final class PureEditionRows implements EditionRows {

    /** A service's provider: found by the core, never made by hand. */
    public PureEditionRows() {
    }

    @Override
    public Edition edition() {
        return Edition.PURE;
    }

    /** Two types are never equal: legend-pure's comparison across types (register S127, S169). */
    @Override
    public CrossTypeRule crossTypes() {
        return PureCrossTypes.RULE;
    }

    /** A number by its written type, a date by its written precision (step 6B's slice 7). */
    @Override
    public FunctionId comparisonFunction(FunctionId lites) {
        return com.legend.builtin.Comparisons.asWritten(lites);
    }

    @Override
    public Map<FunctionId, FunctionId> calledFunctions() {
        return Map.of();
    }

    @Override
    public boolean impossibleCastIsTheDatabases() {
        return false;
    }

    /** legend-engine's test-data CSV writes a timestamp to the second ({@code toCSVString}'s {@code SimpleDateTimeFormat},
     *  helperFunctions.pure:214-243): the generator's text in this edition's code (C13, L7, 2026-12-03; the door's
     *  two-form printing until then). */
    @Override
    public java.util.List<com.legend.sql.DateFmt> generatedTimestampText() {
        return com.legend.sql.DateFmt.SECONDS;
    }

    /** legend-engine's trace comment (legend-pure writes no activities; its door's style wrote legend-engine's words,
     *  {@code PureText.EDGE_CONNECTION}, and still does: C05, L7, 2026-12-03). */
    @Override
    public TraceWords traceWords() {
        return EngineEditionRows.TRACE_WORDS;
    }

    @Override
    public Map<FunctionId, DatabaseRow> databaseRows() {
        return Map.of();
    }

    /** {@code parseJSON} as legend-pure's parser reads a text, two objects with no comma between them read as two
     *  elements (json-simple 1.1.1 underneath; L4 of the one-edition program, 2026-12-02, census C12b: the edge's
     *  lowering form until then, on every compatibility door). legend-engine's edition writes it too: its tests run
     *  legend-pure's {@code parseJSON}, the same inside a store query and outside one. */
    static final Map<FunctionId, java.util.List<WhenTyped>> LENIENT_JSON = Map.of(
            FunctionId.of(Pure.PARSE_JSON__STRING_1), java.util.List.of(new WhenTyped(Fact.ALWAYS, Pure.AT_LEGEND_LITE_PARSE_JSON_LENIENTLY.get(0))));

    /** {@code format} as legend-pure prints a written DateTime in a {@code %s} or bare {@code %t} slot, its written
     *  text and {@code +0000} (census C11 of the one-edition program, 2026-12-03: the plan style's two-form text until
     *  then, which every call of a compatibility door's plan read). legend-engine's edition writes it too: its tests
     *  answered so on its door, inside a store query and outside one, and still do. */
    static final Map<FunctionId, java.util.List<WhenTyped>> FORMAT_AS_PURE = Map.of(
            FunctionId.of(Pure.FORMAT__STRING_1__ANY_MANY),
            java.util.List.of(new WhenTyped(Fact.ALWAYS, Pure.AT_LEGEND_LITE_FORMAT_AS_PURE.get(0))));

    private static final Map<FunctionId, java.util.List<WhenTyped>> TYPED = typed();

    private static Map<FunctionId, java.util.List<WhenTyped>> typed() {
        Map<FunctionId, java.util.List<WhenTyped>> m = new java.util.LinkedHashMap<>(UpstreamTies.TYPED);
        m.putAll(EmptyCellTexts.TYPED);
        m.putAll(LENIENT_JSON);
        m.putAll(FORMAT_AS_PURE);
        // a DateTime's text as legend-pure prints it: a written one its written text and +0000 (census C11)
        m.put(FunctionId.of(Pure.TO_STRING__ANY_1), java.util.List.of(
                new WhenTyped(Fact.FIRST_OPERAND_A_DATE_TIME, Pure.AT_LEGEND_LITE_DATE_TIME_TEXT_AS_PURE.get(0))));
        return java.util.Collections.unmodifiableMap(m);
    }

    /** Where equal numbers of different types land and which a sort, {@code max}, {@code min}, {@code greatest} and
     *  {@code least} keep ({@link UpstreamTies}; a sort's since P5, the rest since L4, 2026-12-02), and an empty TDS
     *  cell's text ({@link EmptyCellTexts}, since L4): legend-pure's PureTable's rows until then; its lenient
     *  {@code parseJSON} ({@link #LENIENT_JSON}); and a written DateTime's text in {@code toString} and {@code format}
     *  ({@link #FORMAT_AS_PURE}; census C11, 2026-12-03). */
    @Override
    public Map<FunctionId, java.util.List<WhenTyped>> typedFunctions() {
        return TYPED;
    }

    /** None: legend-pure's functions mean the same wherever its code runs. */
    @Override
    public Map<FunctionId, FunctionId> outsideFunctions() {
        return Map.of();
    }
}
