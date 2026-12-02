// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.builtin.Pure;
import com.legend.compiler.spec.edition.EditionRows;
import com.legend.model.FunctionId;

import java.util.List;
import java.util.Map;

/**
 * AN EMPTY TDS CELL'S TEXT AT THE COMPATIBILITY DOORS: A ROW OF BOTH TABLES (the edition program's step 8,
 * 2026-11-28; the user's ruling of 2026-11-26: "tdsnull what are downsides if treat as table row? Seems like no
 * brainer ?"). legend-engine's TDS holds an empty cell as an instance of its class {@code TDSNull}, whose
 * {@code toString()} answers {@code TDSNull} (legend-engine 4.145.0, {@code core/pure/tds/tds.pure}:127-133), so a
 * cell's text, a list of cells joined and a row's cells joined each write that word for an empty cell where lite's
 * product writes nothing and its join skips the cell. The calls that read a cell's text are named here once, and
 * both editions name them ({@link EngineEditionRows}, {@link PureEditionRows}): the type-checker writes the core's
 * function that writes the word ({@code cellTextWritingEmpty}, {@code makeStringWritingEmpty}), the word itself its
 * last argument, the edge's (L4 of the one-edition program, 2026-12-02: until then a row of both doors' tables naming
 * the rule EMPTY_CELL_TEXT_AS_TDS_NULL, the word asked of the table).
 *
 * <p>Like the rows of {@link UpstreamTies} they mean the same inside a store query and outside one, on every database,
 * and are never refused: the word is upstream's own Pure, the same whichever side of legend-engine runs the code, and a
 * relational test's own code joins {@code $row.values} outside any {@code execute()}. Until this step a pass of the
 * edge's dialects rewrote every edge plan's SQL to these forms after the lowering ({@code PurePrintForms}, deleted),
 * on every database and whatever the call's stamp: the rows reach what the pass reached, so no answer moves.
 *
 * <p>The calls: a TDS cell's own text ({@code cellText}, the typer's call for a cell's {@code toString});
 * {@code makeString}, whose join writes each element's text; and a {@code joinStrings} over a row's cells
 * ({@code $row.values}, the typer's row-cells list) -- any other {@code joinStrings} reads no cell's text and keeps
 * its own rule, so it is no row.
 */
final class EmptyCellTexts {

    private EmptyCellTexts() {
    }

    /** Each call that reads a cell's text to the core's function that writes the word for an empty cell, the word its
     *  last argument: a cell's text and {@code makeString} always, a String {@code joinStrings} over a row's cells. */
    static final Map<FunctionId, List<EditionRows.WhenTyped>> TYPED = typed();

    private static Map<FunctionId, List<EditionRows.WhenTyped>> typed() {
        Map<FunctionId, List<EditionRows.WhenTyped>> m = new java.util.LinkedHashMap<>();
        each(m, Pure.AT_LEGEND_LITE_CELL_TEXT, Pure.AT_LEGEND_LITE_CELL_TEXT_WRITING_EMPTY, EditionRows.Fact.ALWAYS);
        each(m, Pure.AT_STRING_MAKE_STRING, Pure.AT_LEGEND_LITE_MAKE_STRING_WRITING_EMPTY, EditionRows.Fact.ALWAYS);
        each(m, Pure.AT_STRING_JOIN_STRINGS, Pure.AT_LEGEND_LITE_MAKE_STRING_WRITING_EMPTY,
                EditionRows.Fact.FIRST_OPERAND_A_ROWS_CELLS);
        return java.util.Collections.unmodifiableMap(m);
    }

    /** Each overload of {@code from} to the overload at its place in {@code to}, where {@code fact} holds. */
    private static void each(Map<FunctionId, List<EditionRows.WhenTyped>> m, List<FunctionId> from,
            List<FunctionId> to, EditionRows.Fact fact) {
        if (from.size() != to.size()) {
            throw new IllegalStateException("an empty cell's rows pair each overload: " + from + " and " + to);
        }
        for (int i = 0; i < from.size(); i++) {
            m.put(from.get(i), List.of(new EditionRows.WhenTyped(fact, to.get(i), Presenter.TDS_NULL)));
        }
    }
}
